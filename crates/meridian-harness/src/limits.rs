use crate::HarnessError;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

/// Global concurrent LLM calls cap (docs/DESIGN.md §4.5).
pub const GLOBAL_LLM_SLOTS: usize = 8;
/// Slots strictly reserved for interactive live chat so background workers/sentinels never starve chat.
pub const INTERACTIVE_RESERVED_LLM_SLOTS: usize = 2;
/// Shared LLM pool available to both interactive and background work (8 - 2 = 6).
pub const SHARED_LLM_SLOTS: usize = GLOBAL_LLM_SLOTS - INTERACTIVE_RESERVED_LLM_SLOTS;
/// Global concurrent local subprocess (`agy`/`pi`) cap protecting desktop responsiveness.
pub const GLOBAL_SUBPROCESS_SLOTS: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmPriority {
    Interactive,
    Background,
}

#[derive(Debug)]
pub struct LlmSlotPermit {
    _permit: OwnedSemaphorePermit,
    pub used_interactive_reserve: bool,
}

/// Global concurrency backpressure limiter enforcing:
/// - `8` concurrent LLM calls (`2` strictly reserved for interactive chat, `6` shared)
/// - `4` concurrent local subprocesses (`agy`/`pi`)
#[derive(Clone)]
pub struct GlobalConcurrencyLimits {
    shared_llm: Arc<Semaphore>,
    interactive_reserve: Arc<Semaphore>,
    subprocesses: Arc<Semaphore>,
}

impl Default for GlobalConcurrencyLimits {
    fn default() -> Self {
        Self::new()
    }
}

impl GlobalConcurrencyLimits {
    pub fn new() -> Self {
        Self {
            shared_llm: Arc::new(Semaphore::new(SHARED_LLM_SLOTS)),
            interactive_reserve: Arc::new(Semaphore::new(INTERACTIVE_RESERVED_LLM_SLOTS)),
            subprocesses: Arc::new(Semaphore::new(GLOBAL_SUBPROCESS_SLOTS)),
        }
    }

    pub fn available_shared_llm(&self) -> usize {
        self.shared_llm.available_permits()
    }

    pub fn available_interactive_reserve(&self) -> usize {
        self.interactive_reserve.available_permits()
    }

    pub fn available_subprocesses(&self) -> usize {
        self.subprocesses.available_permits()
    }

    pub async fn acquire_llm(
        &self,
        priority: LlmPriority,
        cancel: &CancellationToken,
    ) -> Result<LlmSlotPermit, HarnessError> {
        match priority {
            LlmPriority::Background => {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(HarnessError::Cancelled),
                    res = self.shared_llm.clone().acquire_owned() => {
                        let permit = res.map_err(|_| HarnessError::Protocol("llm semaphore closed".into()))?;
                        Ok(LlmSlotPermit { _permit: permit, used_interactive_reserve: false })
                    }
                }
            }
            LlmPriority::Interactive => {
                // Fast path: prefer shared pool first so reserve stays warm for bursts
                if let Ok(permit) = self.shared_llm.clone().try_acquire_owned() {
                    return Ok(LlmSlotPermit {
                        _permit: permit,
                        used_interactive_reserve: false,
                    });
                }
                if let Ok(permit) = self.interactive_reserve.clone().try_acquire_owned() {
                    return Ok(LlmSlotPermit {
                        _permit: permit,
                        used_interactive_reserve: true,
                    });
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(HarnessError::Cancelled),
                    res = self.interactive_reserve.clone().acquire_owned() => {
                        let permit = res.map_err(|_| HarnessError::Protocol("interactive llm semaphore closed".into()))?;
                        Ok(LlmSlotPermit { _permit: permit, used_interactive_reserve: true })
                    }
                    res = self.shared_llm.clone().acquire_owned() => {
                        let permit = res.map_err(|_| HarnessError::Protocol("shared llm semaphore closed".into()))?;
                        Ok(LlmSlotPermit { _permit: permit, used_interactive_reserve: false })
                    }
                }
            }
        }
    }

    pub async fn acquire_subprocess(
        &self,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, HarnessError> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(HarnessError::Cancelled),
            res = self.subprocesses.clone().acquire_owned() => {
                res.map_err(|_| HarnessError::Protocol("subprocess semaphore closed".into()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn reserves_two_llm_slots_for_interactive_chat_and_caps_subprocesses_at_four() {
        let limits = GlobalConcurrencyLimits::new();
        let cancel = CancellationToken::new();

        // Saturate all 6 shared slots with background workers
        let mut bg_permits = Vec::new();
        for _ in 0..6 {
            bg_permits.push(
                limits
                    .acquire_llm(LlmPriority::Background, &cancel)
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(limits.available_shared_llm(), 0);
        assert_eq!(limits.available_interactive_reserve(), 2);

        // A 7th background worker MUST block (cannot touch the 2 interactive reserve slots!)
        let bg7 = tokio::time::timeout(
            Duration::from_millis(40),
            limits.acquire_llm(LlmPriority::Background, &cancel),
        )
        .await;
        assert!(
            bg7.is_err(),
            "background work must not consume reserved interactive slots"
        );

        // Yet 2 interactive chat turns acquire immediately!
        let ic1 = limits
            .acquire_llm(LlmPriority::Interactive, &cancel)
            .await
            .unwrap();
        let ic2 = limits
            .acquire_llm(LlmPriority::Interactive, &cancel)
            .await
            .unwrap();
        assert!(ic1.used_interactive_reserve);
        assert!(ic2.used_interactive_reserve);
        assert_eq!(limits.available_interactive_reserve(), 0);

        // 9th concurrent LLM call (even interactive) blocks until a slot releases
        let ic3 = tokio::time::timeout(
            Duration::from_millis(40),
            limits.acquire_llm(LlmPriority::Interactive, &cancel),
        )
        .await;
        assert!(
            ic3.is_err(),
            "total concurrent LLM calls must never exceed 8"
        );

        drop(ic1);
        drop(ic2);
        drop(bg_permits);
        assert_eq!(limits.available_shared_llm(), 6);
        assert_eq!(limits.available_interactive_reserve(), 2);

        // Subprocess cap = 4
        let mut sp = Vec::new();
        for _ in 0..4 {
            sp.push(limits.acquire_subprocess(&cancel).await.unwrap());
        }
        let sp5 = tokio::time::timeout(
            Duration::from_millis(40),
            limits.acquire_subprocess(&cancel),
        )
        .await;
        assert!(sp5.is_err(), "concurrent subprocesses must never exceed 4");
        drop(sp);
        assert_eq!(limits.available_subprocesses(), 4);
    }
}
