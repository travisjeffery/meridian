use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Immutable root budget envelope for a Turn, Cadence, or Sentinel run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetEnvelope {
    pub max_input_tokens: u64,
    pub max_output_tokens: u64,
    pub max_cost_microdollars: u64,
    pub max_wall_clock_ms: u64,
    pub max_tool_calls: u32,
    pub max_recursion_depth: u8,
    pub max_concurrent_workers: u8,
}

impl Default for BudgetEnvelope {
    fn default() -> Self {
        Self {
            max_input_tokens: 200_000,
            max_output_tokens: 32_768,
            max_cost_microdollars: 500_000, // $0.50
            max_wall_clock_ms: 1_800_000,   // 30 minutes overall chat ceiling
            max_tool_calls: 24,
            max_recursion_depth: 3,
            max_concurrent_workers: 4,
        }
    }
}

impl BudgetEnvelope {
    /// Builds a chat turn budget envelope aligned to the configured overall turn ceiling.
    ///
    /// Token, cost, and tool-call limits are sized for multi-hour agentic turns (a single
    /// ~90s turn already reports ~60k input tokens), so the no-progress idle timeout and the
    /// overall wall-clock ceiling remain the guards that actually stop a chat turn.
    pub fn for_chat_turn(max_duration_secs: u64) -> Self {
        Self {
            max_input_tokens: 50_000_000,
            max_output_tokens: 4_000_000,
            max_cost_microdollars: 100_000_000, // $100.00
            max_wall_clock_ms: max_duration_secs.max(10).saturating_mul(1_000),
            max_tool_calls: 5_000,
            ..Self::default()
        }
    }

    /// Builds a generous budget envelope for a Meridian-owned background worker run.
    pub fn for_background_worker(max_duration_secs: u64) -> Self {
        Self {
            max_input_tokens: 100_000_000,
            max_output_tokens: 8_000_000,
            max_cost_microdollars: 200_000_000, // $200.00
            max_wall_clock_ms: max_duration_secs.max(60).saturating_mul(1_000),
            max_tool_calls: 10_000,
            max_recursion_depth: 3,
            max_concurrent_workers: 4,
        }
    }
}

/// Mutable usage accounting maintaining conservation invariant: spent + reserved <= limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cached_input_tokens: u64,
    pub cost_microdollars: u64,
    pub elapsed_wall_clock_ms: u64,
    pub tool_calls: u32,
    pub reserved_input_tokens: u64,
    pub reserved_output_tokens: u64,
    pub reserved_cost_microdollars: u64,
    pub reserved_tool_calls: u32,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum BudgetError {
    #[error("input token budget exceeded ({used} > {limit})")]
    InputTokensExceeded { used: u64, limit: u64 },
    #[error("output token budget exceeded ({used} > {limit})")]
    OutputTokensExceeded { used: u64, limit: u64 },
    #[error("cost budget exceeded ({used} > {limit} microdollars)")]
    CostExceeded { used: u64, limit: u64 },
    #[error("wall clock budget exceeded ({used}ms > {limit}ms)")]
    WallClockExceeded { used: u64, limit: u64 },
    #[error("tool call budget exceeded ({used} > {limit})")]
    ToolCallsExceeded { used: u32, limit: u32 },
    #[error("recursion depth exceeded ({depth} > {limit})")]
    RecursionDepthExceeded { depth: u8, limit: u8 },
}

impl BudgetUsage {
    pub fn check_within(&self, limit: &BudgetEnvelope) -> Result<(), BudgetError> {
        let total_in = self.input_tokens.saturating_add(self.reserved_input_tokens);
        if total_in > limit.max_input_tokens {
            return Err(BudgetError::InputTokensExceeded {
                used: total_in,
                limit: limit.max_input_tokens,
            });
        }
        let total_out = self
            .output_tokens
            .saturating_add(self.reserved_output_tokens);
        if total_out > limit.max_output_tokens {
            return Err(BudgetError::OutputTokensExceeded {
                used: total_out,
                limit: limit.max_output_tokens,
            });
        }
        let total_cost = self
            .cost_microdollars
            .saturating_add(self.reserved_cost_microdollars);
        if total_cost > limit.max_cost_microdollars {
            return Err(BudgetError::CostExceeded {
                used: total_cost,
                limit: limit.max_cost_microdollars,
            });
        }
        if self.elapsed_wall_clock_ms > limit.max_wall_clock_ms {
            return Err(BudgetError::WallClockExceeded {
                used: self.elapsed_wall_clock_ms,
                limit: limit.max_wall_clock_ms,
            });
        }
        let total_tools = self.tool_calls.saturating_add(self.reserved_tool_calls);
        if total_tools > limit.max_tool_calls {
            return Err(BudgetError::ToolCallsExceeded {
                used: total_tools,
                limit: limit.max_tool_calls,
            });
        }
        Ok(())
    }

    pub fn reserve_tool_call(&mut self, limit: &BudgetEnvelope) -> Result<(), BudgetError> {
        let next = self.reserved_tool_calls.saturating_add(1);
        let projected = self.tool_calls.saturating_add(next);
        if projected > limit.max_tool_calls {
            return Err(BudgetError::ToolCallsExceeded {
                used: projected,
                limit: limit.max_tool_calls,
            });
        }
        self.reserved_tool_calls = next;
        Ok(())
    }

    pub fn settle_tool_call(&mut self) {
        self.reserved_tool_calls = self.reserved_tool_calls.saturating_sub(1);
        self.tool_calls = self.tool_calls.saturating_add(1);
    }

    pub fn release_tool_reservation(&mut self) {
        self.reserved_tool_calls = self.reserved_tool_calls.saturating_sub(1);
    }

    pub fn record_llm_step(
        &mut self,
        input_tokens: u64,
        cached_input_tokens: u64,
        output_tokens: u64,
        cost_microdollars: u64,
        elapsed_wall_clock_ms: u64,
    ) {
        self.input_tokens = self.input_tokens.saturating_add(input_tokens);
        self.cached_input_tokens = self.cached_input_tokens.saturating_add(cached_input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(output_tokens);
        self.cost_microdollars = self.cost_microdollars.saturating_add(cost_microdollars);
        self.elapsed_wall_clock_ms = self.elapsed_wall_clock_ms.max(elapsed_wall_clock_ms);
    }

    /// Atomically carves a child `BudgetEnvelope` lease from parent's remaining balance
    /// enforcing conservation invariant: `spent + reserved <= limit` (docs/DESIGN.md §4.5).
    pub fn carve_lease(
        &mut self,
        parent_limit: &BudgetEnvelope,
        lease: &BudgetEnvelope,
    ) -> Result<(), BudgetError> {
        let mut next = *self;
        next.reserved_input_tokens = next
            .reserved_input_tokens
            .saturating_add(lease.max_input_tokens);
        next.reserved_output_tokens = next
            .reserved_output_tokens
            .saturating_add(lease.max_output_tokens);
        next.reserved_cost_microdollars = next
            .reserved_cost_microdollars
            .saturating_add(lease.max_cost_microdollars);
        next.reserved_tool_calls = next
            .reserved_tool_calls
            .saturating_add(lease.max_tool_calls);
        next.check_within(parent_limit)?;
        *self = next;
        Ok(())
    }

    /// Releases a child's `BudgetEnvelope` lease and charges only its actual spent usage,
    /// refunding `lease - actual_spent` back to the parent's available balance.
    pub fn settle_lease(&mut self, lease: &BudgetEnvelope, actual: &BudgetUsage) {
        self.reserved_input_tokens = self
            .reserved_input_tokens
            .saturating_sub(lease.max_input_tokens);
        self.reserved_output_tokens = self
            .reserved_output_tokens
            .saturating_sub(lease.max_output_tokens);
        self.reserved_cost_microdollars = self
            .reserved_cost_microdollars
            .saturating_sub(lease.max_cost_microdollars);
        self.reserved_tool_calls = self
            .reserved_tool_calls
            .saturating_sub(lease.max_tool_calls);

        // Clamp charged spend to the lease ceiling so conservation holds strictly
        self.input_tokens = self
            .input_tokens
            .saturating_add(actual.input_tokens.min(lease.max_input_tokens));
        self.cached_input_tokens = self
            .cached_input_tokens
            .saturating_add(actual.cached_input_tokens);
        self.output_tokens = self
            .output_tokens
            .saturating_add(actual.output_tokens.min(lease.max_output_tokens));
        self.cost_microdollars = self
            .cost_microdollars
            .saturating_add(actual.cost_microdollars.min(lease.max_cost_microdollars));
        self.tool_calls = self
            .tool_calls
            .saturating_add(actual.tool_calls.min(lease.max_tool_calls));
        self.elapsed_wall_clock_ms = self.elapsed_wall_clock_ms.max(actual.elapsed_wall_clock_ms);
    }

    /// True if any budget dimension has reached or exceeded 80% utilization.
    pub fn is_warning_threshold(&self, limit: &BudgetEnvelope) -> bool {
        let over_80 =
            |used: u64, cap: u64| cap > 0 && used.saturating_mul(100) >= cap.saturating_mul(80);
        over_80(
            self.input_tokens.saturating_add(self.reserved_input_tokens),
            limit.max_input_tokens,
        ) || over_80(
            self.output_tokens
                .saturating_add(self.reserved_output_tokens),
            limit.max_output_tokens,
        ) || over_80(
            self.cost_microdollars
                .saturating_add(self.reserved_cost_microdollars),
            limit.max_cost_microdollars,
        ) || over_80(
            self.tool_calls.saturating_add(self.reserved_tool_calls) as u64,
            limit.max_tool_calls as u64,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_lease_carve_and_refund_preserves_conservation() {
        let parent_limit = BudgetEnvelope {
            max_input_tokens: 10_000,
            max_output_tokens: 2_000,
            max_cost_microdollars: 100_000,
            max_wall_clock_ms: 60_000,
            max_tool_calls: 10,
            max_recursion_depth: 3,
            max_concurrent_workers: 4,
        };
        let child_lease = BudgetEnvelope {
            max_input_tokens: 4_000,
            max_output_tokens: 800,
            max_cost_microdollars: 40_000,
            max_wall_clock_ms: 30_000,
            max_tool_calls: 4,
            max_recursion_depth: 2,
            max_concurrent_workers: 2,
        };

        let mut usage = BudgetUsage::default();
        usage.carve_lease(&parent_limit, &child_lease).unwrap();
        usage.carve_lease(&parent_limit, &child_lease).unwrap();
        // Third lease of 4000 would exceed 10000 -> rejected
        assert!(usage.carve_lease(&parent_limit, &child_lease).is_err());

        // Settle first child with partial usage -> refunds unused portion
        let actual = BudgetUsage {
            input_tokens: 1_200,
            output_tokens: 200,
            cost_microdollars: 12_000,
            tool_calls: 1,
            ..Default::default()
        };
        usage.settle_lease(&child_lease, &actual);
        assert_eq!(usage.input_tokens, 1_200);
        assert_eq!(usage.reserved_input_tokens, 4_000);
        assert_eq!(usage.tool_calls, 1);
        assert_eq!(usage.reserved_tool_calls, 4);
        // Now a third lease fits cleanly!
        usage.carve_lease(&parent_limit, &child_lease).unwrap();
        assert!(usage.check_within(&parent_limit).is_ok());
    }
}
