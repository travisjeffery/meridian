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
            max_wall_clock_ms: 180_000,     // 3 minutes interactive
            max_tool_calls: 24,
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
}
