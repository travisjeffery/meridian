use std::collections::VecDeque;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MailboxError {
    #[error("control lane full (capacity {capacity})")]
    ControlLaneFull { capacity: usize },
    #[error("data lane full (capacity {capacity})")]
    DataLaneFull { capacity: usize },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneItem<C, D> {
    Control(C),
    Data(D),
}

/// Pure deterministic Dual-Lane Mailbox matching docs/DESIGN.md §4.2.
/// Control signals (stop, cancel, preempt, steer, shutdown) ALWAYS preempt data streams.
#[derive(Debug, Clone)]
pub struct DualLaneMailbox<C, D> {
    control: VecDeque<C>,
    data: VecDeque<D>,
    control_capacity: usize,
    data_capacity: usize,
}

impl<C, D> DualLaneMailbox<C, D> {
    pub fn new(control_capacity: usize, data_capacity: usize) -> Self {
        Self {
            control: VecDeque::with_capacity(control_capacity.min(64)),
            data: VecDeque::with_capacity(data_capacity.min(512)),
            control_capacity,
            data_capacity,
        }
    }

    pub fn push_control(&mut self, item: C) -> Result<(), MailboxError> {
        if self.control.len() >= self.control_capacity {
            return Err(MailboxError::ControlLaneFull {
                capacity: self.control_capacity,
            });
        }
        self.control.push_back(item);
        Ok(())
    }

    pub fn push_data(&mut self, item: D) -> Result<(), MailboxError> {
        if self.data.len() >= self.data_capacity {
            return Err(MailboxError::DataLaneFull {
                capacity: self.data_capacity,
            });
        }
        self.data.push_back(item);
        Ok(())
    }

    /// Biased pop: strictly drains control lane before any data lane item.
    pub fn pop(&mut self) -> Option<LaneItem<C, D>> {
        if let Some(c) = self.control.pop_front() {
            return Some(LaneItem::Control(c));
        }
        self.data.pop_front().map(LaneItem::Data)
    }

    pub fn control_len(&self) -> usize {
        self.control.len()
    }

    pub fn data_len(&self) -> usize {
        self.data.len()
    }

    pub fn is_empty(&self) -> bool {
        self.control.is_empty() && self.data.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_lane_strictly_preempts_flooded_data_lane() {
        let mut mb = DualLaneMailbox::new(64, 512);
        for i in 0..500 {
            mb.push_data(i).unwrap();
        }
        mb.push_control("CANCEL").unwrap();
        mb.push_control("SHUTDOWN").unwrap();

        assert_eq!(mb.pop(), Some(LaneItem::Control("CANCEL")));
        assert_eq!(mb.pop(), Some(LaneItem::Control("SHUTDOWN")));
        assert_eq!(mb.pop(), Some(LaneItem::Data(0)));
    }
}
