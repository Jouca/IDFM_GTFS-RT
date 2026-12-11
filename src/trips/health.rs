//! Judges whether a SIRI payload can be trusted, and when to publish without real-time data.

use std::collections::VecDeque;

const COLLAPSE_RATIO: f64 = 0.3;
const MIN_HISTORY: usize = 5;
/// Below this median the volume is too small (night) for a drop to mean anything.
const MIN_REFERENCE: usize = 1000;
pub const MAX_HOLD_CYCLES: u32 = 10;
const DEGRADE_AFTER_FAILURES: u32 = 10;
const HISTORY_SIZE: usize = 30;

#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    Publish,
    /// Keep the previous feed: this payload lost most of its journeys.
    Hold,
}

#[derive(Debug, Default)]
pub struct SiriHealth {
    history: VecDeque<usize>,
    pub held_in_a_row: u32,
    pub failures_in_a_row: u32,
}

impl SiriHealth {
    pub fn on_payload(&mut self, journeys: usize) -> Verdict {
        self.failures_in_a_row = 0;
        let median = self.median();
        let collapse = self.history.len() >= MIN_HISTORY
            && median >= MIN_REFERENCE
            && (journeys as f64) < COLLAPSE_RATIO * median as f64;
        if collapse && self.held_in_a_row < MAX_HOLD_CYCLES {
            self.held_in_a_row += 1;
            return Verdict::Hold;
        }
        self.held_in_a_row = 0;
        self.history.push_back(journeys);
        while self.history.len() > HISTORY_SIZE {
            self.history.pop_front();
        }
        Verdict::Publish
    }

    /// Returns true once the outage is long enough to stop serving old predictions.
    pub fn on_fetch_failure(&mut self) -> bool {
        self.failures_in_a_row += 1;
        self.failures_in_a_row >= DEGRADE_AFTER_FAILURES
    }

    pub fn median(&self) -> usize {
        let mut sorted: Vec<usize> = self.history.iter().copied().collect();
        sorted.sort_unstable();
        sorted.get(sorted.len() / 2).copied().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holds_a_collapsed_payload_for_a_limited_number_of_cycles() {
        let mut health = SiriHealth::default();
        for _ in 0..MIN_HISTORY {
            assert_eq!(health.on_payload(10_000), Verdict::Publish);
        }
        for _ in 0..MAX_HOLD_CYCLES {
            assert_eq!(health.on_payload(100), Verdict::Hold);
        }
        assert_eq!(health.on_payload(100), Verdict::Publish);
    }

    #[test]
    fn small_volumes_and_short_history_are_never_held() {
        let mut health = SiriHealth::default();
        assert_eq!(health.on_payload(10_000), Verdict::Publish);
        assert_eq!(health.on_payload(1), Verdict::Publish);
        let mut night = SiriHealth::default();
        for _ in 0..10 {
            night.on_payload(500);
        }
        assert_eq!(night.on_payload(1), Verdict::Publish);
    }

    #[test]
    fn degrades_after_ten_failures_and_recovers_on_a_payload() {
        let mut health = SiriHealth::default();
        let results: Vec<bool> = (0..10).map(|_| health.on_fetch_failure()).collect();
        assert_eq!(results.iter().filter(|r| **r).count(), 1);
        health.on_payload(10);
        assert!(!health.on_fetch_failure());
    }
}
