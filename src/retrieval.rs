use std::collections::HashMap;

use crate::header::HistoryEntry;

struct PendingRetrieval {
    entry: HistoryEntry,
    first_seen_ms: u64,
    next_report_ms: u64,
    backoff_ms: u64,
}

/// Missing messages the caller can fetch by their retrieval hint, each reported again after a
/// backoff that doubles, until it arrives or the dependency timeout passes.
pub struct Retrieval {
    initial_backoff_ms: u64,
    timeout_ms: u64,
    pending: HashMap<String, PendingRetrieval>,
}

impl Retrieval {
    pub fn new(initial_backoff_ms: u64, timeout_ms: u64) -> Self {
        Self {
            initial_backoff_ms,
            timeout_ms,
            pending: HashMap::new(),
        }
    }

    /// Starts tracking the hinted entries not tracked yet, and returns them to report now.
    pub fn track(&mut self, missing: &[HistoryEntry], now_ms: u64) -> Vec<HistoryEntry> {
        let mut new_entries = Vec::new();
        for entry in missing {
            if entry.retrieval_hint.is_none() || self.pending.contains_key(&entry.message_id) {
                continue;
            }
            self.pending.insert(
                entry.message_id.clone(),
                PendingRetrieval {
                    entry: entry.clone(),
                    first_seen_ms: now_ms,
                    next_report_ms: now_ms + self.initial_backoff_ms,
                    backoff_ms: self.initial_backoff_ms,
                },
            );
            new_entries.push(entry.clone());
        }
        new_entries
    }

    pub fn on_message_received(&mut self, message_id: &str) {
        self.pending.remove(message_id);
    }

    /// Drops the entries past the timeout, and returns those due to be reported again.
    pub fn take_due(&mut self, now_ms: u64) -> Vec<HistoryEntry> {
        let timeout_ms = self.timeout_ms;
        self.pending
            .retain(|_, pending| now_ms < pending.first_seen_ms + timeout_ms);
        let mut due = Vec::new();
        for pending in self.pending.values_mut() {
            if pending.next_report_ms <= now_ms {
                pending.backoff_ms = pending.backoff_ms.saturating_mul(2);
                pending.next_report_ms = now_ms.saturating_add(pending.backoff_ms);
                due.push(pending.entry.clone());
            }
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BACKOFF_MS: u64 = 30_000;
    const TIMEOUT_MS: u64 = 600_000;

    fn retrieval() -> Retrieval {
        Retrieval::new(BACKOFF_MS, TIMEOUT_MS)
    }

    fn hinted(message_id: &str) -> HistoryEntry {
        HistoryEntry {
            message_id: message_id.into(),
            retrieval_hint: Some(message_id.as_bytes().to_vec()),
            sender_id: None,
        }
    }

    #[test]
    fn reports_a_tracked_entry_again_after_a_doubling_backoff() {
        let mut retrieval = retrieval();
        assert_eq!(retrieval.track(&[hinted("m1")], 0).len(), 1);
        assert!(retrieval.track(&[hinted("m1")], 1).is_empty());

        assert!(retrieval.take_due(BACKOFF_MS - 1).is_empty());
        assert_eq!(retrieval.take_due(BACKOFF_MS).len(), 1);
        assert!(retrieval.take_due(3 * BACKOFF_MS - 1).is_empty());
        assert_eq!(retrieval.take_due(3 * BACKOFF_MS).len(), 1);
        assert!(retrieval.take_due(7 * BACKOFF_MS - 1).is_empty());
        assert_eq!(retrieval.take_due(7 * BACKOFF_MS).len(), 1);
    }

    #[test]
    fn skips_an_entry_without_a_hint() {
        let mut retrieval = retrieval();
        let unhinted = HistoryEntry {
            retrieval_hint: None,
            ..hinted("m1")
        };

        assert!(retrieval.track(&[unhinted], 0).is_empty());
        assert_eq!(retrieval.track(&[hinted("m1")], 1).len(), 1);
    }

    #[test]
    fn receiving_the_message_stops_its_reports() {
        let mut retrieval = retrieval();
        retrieval.track(&[hinted("m1")], 0);
        retrieval.on_message_received("m1");

        assert!(retrieval.take_due(u64::MAX).is_empty());
    }

    #[test]
    fn stops_reporting_after_the_timeout() {
        let mut retrieval = retrieval();
        retrieval.track(&[hinted("m1")], 0);

        assert!(retrieval.take_due(TIMEOUT_MS).is_empty());
        assert_eq!(retrieval.track(&[hinted("m1")], TIMEOUT_MS).len(), 1);
    }
}
