#![forbid(unsafe_code)]

use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// One user-authored prompt waiting to be sent when the current turn finishes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuedPrompt {
    pub text: String,
    pub queued_at_ms: u64,
}

/// Pure in-memory FIFO queue holding follow-up prompts keyed by `session_id`.
#[derive(Debug, Clone, Default)]
pub struct PromptQueue {
    queues: HashMap<String, VecDeque<QueuedPrompt>>,
}

impl PromptQueue {
    #[must_use]
    pub fn new() -> Self {
        Self {
            queues: HashMap::new(),
        }
    }

    /// Append a user prompt to the back of `session_id`'s queue using the current timestamp.
    pub fn enqueue(&mut self, session_id: impl Into<String>, text: impl Into<String>) -> QueuedPrompt {
        self.enqueue_with_timestamp(session_id, text, unix_timestamp_ms())
    }

    /// Append a user prompt with an explicit timestamp (ms since Unix epoch).
    pub fn enqueue_with_timestamp(
        &mut self,
        session_id: impl Into<String>,
        text: impl Into<String>,
        queued_at_ms: u64,
    ) -> QueuedPrompt {
        let item = QueuedPrompt {
            text: text.into(),
            queued_at_ms,
        };
        self.queues
            .entry(session_id.into())
            .or_default()
            .push_back(item.clone());
        item
    }

    /// Pop the oldest queued prompt for `session_id`, if any.
    pub fn pop_next(&mut self, session_id: &str) -> Option<QueuedPrompt> {
        let queue = self.queues.get_mut(session_id)?;
        let item = queue.pop_front();
        if queue.is_empty() {
            self.queues.remove(session_id);
        }
        item
    }

    /// Remove the queued prompt at `index` for `session_id`.
    pub fn remove(&mut self, session_id: &str, index: usize) -> Option<QueuedPrompt> {
        let queue = self.queues.get_mut(session_id)?;
        let item = queue.remove(index);
        if queue.is_empty() {
            self.queues.remove(session_id);
        }
        item
    }

    #[must_use]
    pub fn len(&self, session_id: &str) -> usize {
        self.queues.get(session_id).map_or(0, VecDeque::len)
    }

    #[must_use]
    pub fn is_empty(&self, session_id: &str) -> bool {
        self.len(session_id) == 0
    }

    #[must_use]
    pub fn items(&self, session_id: &str) -> Vec<&QueuedPrompt> {
        self.queues
            .get(session_id)
            .map_or_else(Vec::new, |q| q.iter().collect())
    }

    pub fn clear_session(&mut self, session_id: &str) {
        self.queues.remove(session_id);
    }
}

// Standalone native crate intentionally avoids depending on `opencode-platform`.
#[allow(clippy::disallowed_methods)]
fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
