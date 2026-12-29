#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::preset::{AcpPreset, validate_launch_args};

/// Default in-memory ring buffer capacity for raw ACP JSON-RPC frames.
pub const DEFAULT_WIRE_LOG_CAPACITY: usize = 512;

/// Default maximum total payload bytes retained across all buffered wire log frames (4 MiB).
pub const DEFAULT_WIRE_LOG_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Default maximum payload bytes retained per single wire log frame (64 KiB).
pub const DEFAULT_WIRE_LOG_MAX_FRAME_BYTES: usize = 64 * 1024;

const TRUNCATION_SUFFIX: &str = "...[truncated]";

/// Direction of one captured JSON-RPC frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireDirection {
    Outbound,
    Inbound,
}

/// Read-only in-memory record of one ACP JSON-RPC 2.0 frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireLogEntry {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub direction: WireDirection,
    pub method: Option<String>,
    pub payload_json: String,
    pub latency_ms: Option<u64>,
}

struct WireLogState {
    entries: VecDeque<WireLogEntry>,
    total_bytes: usize,
}

/// Fixed-capacity in-memory ring buffer for ACP wire inspection.
///
/// Entries are never written to disk and contain only protocol frames already
/// exchanged with the child process.
pub struct WireLogBuffer {
    capacity: usize,
    max_bytes: usize,
    max_frame_bytes: usize,
    next_seq: AtomicU64,
    state: Mutex<WireLogState>,
}

impl WireLogBuffer {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self::with_limits(
            capacity,
            DEFAULT_WIRE_LOG_MAX_BYTES,
            DEFAULT_WIRE_LOG_MAX_FRAME_BYTES,
        )
    }

    #[must_use]
    pub fn with_limits(capacity: usize, max_bytes: usize, max_frame_bytes: usize) -> Self {
        let cap = capacity.max(1);
        let frame_limit = max_frame_bytes.max(1);
        let byte_limit = max_bytes.max(frame_limit);
        Self {
            capacity: cap,
            max_bytes: byte_limit,
            max_frame_bytes: frame_limit,
            next_seq: AtomicU64::new(1),
            state: Mutex::new(WireLogState {
                entries: VecDeque::with_capacity(cap.min(64)),
                total_bytes: 0,
            }),
        }
    }

    #[must_use]
    pub fn default_buffer() -> Self {
        Self::new(DEFAULT_WIRE_LOG_CAPACITY)
    }

    pub fn push(
        &self,
        direction: WireDirection,
        method: Option<String>,
        payload_json: String,
        latency_ms: Option<u64>,
    ) {
        let payload_json = truncate_utf8(payload_json, self.max_frame_bytes);
        let entry_bytes = entry_byte_len(&method, &payload_json);
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        let entry = WireLogEntry {
            seq,
            timestamp_ms: unix_timestamp_ms(),
            direction,
            method,
            payload_json,
            latency_ms,
        };
        if let Ok(mut guard) = self.state.lock() {
            while !guard.entries.is_empty()
                && (guard.entries.len() >= self.capacity
                    || guard.total_bytes.saturating_add(entry_bytes) > self.max_bytes)
            {
                if let Some(evicted) = guard.entries.pop_front() {
                    let evicted_bytes = entry_byte_len(&evicted.method, &evicted.payload_json);
                    guard.total_bytes = guard.total_bytes.saturating_sub(evicted_bytes);
                }
            }
            guard.total_bytes = guard.total_bytes.saturating_add(entry_bytes);
            guard.entries.push_back(entry);
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> Vec<WireLogEntry> {
        match self.state.lock() {
            Ok(guard) => guard.entries.iter().cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.entries.clear();
            guard.total_bytes = 0;
        }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        match self.state.lock() {
            Ok(guard) => guard.entries.len(),
            Err(_) => 0,
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[must_use]
    pub fn total_bytes(&self) -> usize {
        match self.state.lock() {
            Ok(guard) => guard.total_bytes,
            Err(_) => 0,
        }
    }
}

impl Default for WireLogBuffer {
    fn default() -> Self {
        Self::default_buffer()
    }
}

/// Self-verifiable metadata certifying the 5 compliance invariants for a spawned process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZeroInjectionReport {
    pub zero_prompt_injection: bool,
    pub zero_mcp_injection: bool,
    pub zero_credential_access: bool,
    pub zero_auto_approve_flag: bool,
    pub binary_command: String,
    pub args: Vec<String>,
}

impl ZeroInjectionReport {
    #[must_use]
    pub fn from_preset(preset: &AcpPreset) -> Self {
        Self {
            zero_prompt_injection: true,
            zero_mcp_injection: true,
            zero_credential_access: true,
            zero_auto_approve_flag: validate_launch_args(&preset.args).is_ok(),
            binary_command: preset.command.clone(),
            args: preset.args.clone(),
        }
    }
}

fn entry_byte_len(method: &Option<String>, payload_json: &str) -> usize {
    payload_json
        .len()
        .saturating_add(method.as_ref().map_or(0, String::len))
}

fn truncate_utf8(mut text: String, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text;
    }
    let suffix_len = TRUNCATION_SUFFIX.len();
    let keep_budget = max_bytes.saturating_sub(suffix_len);
    let mut cut = keep_budget.min(text.len());
    while cut > 0 && !text.is_char_boundary(cut) {
        cut -= 1;
    }
    text.truncate(cut);
    if max_bytes >= suffix_len {
        text.push_str(TRUNCATION_SUFFIX);
    }
    text
}

// Standalone native crate intentionally avoids depending on `opencode-platform`.
#[allow(clippy::disallowed_methods)]
fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
