#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufWriter};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::events::AcpEvent;
use crate::os_proc::ProcessTreeGuard;
use crate::preset::{AcpPreset, PresetError};
use crate::protocol::{
    AgentCapabilities, ClientCapabilities, ClientInfo, InitializeParams, InitializeResult,
    JsonRpcError, JsonRpcNotification, JsonRpcRequest, METHOD_INITIALIZE, METHOD_SESSION_CANCEL,
    METHOD_SESSION_FORK, METHOD_SESSION_LIST, METHOD_SESSION_LOAD, METHOD_SESSION_NEW,
    METHOD_SESSION_PROMPT, METHOD_SESSION_RESUME, METHOD_SESSION_SET_CONFIG_OPTION,
    METHOD_SESSION_SET_MODE, METHOD_SESSION_SET_MODEL, PermissionOutcome, PermissionRequestParams,
    RequestId, SessionCancelParams, SessionForkParams, SessionForkResult, SessionListParams,
    SessionListResult, SessionLoadParams, SessionLoadResult, SessionNewParams, SessionNewResult,
    SessionOpenStrategy, SessionPromptParams, SessionPromptResult, SessionResumeParams,
    SessionResumeResult, SessionSetConfigOptionParams, SessionSetModeParams, SessionSetModelParams,
    validate_prompt_payload,
};
use crate::transport::{
    PendingMap, PendingStartedMap, ReaderContext, SharedWriter, fail_all_pending, join_thread,
    remove_pending, spawn_reader_thread, spawn_stderr_thread, write_json_message,
};
use crate::wire_log::{WireLogBuffer, WireLogEntry, ZeroInjectionReport};

const DEFAULT_PROTOCOL_VERSION: u32 = 1;

/// Callback invoked for normalized ACP events emitted by a child process.
pub type EventHandler = Arc<dyn Fn(AcpEvent) + Send + Sync>;

/// Callback invoked when the agent sends `session/request_permission`.
///
/// The returned outcome is sent verbatim back to the agent.
pub type PermissionHandler =
    Arc<dyn Fn(RequestId, PermissionRequestParams) -> PermissionOutcome + Send + Sync>;

/// Unified error type returned by `acp-backend`.
#[derive(Debug)]
pub enum AcpError {
    Io(io::Error),
    Json(serde_json::Error),
    Rpc(JsonRpcError),
    Preset(PresetError),
    InvalidParams(String),
    UnsupportedCapability(String),
    ChannelClosed,
    Timeout(String),
    ProcessExited(String),
    Protocol(String),
}

impl fmt::Display for AcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "ACP I/O error: {err}"),
            Self::Json(err) => write!(f, "ACP JSON error: {err}"),
            Self::Rpc(err) => write!(f, "{err}"),
            Self::Preset(err) => write!(f, "{err}"),
            Self::InvalidParams(msg) => write!(f, "invalid ACP params: {msg}"),
            Self::UnsupportedCapability(msg) => write!(f, "unsupported ACP capability: {msg}"),
            Self::ChannelClosed => f.write_str("ACP response channel closed"),
            Self::Timeout(method) => write!(f, "ACP request timed out: {method}"),
            Self::ProcessExited(reason) => write!(f, "ACP process exited: {reason}"),
            Self::Protocol(msg) => write!(f, "ACP protocol error: {msg}"),
        }
    }
}

impl std::error::Error for AcpError {}

impl From<io::Error> for AcpError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<serde_json::Error> for AcpError {
    fn from(value: serde_json::Error) -> Self {
        Self::Json(value)
    }
}

impl From<PresetError> for AcpError {
    fn from(value: PresetError) -> Self {
        Self::Preset(value)
    }
}

/// Configuration for spawning a single ACP agent child process.
#[derive(Debug, Clone)]
pub struct AcpClientConfig {
    pub preset: AcpPreset,
    pub cwd: PathBuf,
    pub client_info: ClientInfo,
    pub request_timeout: Duration,
}

impl AcpClientConfig {
    #[must_use]
    pub fn new(preset: AcpPreset, cwd: PathBuf, client_info: ClientInfo) -> Self {
        Self {
            preset,
            cwd,
            client_info,
            request_timeout: Duration::from_secs(60),
        }
    }
}

/// Lazy, long-lived ACP JSON-RPC 2.0 client bound to one `(preset, cwd)`.
pub struct AcpProcess {
    preset: AcpPreset,
    cwd: PathBuf,
    client_info: ClientInfo,
    request_timeout: Duration,
    next_id: AtomicU64,
    alive: Arc<AtomicBool>,
    writer: SharedWriter,
    pending: PendingMap,
    pending_started: PendingStartedMap,
    wire_log: Arc<WireLogBuffer>,
    capabilities: Mutex<AgentCapabilities>,
    os_guard: ProcessTreeGuard,
    child: Mutex<Option<Child>>,
    on_event: Option<EventHandler>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
    stderr_thread: Mutex<Option<JoinHandle<()>>>,
}

impl AcpProcess {
    /// Spawn the configured ACP command verbatim with inherited environment.
    ///
    /// No credentials are read and no API/BaseURL variables are modified.
    pub fn spawn(
        config: AcpClientConfig,
        on_event: Option<EventHandler>,
        on_permission: Option<PermissionHandler>,
    ) -> Result<Self, AcpError> {
        config.preset.validate()?;

        let mut command = Command::new(&config.preset.command);
        command
            .args(&config.preset.args)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        ProcessTreeGuard::configure_command(&mut command);

        let mut child = command.spawn()?;
        let os_guard = ProcessTreeGuard::adopt(&child);
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| AcpError::Protocol("child stdin pipe unavailable".to_owned()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| AcpError::Protocol("child stdout pipe unavailable".to_owned()))?;
        let stderr = child.stderr.take();

        let writer: SharedWriter = Arc::new(Mutex::new(Some(BufWriter::new(stdin))));
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_started: PendingStartedMap = Arc::new(Mutex::new(HashMap::new()));
        let wire_log = Arc::new(WireLogBuffer::default_buffer());
        let alive = Arc::new(AtomicBool::new(true));

        let reader_ctx = ReaderContext {
            writer: Arc::clone(&writer),
            pending: Arc::clone(&pending),
            pending_started: Arc::clone(&pending_started),
            wire_log: Arc::clone(&wire_log),
            alive: Arc::clone(&alive),
            on_event: on_event.clone(),
            on_permission,
        };
        let reader_thread = spawn_reader_thread(stdout, reader_ctx)?;

        let stderr_thread = match stderr {
            Some(err_pipe) => Some(spawn_stderr_thread(err_pipe, on_event.clone())?),
            None => None,
        };

        Ok(Self {
            preset: config.preset,
            cwd: config.cwd,
            client_info: config.client_info,
            request_timeout: config.request_timeout,
            next_id: AtomicU64::new(1),
            alive,
            writer,
            pending,
            pending_started,
            wire_log,
            capabilities: Mutex::new(AgentCapabilities::default()),
            os_guard,
            child: Mutex::new(Some(child)),
            on_event,
            reader_thread: Mutex::new(Some(reader_thread)),
            stderr_thread: Mutex::new(stderr_thread),
        })
    }

    #[must_use]
    pub fn preset(&self) -> &AcpPreset {
        &self.preset
    }

    #[must_use]
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    #[must_use]
    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn capabilities(&self) -> AgentCapabilities {
        self.capabilities
            .lock()
            .map_or_else(|_| AgentCapabilities::default(), |c| c.clone())
    }

    #[must_use]
    pub fn wire_log_snapshot(&self) -> Vec<WireLogEntry> {
        self.wire_log.snapshot()
    }

    pub fn clear_wire_log(&self) {
        self.wire_log.clear();
    }

    #[must_use]
    pub fn zero_injection_report(&self) -> ZeroInjectionReport {
        ZeroInjectionReport::from_preset(&self.preset)
    }

    pub fn initialize(&self) -> Result<InitializeResult, AcpError> {
        let params = InitializeParams {
            protocol_version: DEFAULT_PROTOCOL_VERSION,
            client_capabilities: ClientCapabilities::default(),
            client_info: self.client_info.clone(),
        };
        let result: InitializeResult = self.call_typed(METHOD_INITIALIZE, &params)?;
        if let Ok(mut caps) = self.capabilities.lock() {
            *caps = result.agent_capabilities.clone();
        }
        Ok(result)
    }

    pub fn session_new(&self, params: SessionNewParams) -> Result<SessionNewResult, AcpError> {
        self.call_typed(METHOD_SESSION_NEW, &params)
    }

    pub fn session_load(&self, params: SessionLoadParams) -> Result<SessionLoadResult, AcpError> {
        self.call_typed(METHOD_SESSION_LOAD, &params)
    }

    pub fn session_resume(
        &self,
        params: SessionResumeParams,
    ) -> Result<SessionResumeResult, AcpError> {
        self.call_typed(METHOD_SESSION_RESUME, &params)
    }

    /// Open an existing session or start a new one strictly following negotiated capabilities.
    pub fn open_session_smart(
        &self,
        session_id: Option<&str>,
        cwd: impl Into<String>,
    ) -> Result<SessionNewResult, AcpError> {
        let cwd_str = cwd.into();
        let Some(sid) = session_id.filter(|s| !s.trim().is_empty()) else {
            return self.session_new(SessionNewParams::new(cwd_str));
        };
        match self.capabilities().open_strategy() {
            SessionOpenStrategy::ResumeHotAttach => {
                let res = self.session_resume(SessionResumeParams::new(sid, cwd_str))?;
                Ok(SessionNewResult {
                    session_id: res.session_id.unwrap_or_else(|| sid.to_owned()),
                    modes: res.modes,
                    models: res.models,
                    config_options: res.config_options,
                })
            }
            SessionOpenStrategy::LoadWithReplay => {
                let res = self.session_load(SessionLoadParams::new(sid, cwd_str))?;
                Ok(SessionNewResult {
                    session_id: res.session_id.unwrap_or_else(|| sid.to_owned()),
                    modes: res.modes,
                    models: res.models,
                    config_options: res.config_options,
                })
            }
            SessionOpenStrategy::NewOnly => self.session_new(SessionNewParams::new(cwd_str)),
        }
    }

    pub fn session_fork(&self, params: SessionForkParams) -> Result<SessionForkResult, AcpError> {
        self.call_typed(METHOD_SESSION_FORK, &params)
    }

    /// Rewind a session by forking from an optional `message_id` when supported by the agent.
    pub fn rewind_via_fork(
        &self,
        session_id: &str,
        message_id: Option<&str>,
    ) -> Result<SessionForkResult, AcpError> {
        if !self.capabilities().fork_session {
            return Err(AcpError::UnsupportedCapability(
                "agent does not advertise fork_session capability".to_owned(),
            ));
        }
        let mut params = SessionForkParams::new(session_id, self.cwd.to_string_lossy().into_owned());
        params.message_id = message_id.map(str::to_owned);
        self.session_fork(params)
    }

    pub fn session_list(&self, params: SessionListParams) -> Result<SessionListResult, AcpError> {
        self.call_typed(METHOD_SESSION_LIST, &params)
    }

    /// Forward user-authored prompt blocks verbatim without injecting any instructions.
    pub fn session_prompt(
        &self,
        params: SessionPromptParams,
    ) -> Result<SessionPromptResult, AcpError> {
        validate_prompt_payload(&params).map_err(AcpError::InvalidParams)?;
        let session_id = params.session_id.clone();
        let result: SessionPromptResult = self.call_typed(METHOD_SESSION_PROMPT, &params)?;
        if let Some(handler) = &self.on_event {
            handler(AcpEvent::TurnCompleted {
                session_id,
                stop_reason: result.stop_reason.clone(),
            });
        }
        Ok(result)
    }

    pub fn session_cancel(&self, session_id: impl Into<String>) -> Result<(), AcpError> {
        let params = SessionCancelParams {
            session_id: session_id.into(),
        };
        let value = serde_json::to_value(params)?;
        self.notify(METHOD_SESSION_CANCEL, value)
    }

    pub fn session_set_model(&self, params: SessionSetModelParams) -> Result<Value, AcpError> {
        let value = serde_json::to_value(params)?;
        self.request(METHOD_SESSION_SET_MODEL, value)
    }

    pub fn session_set_mode(&self, params: SessionSetModeParams) -> Result<Value, AcpError> {
        let value = serde_json::to_value(params)?;
        self.request(METHOD_SESSION_SET_MODE, value)
    }

    pub fn session_set_config_option(
        &self,
        params: SessionSetConfigOptionParams,
    ) -> Result<Value, AcpError> {
        let value = serde_json::to_value(params)?;
        self.request(METHOD_SESSION_SET_CONFIG_OPTION, value)
    }

    /// Send a JSON-RPC request and wait for its correlated response.
    pub fn request(&self, method: &str, params: Value) -> Result<Value, AcpError> {
        if !self.is_alive() {
            return Err(AcpError::ProcessExited("process is not running".to_owned()));
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::sync_channel(1);
        {
            let mut map = self
                .pending
                .lock()
                .map_err(|_| AcpError::Protocol("pending map lock poisoned".to_owned()))?;
            map.insert(id, tx);
        }
        if let Ok(mut started) = self.pending_started.lock() {
            started.insert(id, Instant::now());
        }

        let msg = JsonRpcRequest::new(RequestId::Number(id), method, Some(params));
        if let Err(err) = write_json_message(&self.writer, &self.wire_log, Some(method), &msg) {
            remove_pending(&self.pending, &self.pending_started, id);
            return Err(err);
        }

        match rx.recv_timeout(self.request_timeout) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => {
                remove_pending(&self.pending, &self.pending_started, id);
                Err(AcpError::Timeout(method.to_owned()))
            }
            Err(RecvTimeoutError::Disconnected) => {
                remove_pending(&self.pending, &self.pending_started, id);
                Err(AcpError::ChannelClosed)
            }
        }
    }

    /// Send a JSON-RPC notification without waiting for a response.
    pub fn notify(&self, method: &str, params: Value) -> Result<(), AcpError> {
        if !self.is_alive() {
            return Err(AcpError::ProcessExited("process is not running".to_owned()));
        }
        let msg = JsonRpcNotification::new(method, Some(params));
        write_json_message(&self.writer, &self.wire_log, Some(method), &msg)
    }

    /// Cleanly close stdin, terminate the OS process tree if running, and join reader threads.
    pub fn shutdown(&self) -> Result<(), AcpError> {
        self.alive.store(false, Ordering::Release);

        if let Ok(mut guard) = self.writer.lock() {
            guard.take();
        }

        fail_all_pending(&self.pending, &self.pending_started, "process shutdown requested");
        self.os_guard.terminate();

        if let Ok(mut guard) = self.child.lock()
            && let Some(mut child) = guard.take()
        {
            if let Ok(None) = child.try_wait()
                && let Err(err) = child.kill()
                && err.kind() != io::ErrorKind::InvalidInput
            {
                return Err(AcpError::Io(err));
            }
            if let Err(err) = child.wait() {
                return Err(AcpError::Io(err));
            }
        }

        join_thread(&self.reader_thread);
        join_thread(&self.stderr_thread);
        Ok(())
    }

    fn call_typed<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<R, AcpError> {
        let value = serde_json::to_value(params)?;
        let raw = self.request(method, value)?;
        let decoded = serde_json::from_value(raw)?;
        Ok(decoded)
    }
}

impl Drop for AcpProcess {
    fn drop(&mut self) {
        if let Err(_err) = self.shutdown() {
            self.alive.store(false, Ordering::Release);
        }
    }
}
