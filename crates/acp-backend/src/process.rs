#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::discovery::resolve_command_path;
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
    PendingMap, PendingPermissions, PendingStartedMap, ReaderContext, SharedWriter,
    clear_pending_permissions, close_writer, fail_all_pending, join_thread, remove_pending,
    spawn_reader_thread, spawn_stderr_thread, spawn_writer_thread,
    write_json_message_with_deadline,
};
use crate::wire_log::{WireLogBuffer, WireLogEntry, ZeroInjectionReport};

const DEFAULT_PROTOCOL_VERSION: u32 = 1;
const PROMPT_CANCEL_GRACE: Duration = Duration::from_secs(2);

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
    /// Optional timeout applied to `session/prompt` responses (`None` waits until completion).
    pub prompt_timeout: Option<Duration>,
}

impl AcpClientConfig {
    #[must_use]
    pub fn new(preset: AcpPreset, cwd: PathBuf, client_info: ClientInfo) -> Self {
        Self {
            preset,
            cwd,
            client_info,
            request_timeout: Duration::from_secs(60),
            prompt_timeout: None,
        }
    }
}

struct SpawnCleanupGuard {
    alive: Arc<AtomicBool>,
    child: Option<Child>,
    os_guard: Option<ProcessTreeGuard>,
    writer: Option<SharedWriter>,
    reader_thread: Option<JoinHandle<()>>,
    stderr_thread: Option<JoinHandle<()>>,
    writer_thread: Option<JoinHandle<()>>,
}

impl Drop for SpawnCleanupGuard {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        if let Some(os_guard) = self.os_guard.take() {
            os_guard.terminate();
            drop(os_guard);
        }
        if let Some(mut child) = self.child.take() {
            if let Ok(None) = child.try_wait() {
                drop(child.kill());
            }
            drop(child.wait());
        }
        if let Some(writer) = self.writer.take() {
            close_writer(&writer);
        }
        for slot in [
            self.reader_thread.take(),
            self.stderr_thread.take(),
            self.writer_thread.take(),
        ]
        .into_iter()
        .flatten()
        {
            drop(slot.join());
        }
    }
}

/// Lazy, long-lived ACP JSON-RPC 2.0 client bound to one `(preset, cwd)`.
pub struct AcpProcess {
    preset: AcpPreset,
    cwd: PathBuf,
    client_info: ClientInfo,
    request_timeout: Duration,
    prompt_timeout: Option<Duration>,
    next_id: AtomicU64,
    alive: Arc<AtomicBool>,
    writer: SharedWriter,
    pending: PendingMap,
    pending_started: PendingStartedMap,
    pending_permissions: PendingPermissions,
    wire_log: Arc<WireLogBuffer>,
    capabilities: Mutex<AgentCapabilities>,
    os_guard: ProcessTreeGuard,
    child: Mutex<Option<Child>>,
    on_event: Option<EventHandler>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
    stderr_thread: Mutex<Option<JoinHandle<()>>>,
    writer_thread: Mutex<Option<JoinHandle<()>>>,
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

        let program = resolve_command_path(&config.preset.command)
            .unwrap_or_else(|| PathBuf::from(&config.preset.command));
        let mut command = Command::new(&program);
        command
            .args(&config.preset.args)
            .current_dir(&config.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        ProcessTreeGuard::configure_command(&mut command);

        let child = command.spawn()?;
        let alive = Arc::new(AtomicBool::new(true));
        let mut cleanup = SpawnCleanupGuard {
            alive: Arc::clone(&alive),
            child: Some(child),
            os_guard: None,
            writer: None,
            reader_thread: None,
            stderr_thread: None,
            writer_thread: None,
        };

        let os_guard = match cleanup.child.as_ref() {
            Some(c) => ProcessTreeGuard::adopt(c)?,
            None => return Err(AcpError::Protocol("spawned child missing".to_owned())),
        };
        cleanup.os_guard = Some(os_guard);

        let (stdin, stdout, stderr) = match cleanup.child.as_mut() {
            Some(c) => (
                c.stdin
                    .take()
                    .ok_or_else(|| AcpError::Protocol("child stdin pipe unavailable".to_owned()))?,
                c.stdout
                    .take()
                    .ok_or_else(|| AcpError::Protocol("child stdout pipe unavailable".to_owned()))?,
                c.stderr.take(),
            ),
            None => return Err(AcpError::Protocol("spawned child missing".to_owned())),
        };

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_started: PendingStartedMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_permissions: PendingPermissions = Arc::new(Mutex::new(HashSet::new()));
        let wire_log = Arc::new(WireLogBuffer::default_buffer());

        let (writer, writer_thread) = spawn_writer_thread(stdin, Arc::clone(&wire_log))?;
        cleanup.writer = Some(Arc::clone(&writer));
        cleanup.writer_thread = Some(writer_thread);

        let reader_ctx = ReaderContext {
            writer: Arc::clone(&writer),
            pending: Arc::clone(&pending),
            pending_started: Arc::clone(&pending_started),
            pending_permissions: Arc::clone(&pending_permissions),
            wire_log: Arc::clone(&wire_log),
            alive: Arc::clone(&alive),
            on_event: on_event.clone(),
            on_permission,
        };
        let reader_thread = spawn_reader_thread(stdout, reader_ctx)?;
        cleanup.reader_thread = Some(reader_thread);

        let stderr_thread = match stderr {
            Some(err_pipe) => {
                let handle = spawn_stderr_thread(err_pipe, on_event.clone())?;
                cleanup.stderr_thread = Some(handle);
                cleanup.stderr_thread.take()
            }
            None => None,
        };

        let child = cleanup.child.take();
        let os_guard = cleanup
            .os_guard
            .take()
            .ok_or_else(|| AcpError::Protocol("process tree guard missing".to_owned()))?;
        let writer = cleanup
            .writer
            .take()
            .ok_or_else(|| AcpError::Protocol("stdin writer missing".to_owned()))?;
        let reader_thread = cleanup.reader_thread.take();
        let writer_thread = cleanup.writer_thread.take();

        Ok(Self {
            preset: config.preset,
            cwd: config.cwd,
            client_info: config.client_info,
            request_timeout: config.request_timeout,
            prompt_timeout: config.prompt_timeout,
            next_id: AtomicU64::new(1),
            alive,
            writer,
            pending,
            pending_started,
            pending_permissions,
            wire_log,
            capabilities: Mutex::new(AgentCapabilities::default()),
            os_guard,
            child: Mutex::new(child),
            on_event,
            reader_thread: Mutex::new(reader_thread),
            stderr_thread: Mutex::new(stderr_thread),
            writer_thread: Mutex::new(writer_thread),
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
        if !self.capabilities().supports_fork_session() {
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
        let value = serde_json::to_value(&params)?;
        let (id, rx) = self.send_request(
            METHOD_SESSION_PROMPT,
            value,
            Instant::now() + self.request_timeout,
        )?;

        let raw = match self.prompt_timeout {
            None => match rx.recv() {
                Ok(res) => res?,
                Err(_) => {
                    remove_pending(&self.pending, &self.pending_started, id);
                    return Err(AcpError::ChannelClosed);
                }
            },
            Some(dur) => match rx.recv_timeout(dur) {
                Ok(res) => res?,
                Err(RecvTimeoutError::Disconnected) => {
                    remove_pending(&self.pending, &self.pending_started, id);
                    return Err(AcpError::ChannelClosed);
                }
                Err(RecvTimeoutError::Timeout) => {
                    drop(self.session_cancel(&session_id));
                    match rx.recv_timeout(PROMPT_CANCEL_GRACE) {
                        Ok(res) => res?,
                        Err(_) => {
                            remove_pending(&self.pending, &self.pending_started, id);
                            if let Some(handler) = &self.on_event {
                                handler(AcpEvent::TurnCompleted {
                                    session_id,
                                    stop_reason: Some("timeout_cancelled".to_owned()),
                                });
                            }
                            return Err(AcpError::Timeout(METHOD_SESSION_PROMPT.to_owned()));
                        }
                    }
                }
            },
        };

        let result: SessionPromptResult = serde_json::from_value(raw)?;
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

    /// Send a JSON-RPC request and wait up to `self.request_timeout` for its response.
    pub fn request(&self, method: &str, params: Value) -> Result<Value, AcpError> {
        self.request_with_timeout(method, params, Some(self.request_timeout))
    }

    /// Send a JSON-RPC request with an explicit response wait timeout (`None` waits until done).
    pub fn request_with_timeout(
        &self,
        method: &str,
        params: Value,
        response_timeout: Option<Duration>,
    ) -> Result<Value, AcpError> {
        let now = Instant::now();
        let deadline = response_timeout.map(|dur| now + dur);
        let write_deadline = match response_timeout {
            Some(dur) => now + self.request_timeout.min(dur),
            None => now + self.request_timeout,
        };
        let (id, rx) = self.send_request(method, params, write_deadline)?;
        let waited = match deadline {
            Some(end) => {
                let remaining = end.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    Err(AcpError::Timeout(method.to_owned()))
                } else {
                    rx.recv_timeout(remaining).map_err(|err| match err {
                        RecvTimeoutError::Timeout => AcpError::Timeout(method.to_owned()),
                        RecvTimeoutError::Disconnected => AcpError::ChannelClosed,
                    })
                }
            }
            None => rx.recv().map_err(|_| AcpError::ChannelClosed),
        };
        match waited {
            Ok(result) => result,
            Err(err) => {
                remove_pending(&self.pending, &self.pending_started, id);
                Err(err)
            }
        }
    }

    /// Send a JSON-RPC notification without waiting for a response.
    pub fn notify(&self, method: &str, params: Value) -> Result<(), AcpError> {
        if !self.is_alive() {
            return Err(AcpError::ProcessExited("process is not running".to_owned()));
        }
        let msg = JsonRpcNotification::new(method, Some(params));
        let deadline = Instant::now() + self.request_timeout;
        let res = write_json_message_with_deadline(&self.writer, Some(method), &msg, deadline);
        if matches!(res, Err(AcpError::Timeout(_))) {
            drop(self.shutdown());
        }
        res
    }

    /// Cleanly terminate the process tree, close writer, and join all background threads.
    pub fn shutdown(&self) -> Result<(), AcpError> {
        self.alive.store(false, Ordering::Release);
        clear_pending_permissions(&self.pending_permissions);
        fail_all_pending(
            &self.pending,
            &self.pending_started,
            "process shutdown requested",
        );

        self.os_guard.terminate();

        let mut wait_err: Option<AcpError> = None;
        if let Ok(mut guard) = self.child.lock()
            && let Some(mut child) = guard.take()
        {
            if let Ok(None) = child.try_wait()
                && let Err(err) = child.kill()
                && err.kind() != io::ErrorKind::InvalidInput
            {
                wait_err = Some(AcpError::Io(err));
            }
            if let Err(err) = child.wait()
                && wait_err.is_none()
            {
                wait_err = Some(AcpError::Io(err));
            }
        }

        close_writer(&self.writer);
        join_thread(&self.reader_thread);
        join_thread(&self.stderr_thread);
        join_thread(&self.writer_thread);

        match wait_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn send_request(
        &self,
        method: &str,
        params: Value,
        write_deadline: Instant,
    ) -> Result<(u64, Receiver<Result<Value, AcpError>>), AcpError> {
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
        if let Err(err) =
            write_json_message_with_deadline(&self.writer, Some(method), &msg, write_deadline)
        {
            remove_pending(&self.pending, &self.pending_started, id);
            if matches!(err, AcpError::Timeout(_)) {
                drop(self.shutdown());
            }
            return Err(err);
        }
        Ok((id, rx))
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
