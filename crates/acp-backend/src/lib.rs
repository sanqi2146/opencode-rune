//! Standalone Agent Client Protocol (ACP) JSON-RPC 2.0 over stdio client.
//!
//! Strictly isolated from OpenCode's LLM provider loop: user prompts and attachments
//! are forwarded verbatim, no tools or MCP servers are injected, credentials are never
//! read, and permission requests are always surfaced to the UI handler.
//!
//! Every module except `os_proc` enforces `#![forbid(unsafe_code)]`; `os_proc` isolates
//! the minimal Win32 Job Object / Unix process-group teardown calls with `// SAFETY:` comments.

pub mod discovery;
pub mod events;
pub mod index;
mod os_proc;
pub mod pool;
pub mod preset;
pub mod process;
pub mod protocol;
mod protocol_types;
pub mod queue;
mod transport;
pub mod wire_log;

pub use discovery::{DiscoveredCli, discover_in_path, discover_local_clis, resolve_command_path};
pub use events::{AcpEvent, map_notification, map_permission_request, map_url_elicitation};
pub use index::{
    SessionBoardSummary, SessionIndex, SessionIndexEntry, SessionRunState, parse_remote_timestamp,
};
pub use pool::{AcpPool, PoolKey};
pub use preset::{
    AcpPreset, FORBIDDEN_LAUNCH_FLAGS, PresetError, builtin_presets, validate_launch_args,
};
pub use process::{
    AcpClientConfig, AcpError, AcpProcess, EventHandler, PermissionHandler,
};
pub use protocol::{
    AgentCapabilities, AgentInfo, ClientCapabilities, ClientInfo, IncomingMessage,
    InitializeParams, InitializeResult, JSONRPC_VERSION, JsonRpcError, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, METHOD_INITIALIZE, METHOD_SESSION_CANCEL,
    METHOD_SESSION_FORK, METHOD_SESSION_LIST, METHOD_SESSION_LOAD, METHOD_SESSION_NEW,
    METHOD_SESSION_PROMPT, METHOD_SESSION_REQUEST_PERMISSION, METHOD_SESSION_RESUME,
    METHOD_SESSION_SET_CONFIG_OPTION, METHOD_SESSION_SET_MODE, METHOD_SESSION_SET_MODEL,
    METHOD_SESSION_UPDATE, METHOD_URL_ELICITATION, PermissionOption, PermissionOutcome,
    PermissionRequestParams, PermissionResponseResult, PromptContentBlock, RequestId,
    SessionCancelParams, SessionForkParams, SessionForkResult, SessionListParams,
    SessionListResult, SessionLoadParams, SessionLoadResult, SessionNewParams, SessionNewResult,
    SessionOpenStrategy, SessionPromptParams, SessionPromptResult, SessionResumeParams,
    SessionResumeResult, SessionSetConfigOptionParams, SessionSetModeParams, SessionSetModelParams,
    SessionSummary, UrlElicitationParams, encode_json_line, parse_incoming_line,
    validate_prompt_payload,
};
pub use queue::{PromptQueue, QueuedPrompt};
pub use wire_log::{
    DEFAULT_WIRE_LOG_CAPACITY, DEFAULT_WIRE_LOG_MAX_BYTES, DEFAULT_WIRE_LOG_MAX_FRAME_BYTES,
    WireDirection, WireLogBuffer, WireLogEntry, ZeroInjectionReport,
};
