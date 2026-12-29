#![forbid(unsafe_code)]

//! Standalone Agent Client Protocol (ACP) JSON-RPC 2.0 over stdio client.
//!
//! Strictly isolated from OpenCode's LLM provider loop: user prompts and attachments
//! are forwarded verbatim, no tools or MCP servers are injected, credentials are never
//! read, and permission requests are always surfaced to the UI handler.

pub mod events;
pub mod index;
pub mod pool;
pub mod preset;
pub mod process;
pub mod protocol;
mod transport;

pub use events::{AcpEvent, map_notification, map_permission_request};
pub use index::{SessionIndex, SessionIndexEntry};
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
    METHOD_SESSION_PROMPT, METHOD_SESSION_REQUEST_PERMISSION, METHOD_SESSION_SET_CONFIG_OPTION,
    METHOD_SESSION_SET_MODE, METHOD_SESSION_SET_MODEL, METHOD_SESSION_UPDATE, PermissionOption,
    PermissionOutcome, PermissionRequestParams, PermissionResponseResult, PromptContentBlock,
    RequestId, SessionCancelParams, SessionForkParams, SessionForkResult, SessionListParams,
    SessionListResult, SessionLoadParams, SessionLoadResult, SessionNewParams, SessionNewResult,
    SessionPromptParams, SessionPromptResult, SessionSetConfigOptionParams, SessionSetModeParams,
    SessionSetModelParams, SessionSummary, encode_json_line, parse_incoming_line,
    validate_prompt_payload,
};
