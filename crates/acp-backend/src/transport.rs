#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::process::{ChildStderr, ChildStdin, ChildStdout};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;

use crate::events::{AcpEvent, map_notification, map_permission_request, map_url_elicitation};
use crate::process::{AcpError, EventHandler, PermissionHandler};
use crate::protocol::{
    IncomingMessage, JsonRpcError, JsonRpcRequest, JsonRpcResponse,
    METHOD_SESSION_REQUEST_PERMISSION, METHOD_URL_ELICITATION, PermissionOutcome,
    PermissionResponseResult, RequestId, encode_json_line, parse_incoming_line,
};
use crate::wire_log::{WireDirection, WireLogBuffer};

const JSONRPC_INVALID_PARAMS: i64 = -32602;
const JSONRPC_METHOD_NOT_FOUND: i64 = -32601;
const WRITER_QUEUE_CAPACITY: usize = 64;
const WRITER_POLL_STEP: Duration = Duration::from_millis(5);
const DEFAULT_BEST_EFFORT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) type PendingMap = Arc<Mutex<HashMap<u64, SyncSender<Result<Value, AcpError>>>>>;
pub(crate) type PendingStartedMap = Arc<Mutex<HashMap<u64, Instant>>>;
pub(crate) type PendingPermissions = Arc<Mutex<HashSet<RequestId>>>;
pub(crate) type SharedWriter = Arc<Mutex<Option<SyncSender<WriteJob>>>>;

pub(crate) struct WriteJob {
    line: String,
    method: Option<String>,
    done: SyncSender<Result<(), AcpError>>,
}

pub(crate) struct ReaderContext {
    pub(crate) writer: SharedWriter,
    pub(crate) pending: PendingMap,
    pub(crate) pending_started: PendingStartedMap,
    pub(crate) pending_permissions: PendingPermissions,
    pub(crate) wire_log: Arc<WireLogBuffer>,
    pub(crate) alive: Arc<AtomicBool>,
    pub(crate) on_event: Option<EventHandler>,
    pub(crate) on_permission: Option<PermissionHandler>,
}

pub(crate) fn spawn_writer_thread(
    stdin: ChildStdin,
    wire_log: Arc<WireLogBuffer>,
) -> Result<(SharedWriter, JoinHandle<()>), AcpError> {
    let (tx, rx) = mpsc::sync_channel::<WriteJob>(WRITER_QUEUE_CAPACITY);
    let handle = thread::Builder::new()
        .name("acp-stdin-writer".to_owned())
        .spawn(move || {
            let mut writer = BufWriter::new(stdin);
            while let Ok(job) = rx.recv() {
                let res = writer
                    .write_all(job.line.as_bytes())
                    .and_then(|()| writer.flush())
                    .map_err(AcpError::Io);
                if res.is_ok() {
                    let trimmed = job.line.trim_end_matches('\n').to_owned();
                    wire_log.push(WireDirection::Outbound, job.method, trimmed, None);
                }
                let failed = res.is_err();
                drop(job.done.send(res));
                if failed {
                    break;
                }
            }
        })?;
    Ok((Arc::new(Mutex::new(Some(tx))), handle))
}

pub(crate) fn close_writer(writer: &SharedWriter) {
    if let Ok(mut guard) = writer.lock() {
        drop(guard.take());
    }
}

pub(crate) fn write_json_message_with_deadline<T: Serialize>(
    writer: &SharedWriter,
    method: Option<&str>,
    msg: &T,
    deadline: Instant,
) -> Result<(), AcpError> {
    let line = encode_json_line(msg)?;
    let sender = {
        let guard = writer
            .lock()
            .map_err(|_| AcpError::Protocol("stdin writer lock poisoned".to_owned()))?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| AcpError::ProcessExited("stdin pipe closed".to_owned()))?
    };

    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let mut job = WriteJob {
        line,
        method: method.map(str::to_owned),
        done: done_tx,
    };
    let label = method.unwrap_or("unknown");

    loop {
        match sender.try_send(job) {
            Ok(()) => break,
            Err(TrySendError::Disconnected(_)) => {
                return Err(AcpError::ProcessExited("stdin writer exited".to_owned()));
            }
            Err(TrySendError::Full(returned)) => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(AcpError::Timeout(format!("write queue timeout: {label}")));
                }
                thread::sleep(WRITER_POLL_STEP.min(deadline.saturating_duration_since(now)));
                job = returned;
            }
        }
    }

    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(AcpError::Timeout(format!("write flush timeout: {label}")));
    }
    match done_rx.recv_timeout(remaining) {
        Ok(res) => res,
        Err(RecvTimeoutError::Timeout) => {
            Err(AcpError::Timeout(format!("write flush timeout: {label}")))
        }
        Err(RecvTimeoutError::Disconnected) => {
            Err(AcpError::ProcessExited("stdin writer exited".to_owned()))
        }
    }
}

pub(crate) fn remove_pending(
    pending: &PendingMap,
    pending_started: &PendingStartedMap,
    id: u64,
) {
    if let Ok(mut map) = pending.lock() {
        map.remove(&id);
    }
    if let Ok(mut started) = pending_started.lock() {
        started.remove(&id);
    }
}

pub(crate) fn fail_all_pending(
    pending: &PendingMap,
    pending_started: &PendingStartedMap,
    reason: &str,
) {
    let waiters: Vec<SyncSender<Result<Value, AcpError>>> = match pending.lock() {
        Ok(mut map) => map.drain().map(|(_, tx)| tx).collect(),
        Err(_) => return,
    };
    if let Ok(mut started) = pending_started.lock() {
        started.clear();
    }
    for tx in waiters {
        drop(tx.send(Err(AcpError::ProcessExited(reason.to_owned()))));
    }
}

pub(crate) fn clear_pending_permissions(perms: &PendingPermissions) {
    if let Ok(mut guard) = perms.lock() {
        guard.clear();
    }
}

pub(crate) fn join_thread(slot: &Mutex<Option<JoinHandle<()>>>) {
    let handle = match slot.lock() {
        Ok(mut guard) => guard.take(),
        Err(_) => None,
    };
    if let Some(join) = handle
        && join.thread().id() != thread::current().id()
    {
        drop(join.join());
    }
}

pub(crate) fn spawn_reader_thread(
    stdout: ChildStdout,
    ctx: ReaderContext,
) -> Result<JoinHandle<()>, AcpError> {
    let handle = thread::Builder::new()
        .name("acp-stdout-reader".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let mut exit_reason = "stdout EOF".to_owned();

            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        handle_stdout_line(trimmed, &ctx);
                    }
                    Err(err) => {
                        exit_reason = format!("stdout read error: {err}");
                        break;
                    }
                }
            }

            ctx.alive.store(false, Ordering::Release);
            clear_pending_permissions(&ctx.pending_permissions);
            fail_all_pending(&ctx.pending, &ctx.pending_started, &exit_reason);
            if let Some(handler) = &ctx.on_event {
                handler(AcpEvent::ProcessExited {
                    status: None,
                    reason: exit_reason,
                });
            }
        })?;
    Ok(handle)
}

fn handle_stdout_line(trimmed: &str, ctx: &ReaderContext) {
    match parse_incoming_line(trimmed) {
        Ok(IncomingMessage::Response(resp)) => {
            let latency_ms = take_latency_ms(&ctx.pending_started, &resp.id);
            ctx.wire_log.push(
                WireDirection::Inbound,
                None,
                trimmed.to_owned(),
                latency_ms,
            );
            dispatch_response(&ctx.pending, resp);
        }
        Ok(IncomingMessage::Notification(notif)) => {
            ctx.wire_log.push(
                WireDirection::Inbound,
                Some(notif.method.clone()),
                trimmed.to_owned(),
                None,
            );
            if let Some(handler) = &ctx.on_event
                && let Some(event) = map_notification(&notif)
            {
                handler(event);
            }
        }
        Ok(IncomingMessage::Request(req)) => {
            ctx.wire_log.push(
                WireDirection::Inbound,
                Some(req.method.clone()),
                trimmed.to_owned(),
                None,
            );
            handle_server_request(req, ctx);
        }
        Err(err) => {
            ctx.wire_log.push(
                WireDirection::Inbound,
                None,
                trimmed.to_owned(),
                None,
            );
            if let Some(handler) = &ctx.on_event {
                handler(AcpEvent::ProtocolError {
                    message: format!("failed to parse ACP stdout line: {err}"),
                });
            }
        }
    }
}

pub(crate) fn spawn_stderr_thread(
    stderr: ChildStderr,
    on_event: Option<EventHandler>,
) -> Result<JoinHandle<()>, AcpError> {
    let handle = thread::Builder::new()
        .name("acp-stderr-reader".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if !trimmed.is_empty()
                            && let Some(handler) = &on_event
                        {
                            handler(AcpEvent::ProtocolError {
                                message: format!("acp stderr: {trimmed}"),
                            });
                        }
                    }
                }
            }
        })?;
    Ok(handle)
}

fn take_latency_ms(pending_started: &PendingStartedMap, id: &RequestId) -> Option<u64> {
    let RequestId::Number(num_id) = id else {
        return None;
    };
    let started = pending_started.lock().ok()?.remove(num_id)?;
    Some(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
}

fn dispatch_response(pending: &PendingMap, resp: JsonRpcResponse) {
    let RequestId::Number(id) = resp.id else {
        return;
    };
    let sender = match pending.lock() {
        Ok(mut map) => map.remove(&id),
        Err(_) => None,
    };
    let Some(tx) = sender else {
        return;
    };
    let outcome = match resp.error {
        Some(err) => Err(AcpError::Rpc(err)),
        None => Ok(resp.result.unwrap_or(Value::Null)),
    };
    drop(tx.send(outcome));
}

fn handle_server_request(req: JsonRpcRequest, ctx: &ReaderContext) {
    let on_event = ctx.on_event.as_ref();
    if req.method == METHOD_URL_ELICITATION {
        match map_url_elicitation(Some(req.id.clone()), req.params.as_ref()) {
            Ok(params) => {
                if let Some(handler) = on_event {
                    handler(AcpEvent::UrlElicitationRequested {
                        request_id: Some(req.id.clone()),
                        params,
                    });
                }
                let resp = JsonRpcResponse::ok(req.id, Value::Null);
                send_best_effort(&ctx.writer, Some(METHOD_URL_ELICITATION), &resp, on_event);
            }
            Err(msg) => {
                let resp = JsonRpcResponse::err(
                    req.id,
                    JsonRpcError {
                        code: JSONRPC_INVALID_PARAMS,
                        message: msg,
                        data: None,
                    },
                );
                send_best_effort(&ctx.writer, Some(METHOD_URL_ELICITATION), &resp, on_event);
            }
        }
        return;
    }

    if req.method != METHOD_SESSION_REQUEST_PERMISSION {
        let method = req.method.clone();
        let resp = JsonRpcResponse::err(
            req.id,
            JsonRpcError {
                code: JSONRPC_METHOD_NOT_FOUND,
                message: format!("unsupported client method: {method}"),
                data: None,
            },
        );
        send_best_effort(&ctx.writer, Some(&method), &resp, on_event);
        return;
    }

    let params = match map_permission_request(req.id.clone(), req.params.as_ref()) {
        Ok(p) => p,
        Err(msg) => {
            let resp = JsonRpcResponse::err(
                req.id,
                JsonRpcError {
                    code: JSONRPC_INVALID_PARAMS,
                    message: msg,
                    data: None,
                },
            );
            send_best_effort(
                &ctx.writer,
                Some(METHOD_SESSION_REQUEST_PERMISSION),
                &resp,
                on_event,
            );
            return;
        }
    };

    if let Some(handler) = on_event {
        handler(AcpEvent::PermissionRequested {
            request_id: req.id.clone(),
            params: params.clone(),
        });
    }

    // Without an explicit UI permission handler, always cancel instead of auto-approving.
    let Some(handler) = ctx.on_permission.clone() else {
        send_permission_outcome(&ctx.writer, req.id, PermissionOutcome::Cancelled, on_event);
        return;
    };

    let req_id = req.id;
    if let Ok(mut pending_perms) = ctx.pending_permissions.lock() {
        pending_perms.insert(req_id.clone());
    }
    let writer = Arc::clone(&ctx.writer);
    let alive = Arc::clone(&ctx.alive);
    let pending_permissions = Arc::clone(&ctx.pending_permissions);
    let on_event_owned = ctx.on_event.clone();
    let fallback_id = req_id.clone();

    let spawned = thread::Builder::new()
        .name("acp-perm-wait".to_owned())
        .spawn(move || {
            let outcome = handler(req_id.clone(), params);
            let should_reply = alive.load(Ordering::Acquire)
                && pending_permissions
                    .lock()
                    .is_ok_and(|mut set| set.remove(&req_id));
            if should_reply {
                send_permission_outcome(&writer, req_id, outcome, on_event_owned.as_ref());
            }
        });

    if let Err(err) = spawned {
        if let Ok(mut set) = ctx.pending_permissions.lock() {
            set.remove(&fallback_id);
        }
        if let Some(event_handler) = on_event {
            event_handler(AcpEvent::ProtocolError {
                message: format!("failed to spawn permission waiter thread: {err}"),
            });
        }
        send_permission_outcome(
            &ctx.writer,
            fallback_id,
            PermissionOutcome::Cancelled,
            on_event,
        );
    }
}

fn send_permission_outcome(
    writer: &SharedWriter,
    id: RequestId,
    outcome: PermissionOutcome,
    on_event: Option<&EventHandler>,
) {
    let result_value = match serde_json::to_value(PermissionResponseResult { outcome }) {
        Ok(val) => val,
        Err(err) => {
            if let Some(handler) = on_event {
                handler(AcpEvent::ProtocolError {
                    message: format!("failed to serialize permission outcome: {err}"),
                });
            }
            return;
        }
    };
    let resp = JsonRpcResponse::ok(id, result_value);
    send_best_effort(
        writer,
        Some(METHOD_SESSION_REQUEST_PERMISSION),
        &resp,
        on_event,
    );
}

fn send_best_effort<T: Serialize>(
    writer: &SharedWriter,
    method: Option<&str>,
    msg: &T,
    on_event: Option<&EventHandler>,
) {
    let deadline = Instant::now() + DEFAULT_BEST_EFFORT_WRITE_TIMEOUT;
    if let Err(err) = write_json_message_with_deadline(writer, method, msg, deadline)
        && let Some(handler) = on_event
    {
        handler(AcpEvent::ProtocolError {
            message: format!("failed to send JSON-RPC response: {err}"),
        });
    }
}
