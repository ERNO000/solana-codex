use anyhow::{bail, Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type WsStream = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
type WsWrite = SplitSink<WsStream, Message>;
type WaiterResult = std::result::Result<(), String>;

const HUB_CMD_CHANNEL_CAPACITY: usize = 512;

#[derive(Debug, Clone)]
pub struct AccountBalanceUpdate {
    pub account: String,
    pub lamports: u64,
    pub slot: u64,
}

#[derive(Debug)]
enum HubCommand {
    WatchSignature {
        signature: String,
        timeout_ms: u64,
        response_tx: oneshot::Sender<WaiterResult>,
    },
    AddAccountListener {
        account: String,
        updates_tx: mpsc::Sender<AccountBalanceUpdate>,
        response_tx: oneshot::Sender<std::result::Result<u64, String>>,
    },
    RemoveAccountListener {
        account: String,
        listener_id: u64,
    },
}

#[derive(Debug)]
struct SignatureWatchState {
    waiters: Vec<oneshot::Sender<WaiterResult>>,
    sub_id: Option<u64>,
    pending_sub_req_id: Option<u64>,
    expires_at: Instant,
}

#[derive(Debug, Default)]
struct AccountWatchState {
    listeners: HashMap<u64, mpsc::Sender<AccountBalanceUpdate>>,
    sub_id: Option<u64>,
    pending_sub_req_id: Option<u64>,
}

#[derive(Debug, Default)]
struct HubState {
    signature_watches: HashMap<String, SignatureWatchState>,
    signature_sub_id_to_key: HashMap<u64, String>,

    account_watches: HashMap<String, AccountWatchState>,
    account_sub_id_to_key: HashMap<u64, String>,

    pending_unsub_req_to_sub_id: HashMap<u64, u64>,
    next_request_id: u64,
    next_account_listener_id: u64,
}

#[derive(Debug)]
struct SignatureWsHub {
    ws_url: String,
    command_tx: mpsc::Sender<HubCommand>,
}

#[derive(Debug)]
struct AccountListenerGuard {
    account: String,
    listener_id: u64,
    command_tx: mpsc::Sender<HubCommand>,
}

impl Drop for AccountListenerGuard {
    fn drop(&mut self) {
        let command = HubCommand::RemoveAccountListener {
            account: self.account.clone(),
            listener_id: self.listener_id,
        };
        let tx = self.command_tx.clone();

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = tx.send(command).await;
            });
        } else {
            let _ = tx.try_send(command);
        }
    }
}

static HUB: OnceLock<Arc<SignatureWsHub>> = OnceLock::new();

pub async fn wait_for_signature(ws_url: &str, signature: &str, timeout_ms: u64) -> Result<()> {
    let ws_url = ws_url.trim();
    if ws_url.is_empty() {
        bail!("Helius WSS URL is empty");
    }

    let hub = HUB
        .get_or_init(|| Arc::new(SignatureWsHub::spawn(ws_url.to_string())))
        .clone();

    if hub.ws_url != ws_url {
        tracing::warn!(
            "Signature WS hub already initialized with different URL (using existing connection)"
        );
    }

    let (response_tx, response_rx) = oneshot::channel();
    hub.command_tx
        .send(HubCommand::WatchSignature {
            signature: signature.to_string(),
            timeout_ms,
            response_tx,
        })
        .await
        .context("signature ws hub command send failed")?;

    let wait_timeout = Duration::from_millis(timeout_ms.max(250));
    match tokio::time::timeout(wait_timeout, response_rx).await {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(error))) => bail!("{error}"),
        Ok(Err(_)) => bail!("signature ws watch dropped"),
        Err(_) => bail!("signature ws timeout after {}ms", wait_timeout.as_millis()),
    }
}

pub async fn start_account_stream(
    ws_url: &str,
    account: &str,
    updates_tx: mpsc::Sender<AccountBalanceUpdate>,
) -> Result<()> {
    let _guard = add_account_listener(ws_url, account, updates_tx).await?;
    std::future::pending::<()>().await;
    #[allow(unreachable_code)]
    Ok(())
}

pub async fn start_account_stream_multi(
    ws_url: &str,
    accounts: Vec<String>,
    updates_tx: mpsc::Sender<AccountBalanceUpdate>,
) -> Result<()> {
    if accounts.is_empty() {
        bail!("account stream multi: empty accounts");
    }

    let mut unique_accounts = HashSet::new();
    let mut guards = Vec::new();
    for account in accounts {
        if !unique_accounts.insert(account.clone()) {
            continue;
        }
        let guard = add_account_listener(ws_url, &account, updates_tx.clone()).await?;
        guards.push(guard);
    }

    std::future::pending::<()>().await;
    #[allow(unreachable_code)]
    Ok(())
}

async fn add_account_listener(
    ws_url: &str,
    account: &str,
    updates_tx: mpsc::Sender<AccountBalanceUpdate>,
) -> Result<AccountListenerGuard> {
    let ws_url = ws_url.trim();
    if ws_url.is_empty() {
        bail!("Helius WSS URL is empty");
    }
    if account.trim().is_empty() {
        bail!("account stream: empty account");
    }

    let hub = HUB
        .get_or_init(|| Arc::new(SignatureWsHub::spawn(ws_url.to_string())))
        .clone();

    if hub.ws_url != ws_url {
        tracing::warn!(
            "Signature WS hub already initialized with different URL (using existing connection)"
        );
    }

    let (response_tx, response_rx) = oneshot::channel();
    hub.command_tx
        .send(HubCommand::AddAccountListener {
            account: account.to_string(),
            updates_tx,
            response_tx,
        })
        .await
        .context("account ws hub command send failed")?;

    let listener_id = match tokio::time::timeout(Duration::from_secs(2), response_rx).await {
        Ok(Ok(Ok(id))) => id,
        Ok(Ok(Err(error))) => bail!("{error}"),
        Ok(Err(_)) => bail!("account ws subscribe dropped"),
        Err(_) => bail!("account ws subscribe timeout"),
    };

    Ok(AccountListenerGuard {
        account: account.to_string(),
        listener_id,
        command_tx: hub.command_tx.clone(),
    })
}

impl SignatureWsHub {
    fn spawn(ws_url: String) -> Self {
        let (command_tx, command_rx) = mpsc::channel(HUB_CMD_CHANNEL_CAPACITY);
        let run_url = ws_url.clone();
        tokio::spawn(async move {
            run_hub(run_url, command_rx).await;
        });
        Self { ws_url, command_tx }
    }
}

async fn run_hub(ws_url: String, mut command_rx: mpsc::Receiver<HubCommand>) {
    let mut state = HubState::default();
    let mut reconnect_delay_ms = 300u64;

    loop {
        prune_expired_signature_watches_without_socket(&mut state);
        prune_closed_account_watchers_without_socket(&mut state);

        let connected = connect_async(&ws_url).await;
        let (ws_stream, _) = match connected {
            Ok(pair) => pair,
            Err(error) => {
                tracing::debug!("WS hub connect failed: {error:#}");
                if !wait_for_reconnect_with_command_intake(
                    &mut state,
                    &mut command_rx,
                    reconnect_delay_ms,
                )
                .await
                {
                    return;
                }
                reconnect_delay_ms = (reconnect_delay_ms.saturating_mul(2)).min(3_000);
                continue;
            }
        };

        reconnect_delay_ms = 300;
        tracing::debug!("✅ WS hub connected");

        if let Err(error) = run_connected(ws_stream, &mut state, &mut command_rx).await {
            tracing::debug!("WS hub disconnected: {error:#}");
        }

        if !wait_for_reconnect_with_command_intake(&mut state, &mut command_rx, reconnect_delay_ms)
            .await
        {
            return;
        }
        reconnect_delay_ms = (reconnect_delay_ms.saturating_mul(2)).min(3_000);
    }
}

async fn run_connected(
    ws_stream: WsStream,
    state: &mut HubState,
    command_rx: &mut mpsc::Receiver<HubCommand>,
) -> Result<()> {
    let (mut ws_write, mut ws_read) = ws_stream.split();

    // After reconnect websocket subscription IDs are invalid; reset and restore.
    state.signature_sub_id_to_key.clear();
    state.account_sub_id_to_key.clear();
    state.pending_unsub_req_to_sub_id.clear();

    for watch in state.signature_watches.values_mut() {
        watch.sub_id = None;
        watch.pending_sub_req_id = None;
    }
    for watch in state.account_watches.values_mut() {
        watch.sub_id = None;
        watch.pending_sub_req_id = None;
    }

    let signatures_to_subscribe: Vec<String> = state.signature_watches.keys().cloned().collect();
    for signature in signatures_to_subscribe {
        send_signature_subscribe(&mut ws_write, state, &signature).await?;
    }
    let accounts_to_subscribe: Vec<String> = state.account_watches.keys().cloned().collect();
    for account in accounts_to_subscribe {
        send_account_subscribe(&mut ws_write, state, &account).await?;
    }

    let mut housekeeping = tokio::time::interval(Duration::from_millis(250));
    housekeeping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    housekeeping.tick().await;

    loop {
        tokio::select! {
            Some(command) = command_rx.recv() => {
                handle_command(command, &mut ws_write, state).await?;
            }
            ws_msg = ws_read.next() => {
                match ws_msg {
                    Some(Ok(Message::Text(text))) => {
                        handle_ws_text(&text, &mut ws_write, state).await?;
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        ws_write
                            .send(Message::Pong(payload))
                            .await
                            .context("ws hub pong send failed")?;
                    }
                    Some(Ok(Message::Close(_))) => bail!("ws hub closed"),
                    Some(Ok(_)) => {}
                    Some(Err(error)) => return Err(error.into()),
                    None => bail!("ws hub stream ended"),
                }
            }
            _ = housekeeping.tick() => {
                cleanup_expired_signature_watches(&mut ws_write, state).await?;
                cleanup_closed_account_watchers(&mut ws_write, state).await?;
            }
            else => return Ok(()),
        }
    }
}

async fn handle_command(
    command: HubCommand,
    ws_write: &mut WsWrite,
    state: &mut HubState,
) -> Result<()> {
    match command {
        HubCommand::WatchSignature {
            signature,
            timeout_ms,
            response_tx,
        } => {
            let should_subscribe =
                enqueue_signature_watch(state, &signature, timeout_ms, response_tx);
            if should_subscribe {
                send_signature_subscribe(ws_write, state, &signature).await?;
            }
        }
        HubCommand::AddAccountListener {
            account,
            updates_tx,
            response_tx,
        } => {
            let listener_id = next_account_listener_id(state);
            let should_subscribe = {
                let watch = state.account_watches.entry(account.clone()).or_default();
                let should = watch.sub_id.is_none() && watch.pending_sub_req_id.is_none();
                watch.listeners.insert(listener_id, updates_tx);
                should
            };

            let _ = response_tx.send(Ok(listener_id));

            if should_subscribe {
                send_account_subscribe(ws_write, state, &account).await?;
            }
        }
        HubCommand::RemoveAccountListener {
            account,
            listener_id,
        } => {
            let mut empty = false;
            if let Some(watch) = state.account_watches.get_mut(&account) {
                watch.listeners.remove(&listener_id);
                empty = watch.listeners.is_empty();
            }
            if empty {
                deactivate_account_watch(ws_write, state, &account).await?;
            }
        }
    }
    Ok(())
}

fn enqueue_signature_watch(
    state: &mut HubState,
    signature: &str,
    timeout_ms: u64,
    response_tx: oneshot::Sender<WaiterResult>,
) -> bool {
    let now = Instant::now();
    let ttl_ms = timeout_ms.max(700).saturating_mul(4).max(4_000).min(20_000);
    let new_expiry = now + Duration::from_millis(ttl_ms);

    let watch = state
        .signature_watches
        .entry(signature.to_string())
        .or_insert_with(|| SignatureWatchState {
            waiters: Vec::new(),
            sub_id: None,
            pending_sub_req_id: None,
            expires_at: new_expiry,
        });

    if new_expiry > watch.expires_at {
        watch.expires_at = new_expiry;
    }
    watch.waiters.push(response_tx);

    watch.sub_id.is_none() && watch.pending_sub_req_id.is_none()
}

async fn send_signature_subscribe(
    ws_write: &mut WsWrite,
    state: &mut HubState,
    signature: &str,
) -> Result<()> {
    let should_subscribe = state
        .signature_watches
        .get(signature)
        .map(|watch| watch.sub_id.is_none() && watch.pending_sub_req_id.is_none())
        .unwrap_or(false);
    if !should_subscribe {
        return Ok(());
    }

    let request_id = next_request_id(state);
    if let Some(watch) = state.signature_watches.get_mut(signature) {
        watch.pending_sub_req_id = Some(request_id);
    } else {
        return Ok(());
    }

    let payload = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "signatureSubscribe",
        "params": [
            signature,
            {
                "commitment": "processed"
            }
        ]
    });

    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .context("signatureSubscribe send failed")?;
    Ok(())
}

async fn send_account_subscribe(
    ws_write: &mut WsWrite,
    state: &mut HubState,
    account: &str,
) -> Result<()> {
    let should_subscribe = state
        .account_watches
        .get(account)
        .map(|watch| {
            watch.sub_id.is_none()
                && watch.pending_sub_req_id.is_none()
                && !watch.listeners.is_empty()
        })
        .unwrap_or(false);
    if !should_subscribe {
        return Ok(());
    }

    let request_id = next_request_id(state);
    if let Some(watch) = state.account_watches.get_mut(account) {
        watch.pending_sub_req_id = Some(request_id);
    } else {
        return Ok(());
    }

    let payload = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "accountSubscribe",
        "params": [
            account,
            {
                "encoding": "base64",
                "commitment": "processed"
            }
        ]
    });

    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .context("accountSubscribe send failed")?;
    Ok(())
}

async fn send_signature_unsubscribe(
    ws_write: &mut WsWrite,
    state: &mut HubState,
    sub_id: u64,
) -> Result<()> {
    let request_id = next_request_id(state);
    state.pending_unsub_req_to_sub_id.insert(request_id, sub_id);

    let payload = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "signatureUnsubscribe",
        "params": [sub_id]
    });

    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .context("signatureUnsubscribe send failed")?;
    Ok(())
}

async fn send_account_unsubscribe(
    ws_write: &mut WsWrite,
    state: &mut HubState,
    sub_id: u64,
) -> Result<()> {
    let request_id = next_request_id(state);
    state.pending_unsub_req_to_sub_id.insert(request_id, sub_id);

    let payload = json!({
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "accountUnsubscribe",
        "params": [sub_id]
    });

    ws_write
        .send(Message::Text(payload.to_string().into()))
        .await
        .context("accountUnsubscribe send failed")?;
    Ok(())
}

async fn handle_ws_text(text: &str, ws_write: &mut WsWrite, state: &mut HubState) -> Result<()> {
    let parsed: serde_json::Value = match serde_json::from_str(text) {
        Ok(value) => value,
        Err(_) => return Ok(()),
    };

    if let Some(id) = parsed.get("id").and_then(|v| v.as_u64()) {
        if state.pending_unsub_req_to_sub_id.remove(&id).is_some() {
            return Ok(());
        }

        if let Some(signature) = find_signature_pending_subscribe_by_request_id(state, id) {
            if let Some(sub_id) = parsed.get("result").and_then(|v| v.as_u64()) {
                if let Some(watch) = state.signature_watches.get_mut(&signature) {
                    watch.pending_sub_req_id = None;
                    watch.sub_id = Some(sub_id);
                }
                state.signature_sub_id_to_key.insert(sub_id, signature);
            } else {
                let reason = parsed
                    .get("error")
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "signatureSubscribe rejected".to_string());
                finish_signature_watch(state, &signature, Err(reason));
            }
            return Ok(());
        }

        if let Some(account) = find_account_pending_subscribe_by_request_id(state, id) {
            if let Some(sub_id) = parsed.get("result").and_then(|v| v.as_u64()) {
                if let Some(watch) = state.account_watches.get_mut(&account) {
                    watch.pending_sub_req_id = None;
                    watch.sub_id = Some(sub_id);
                }
                state.account_sub_id_to_key.insert(sub_id, account);
            } else {
                let reason = parsed
                    .get("error")
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "accountSubscribe rejected".to_string());
                tracing::warn!("WS account subscribe failed: {reason}");
                clear_account_watch(state, &account);
            }
            return Ok(());
        }

        return Ok(());
    }

    let method = parsed.get("method").and_then(|v| v.as_str()).unwrap_or("");
    if method == "signatureNotification" {
        handle_signature_notification(&parsed, ws_write, state).await?;
    } else if method == "accountNotification" {
        handle_account_notification(&parsed, ws_write, state).await?;
    }

    Ok(())
}

async fn handle_signature_notification(
    parsed: &serde_json::Value,
    ws_write: &mut WsWrite,
    state: &mut HubState,
) -> Result<()> {
    let Some(sub_id) = parsed["params"]["subscription"].as_u64() else {
        return Ok(());
    };
    let Some(signature) = state.signature_sub_id_to_key.remove(&sub_id) else {
        return Ok(());
    };

    let err_value = &parsed["params"]["result"]["value"]["err"];
    if err_value.is_null() {
        finish_signature_watch(state, &signature, Ok(()));
    } else {
        finish_signature_watch(
            state,
            &signature,
            Err(format!("Transaction failed on-chain: {err_value}")),
        );
    }

    // Keep remote state clean even though signature notifications are one-shot.
    if let Err(error) = send_signature_unsubscribe(ws_write, state, sub_id).await {
        tracing::trace!("signatureUnsubscribe failed for {sub_id}: {error:#}");
    }

    Ok(())
}

async fn handle_account_notification(
    parsed: &serde_json::Value,
    ws_write: &mut WsWrite,
    state: &mut HubState,
) -> Result<()> {
    let Some(sub_id) = parsed["params"]["subscription"].as_u64() else {
        return Ok(());
    };
    let Some(account_key) = state.account_sub_id_to_key.get(&sub_id).cloned() else {
        return Ok(());
    };

    let slot = parsed["params"]["result"]["context"]["slot"]
        .as_u64()
        .unwrap_or(0);

    let data_b64 = parsed["params"]["result"]["value"]["data"][0]
        .as_str()
        .unwrap_or("");
    if data_b64.is_empty() {
        return Ok(());
    }

    let raw = match BASE64_STANDARD.decode(data_b64.as_bytes()) {
        Ok(bytes) => bytes,
        Err(_) => return Ok(()),
    };
    let Some(lamports) = parse_token_account_lamports(&raw) else {
        return Ok(());
    };

    let update = AccountBalanceUpdate {
        account: account_key.clone(),
        lamports,
        slot,
    };

    let mut empty_watch = false;
    if let Some(watch) = state.account_watches.get_mut(&account_key) {
        let mut stale_ids = Vec::new();
        for (listener_id, tx) in &watch.listeners {
            match tx.try_send(update.clone()) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    // Drop stale update to avoid blocking low-latency path.
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    stale_ids.push(*listener_id);
                }
            }
        }
        for id in stale_ids {
            watch.listeners.remove(&id);
        }
        empty_watch = watch.listeners.is_empty();
    }

    if empty_watch {
        deactivate_account_watch(ws_write, state, &account_key).await?;
    }

    Ok(())
}

fn find_signature_pending_subscribe_by_request_id(
    state: &HubState,
    request_id: u64,
) -> Option<String> {
    for (signature, watch) in &state.signature_watches {
        if watch.pending_sub_req_id == Some(request_id) {
            return Some(signature.clone());
        }
    }
    None
}

fn find_account_pending_subscribe_by_request_id(
    state: &HubState,
    request_id: u64,
) -> Option<String> {
    for (account, watch) in &state.account_watches {
        if watch.pending_sub_req_id == Some(request_id) {
            return Some(account.clone());
        }
    }
    None
}

fn finish_signature_watch(state: &mut HubState, signature: &str, result: WaiterResult) {
    let Some(mut watch) = state.signature_watches.remove(signature) else {
        return;
    };

    if let Some(sub_id) = watch.sub_id.take() {
        state.signature_sub_id_to_key.remove(&sub_id);
    }

    for waiter in watch.waiters.drain(..) {
        let _ = waiter.send(result.clone());
    }
}

async fn cleanup_expired_signature_watches(
    ws_write: &mut WsWrite,
    state: &mut HubState,
) -> Result<()> {
    let now = Instant::now();
    let mut expired: Vec<(String, Option<u64>)> = Vec::new();

    for (signature, watch) in &state.signature_watches {
        if watch.expires_at <= now {
            expired.push((signature.clone(), watch.sub_id));
        }
    }

    for (signature, maybe_sub_id) in expired {
        finish_signature_watch(
            state,
            &signature,
            Err("signature ws watch expired before notification".to_string()),
        );
        if let Some(sub_id) = maybe_sub_id {
            send_signature_unsubscribe(ws_write, state, sub_id).await?;
        }
    }

    Ok(())
}

fn prune_expired_signature_watches_without_socket(state: &mut HubState) {
    let now = Instant::now();
    let expired: Vec<String> = state
        .signature_watches
        .iter()
        .filter_map(|(signature, watch)| {
            if watch.expires_at <= now {
                Some(signature.clone())
            } else {
                None
            }
        })
        .collect();

    for signature in expired {
        finish_signature_watch(
            state,
            &signature,
            Err("signature ws watch expired before websocket reconnect".to_string()),
        );
    }
}

async fn deactivate_account_watch(
    ws_write: &mut WsWrite,
    state: &mut HubState,
    account: &str,
) -> Result<()> {
    let sub_id = state.account_watches.get(account).and_then(|w| w.sub_id);
    clear_account_watch(state, account);
    if let Some(id) = sub_id {
        send_account_unsubscribe(ws_write, state, id).await?;
    }
    Ok(())
}

fn clear_account_watch(state: &mut HubState, account: &str) {
    if let Some(mut watch) = state.account_watches.remove(account) {
        if let Some(sub_id) = watch.sub_id.take() {
            state.account_sub_id_to_key.remove(&sub_id);
        }
    }
}

async fn cleanup_closed_account_watchers(
    ws_write: &mut WsWrite,
    state: &mut HubState,
) -> Result<()> {
    let mut empty_accounts = Vec::new();

    for (account, watch) in &mut state.account_watches {
        watch.listeners.retain(|_, tx| !tx.is_closed());
        if watch.listeners.is_empty() {
            empty_accounts.push(account.clone());
        }
    }

    for account in empty_accounts {
        deactivate_account_watch(ws_write, state, &account).await?;
    }

    Ok(())
}

fn prune_closed_account_watchers_without_socket(state: &mut HubState) {
    let mut empty_accounts = Vec::new();
    for (account, watch) in &mut state.account_watches {
        watch.listeners.retain(|_, tx| !tx.is_closed());
        if watch.listeners.is_empty() {
            empty_accounts.push(account.clone());
        }
    }
    for account in empty_accounts {
        clear_account_watch(state, &account);
    }
}

async fn wait_for_reconnect_with_command_intake(
    state: &mut HubState,
    command_rx: &mut mpsc::Receiver<HubCommand>,
    base_delay_ms: u64,
) -> bool {
    let jitter_ms = (std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0))
        % 90;
    let delay = Duration::from_millis(base_delay_ms.saturating_add(jitter_ms));
    let deadline = Instant::now() + delay;

    loop {
        prune_expired_signature_watches_without_socket(state);
        prune_closed_account_watchers_without_socket(state);

        let now = Instant::now();
        if now >= deadline {
            return true;
        }

        let wait = deadline - now;
        match tokio::time::timeout(wait, command_rx.recv()).await {
            Ok(Some(command)) => match command {
                HubCommand::WatchSignature {
                    signature,
                    timeout_ms,
                    response_tx,
                } => {
                    let _ = enqueue_signature_watch(state, &signature, timeout_ms, response_tx);
                }
                HubCommand::AddAccountListener {
                    account,
                    updates_tx,
                    response_tx,
                } => {
                    let listener_id = next_account_listener_id(state);
                    let watch = state.account_watches.entry(account).or_default();
                    watch.listeners.insert(listener_id, updates_tx);
                    let _ = response_tx.send(Ok(listener_id));
                }
                HubCommand::RemoveAccountListener {
                    account,
                    listener_id,
                } => {
                    if let Some(watch) = state.account_watches.get_mut(&account) {
                        watch.listeners.remove(&listener_id);
                        if watch.listeners.is_empty() {
                            clear_account_watch(state, &account);
                        }
                    }
                }
            },
            Ok(None) => return false,
            Err(_) => return true,
        }
    }
}

fn parse_token_account_lamports(data: &[u8]) -> Option<u64> {
    // SPL Token account layout: [mint:32][owner:32][amount:8][...]
    if data.len() < 72 {
        return None;
    }
    let amount_bytes: [u8; 8] = data[64..72].try_into().ok()?;
    Some(u64::from_le_bytes(amount_bytes))
}

fn next_request_id(state: &mut HubState) -> u64 {
    state.next_request_id = state.next_request_id.wrapping_add(1);
    if state.next_request_id == 0 {
        state.next_request_id = 1;
    }
    state.next_request_id
}

fn next_account_listener_id(state: &mut HubState) -> u64 {
    state.next_account_listener_id = state.next_account_listener_id.wrapping_add(1);
    if state.next_account_listener_id == 0 {
        state.next_account_listener_id = 1;
    }
    state.next_account_listener_id
}
