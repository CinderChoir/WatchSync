//! WebSocket connection handling: the per-connection receive loop, intent
//! dispatch, background heartbeat, and the disconnect/grace/reap lifecycle.
//!
//! Each connection gets its own outbound mpsc channel (a dedicated task drains
//! it to the socket). On join, a clone of that sender is registered in the
//! room's `connections` map so any handler can broadcast by iterating senders.
//! The originating connection id rides along in `caused_by` so a client can
//! ignore the echo of its own action.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot};

/// Outbound queue depth per connection. Bounded on purpose — see `connection`.
const OUT_QUEUE_DEPTH: usize = 256;
/// A socket that sends nothing for this long is dead. Any browser answers our
/// 20s WebSocket ping by itself, so this is three missed answers. Without it, a
/// client that vanished without closing (network lost, laptop asleep) stayed
/// "online" until TCP gave up, and could hold the room paused meanwhile.
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a room nobody has joined yet is kept. Far longer than an emptied
/// one: its creator may send the link around first and join later.
const UNUSED_ROOM_TTL: Duration = Duration::from_secs(60 * 60);
use tokio::time::{interval, sleep, timeout};

use crate::config::{Config, CorsOrigin};
use crate::db::{self, AuthedUser};
use crate::media::detect_media;
use crate::protocol::{AccountView, ClientMsg, Media, ServerMsg};
use crate::rate_limit::TokenBucket;
use crate::sanitize::{
    sanitize_chat, sanitize_client_id, sanitize_nickname, sanitize_reaction, sanitize_text,
    sanitize_url,
};
use crate::state::{now_ms, AppState, BufferOutcome, ChatEntry, ConnHandle};

pub type SharedState = Arc<AppState>;

/// Axum handler for `GET /ws` — upgrades to a WebSocket connection.
///
/// Browsers do not apply CORS to WebSockets, so when an explicit origin
/// allow-list is configured (CORS_ORIGIN=https://…) enforce it on the upgrade
/// too — otherwise any third-party page could open the socket. Requests with
/// no Origin header (non-browser clients, same-machine tools) pass through.
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<SharedState>,
    headers: HeaderMap,
) -> Response {
    if let CorsOrigin::List(allowed) = &state.config.cors_origin {
        if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
            let origin = origin.trim().trim_end_matches('/').to_ascii_lowercase();
            let ok = allowed
                .iter()
                .any(|a| a.trim().trim_end_matches('/').to_ascii_lowercase() == origin);
            if !ok {
                return (StatusCode::FORBIDDEN, "origin not allowed").into_response();
            }
        }
    }
    // Same-origin cookies ride the upgrade request, so the session (if any) is
    // resolved once here and pinned to the connection. Guests get `None`.
    let user = crate::auth::authed_user(&state, &headers).await;
    // Cap frames well below axum's defaults (64 MiB message / 16 MiB frame).
    // Nothing this protocol carries is large: the biggest legitimate client
    // frame is a chat message or a URL, both already capped in the low
    // kilobytes by `sanitize`. Accepting 64 MiB let one socket force ~200 MB of
    // transient allocation per frame, in a loop, before any length check ran.
    ws.max_message_size(64 * 1024)
        .max_frame_size(64 * 1024)
        .on_upgrade(move |socket| connection(socket, state, user))
}

/// Per-connection mutable state + behaviour.
struct Conn {
    state: SharedState,
    conn_id: String,
    out: mpsc::Sender<Message>,
    /// Taken and handed to the room on join, so a host kick/ban can force-close
    /// this connection. `None` once handed over (or if never joined).
    kill_tx: Option<oneshot::Sender<()>>,
    room_id: Option<String>,
    client_id: Option<String>,
    /// The signed-in account behind this socket, resolved from the session
    /// cookie at upgrade time. `None` for guests. Grants owner-host in
    /// registered rooms and defaults the nickname.
    user: Option<AuthedUser>,
    chat_bucket: TokenBucket,
    reaction_bucket: TokenBucket,
    global_bucket: TokenBucket,
    heavy_bucket: TokenBucket,
}

impl Conn {
    fn new(
        state: SharedState,
        out: mpsc::Sender<Message>,
        kill_tx: oneshot::Sender<()>,
        user: Option<AuthedUser>,
    ) -> Self {
        let cfg = &state.config;
        Conn {
            conn_id: uuid::Uuid::new_v4().to_string(),
            out,
            kill_tx: Some(kill_tx),
            room_id: None,
            client_id: None,
            user,
            chat_bucket: TokenBucket::new(cfg.chat_bucket.capacity, cfg.chat_bucket.refill_per_sec),
            reaction_bucket: TokenBucket::new(
                cfg.reaction_bucket.capacity,
                cfg.reaction_bucket.refill_per_sec,
            ),
            global_bucket: TokenBucket::new(
                cfg.global_bucket.capacity,
                cfg.global_bucket.refill_per_sec,
            ),
            heavy_bucket: TokenBucket::new(cfg.heavy_bucket.capacity, cfg.heavy_bucket.refill_per_sec),
            state,
        }
    }

    fn cfg(&self) -> &Config {
        &self.state.config
    }

    fn send(&self, msg: ServerMsg) {
        let _ = self.out.try_send(Message::Text(msg.to_json()));
    }

    /// Flood guard charged once for every inbound intent (see `handle`).
    fn allow(&mut self) -> bool {
        self.global_bucket.take(1.0)
    }

    /// Guard for expensive intents (change/skip/play video, queue_add, join):
    /// each spawns ffmpeg, calls the resolver or queries the database, so they
    /// get a tighter, separate bucket.
    fn allow_heavy(&mut self) -> bool {
        self.heavy_bucket.take(1.0)
    }
}

async fn connection(socket: WebSocket, state: SharedState, user: Option<AuthedUser>) {
    let (mut sink, mut stream) = socket.split();
    // Bounded. An unbounded queue meant a client that opened the socket and
    // then stopped reading accumulated frames in server memory without limit —
    // heartbeats alone are one frame every HEARTBEAT_MS, plus a full room
    // snapshot on every event. The depth is generous enough that a healthy
    // client never reaches it, and a client that does is not draining at all.
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(OUT_QUEUE_DEPTH);

    // Dedicated outbound pump: everything this connection sends goes through here.
    let mut send_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            if sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    // WebSocket-level keepalive. The browser auto-replies with a Pong, so this
    // keeps the connection from being idle-reaped by intermediaries (reverse
    // proxies, load balancers) even when a room has no media and thus no
    // heartbeat traffic.
    let keepalive_tx = out_tx.clone();
    let keepalive = tokio::spawn(async move {
        let mut tick = interval(Duration::from_secs(20));
        tick.tick().await; // consume the immediate first tick
        loop {
            tick.tick().await;
            // A full queue means the client is not draining; the pump notices
            // via the socket. Only a closed channel ends this task.
            if let Err(mpsc::error::TrySendError::Closed(_)) =
                keepalive_tx.try_send(Message::Ping(Vec::new()))
            {
                break;
            }
        }
    });

    // Force-close channel: a host kick/ban fires `kill_tx` (handed to the room on
    // join) and this connection's read loop stops.
    let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
    let mut conn = Conn::new(state.clone(), out_tx.clone(), kill_tx, user);

    // Hand the client its connection id up front.
    conn.send(ServerMsg::Welcome {
        conn_id: conn.conn_id.clone(),
    });

    loop {
        tokio::select! {
            incoming = timeout(READ_IDLE_TIMEOUT, stream.next()) => {
                // Timed out, closed, or failed: either way this socket is done.
                let Ok(Some(Ok(msg))) = incoming else { break };
                match msg {
                    Message::Text(text) => {
                        if let Ok(parsed) = serde_json::from_str::<ClientMsg>(&text) {
                            conn.handle(parsed).await;
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            // Kicked/banned by the host: tell the client to close, then stop
            // reading. The Kicked frame was already queued by the moderator.
            _ = &mut kill_rx => {
                let _ = conn.out.try_send(Message::Close(None));
                break;
            }
        }
    }

    conn.cleanup().await;
    keepalive.abort();
    // Drop every outbound sender so the pump drains its queue (any pending
    // Kicked/Close frames) and then exits on its own; bound the wait so a stuck
    // client socket can't hold the task open.
    drop(conn);
    drop(out_tx);
    let _ = keepalive.await;
    // `timeout` only stops WAITING for the task -- it does not stop the task.
    // Any sender clone still held elsewhere (a ConnHandle left in a room) kept
    // out_rx.recv() alive, so the pump and its socket leaked for the process
    // lifetime. Bound the drain, then abort for real.
    if timeout(Duration::from_secs(2), &mut send_task).await.is_err() {
        send_task.abort();
    }
}

impl Conn {
    async fn handle(&mut self, msg: ClientMsg) {
        // One flood guard in front of every intent, so no handler can forget
        // it. Several did: set_rate, lock_room, set_persistent and queue_skip
        // each post a system message to the room, and ran unthrottled — one
        // socket could bury a room's chat as fast as it could write frames.
        // Chat and reactions keep their own, tighter buckets on top of this;
        // intents that spawn ffmpeg or touch the database charge the heavy one.
        if !self.allow() {
            return;
        }
        match msg {
            ClientMsg::JoinRoom {
                room_id,
                nickname,
                client_id,
                host_token,
                seat_token,
            } => {
                self.on_join(room_id, nickname, client_id, host_token, seat_token)
                    .await
            }
            ClientMsg::ChangeVideo {
                url,
                title,
                is_live,
            } => self.on_change_video(url, title, is_live).await,
            ClientMsg::PlayPause {
                paused,
                current_time,
            } => self.on_play_pause(paused, current_time).await,
            ClientMsg::Seek { current_time } => self.on_seek(current_time).await,
            ClientMsg::SetRate { rate } => self.on_set_rate(rate).await,
            ClientMsg::BufferingStart => self.on_buffering(true).await,
            ClientMsg::BufferingEnd => self.on_buffering(false).await,
            ClientMsg::QueueAdd {
                url,
                title,
                is_live,
            } => self.on_queue_add(url, title, is_live).await,
            ClientMsg::QueueRemove { index } => self.on_queue_remove(index).await,
            ClientMsg::QueueMove { from, to } => self.on_queue_move(from, to).await,
            ClientMsg::QueueSkip { ended_media, ended_play } => {
                self.on_queue_skip(ended_media, ended_play).await
            }
            ClientMsg::QueuePlay { index } => self.on_queue_play(index).await,
            ClientMsg::KickUser { client_id } => self.on_moderate(client_id, false).await,
            ClientMsg::BanUser { client_id } => self.on_moderate(client_id, true).await,
            ClientMsg::TransferHost { client_id } => self.on_transfer_host(client_id).await,
            ClientMsg::LockRoom { locked } => self.on_lock_room(locked).await,
            ClientMsg::SetPersistent { persistent } => self.on_set_persistent(persistent).await,
            ClientMsg::MediaTitle { title } => self.on_media_title(title).await,
            ClientMsg::ChatMessage { text } => self.on_chat(text).await,
            ClientMsg::Reaction { emoji } => self.on_reaction(emoji).await,
            ClientMsg::Typing { typing } => self.on_typing(typing).await,
            ClientMsg::SyncRequest => self.on_sync_request().await,
            ClientMsg::Ping { client_time } => self.send(ServerMsg::Pong {
                client_time,
                server_time: now_ms(),
            }),
        }
    }

    async fn on_join(
        &mut self,
        room_id: String,
        nickname: Option<String>,
        client_id: Option<String>,
        host_token: Option<String>,
        seat_token: Option<String>,
    ) {
        // Each join costs a database lookup, and a re-join tears the previous
        // seat down first; bounded like the other expensive intents.
        if !self.allow_heavy() {
            return self.send(ServerMsg::JoinError {
                error: "Too many join attempts — slow down".to_string(),
            });
        }
        // Room ids and claimed names are all lowercase; a typed link may not be.
        let room_id = room_id.trim().to_ascii_lowercase();
        // A socket that already holds a seat must release it before taking
        // another. Without this, every join_room minted an ADDITIONAL User
        // (claim_seat hands out a fresh `g-…` id when the requested one is
        // occupied without a matching secret) while cleanup only ever tidied
        // the last one. 50 joins on one socket then a disconnect left 49 users
        // stuck at disconnected:false, so live_user_count() never reached 0:
        // the room, its ffmpeg child and its /dev/shm/streams dir leaked
        // permanently, and the room stayed "full" forever. Pointed at a
        // registered slug -- which any anonymous visitor can hydrate -- that
        // permanently bricked someone else's custom room URL.
        //
        // This also covers moving between rooms, which used to leave a live
        // ConnHandle behind in the old room's `connections` map for good.
        if self.client_id.is_some() {
            self.cleanup().await;
        }
        // Signed-in joiners with no explicit nickname get their account display
        // name — decided before sanitizing, which turns empty into "guest".
        let raw_nick = {
            let sent = nickname.unwrap_or_default();
            match (&self.user, sent.trim().is_empty()) {
                (Some(u), true) => u.display_name.clone(),
                _ => sent,
            }
        };
        let nickname = sanitize_nickname(&raw_nick, self.cfg().nickname_max_len);
        let requested_id = sanitize_client_id(&client_id.unwrap_or_default())
            .unwrap_or_else(|| format!("c-{}", self.conn_id));
        let host_token = host_token.unwrap_or_default();
        let seat_token = seat_token.unwrap_or_default();
        let history_limit = self.cfg().chat_history_limit;
        let max_users = self.cfg().max_users_per_room;

        // Registered slug? One indexed lookup per join (before the lock), so a
        // cold registered room can materialize on demand under its permanent
        // URL. The map is re-checked under the write lock — two concurrent
        // joiners hydrate exactly once.
        let registered_owner = db::slug_owner(&self.state.db, &room_id).await.ok().flatten();

        let mut rooms = self.state.rooms.write().await;
        if !rooms.contains_key(&room_id) {
            if let Some(owner_id) = registered_owner {
                // Hydration skips the MAX_ROOMS eviction dance (create_room
                // enforces the cap on its own path); briefly exceeding the cap
                // is harmless and the empty-room reaper restores it.
                rooms.insert(
                    room_id.clone(),
                    crate::state::Room::new_registered(room_id.clone(), owner_id),
                );
                tracing::info!("registered room hydrated: {room_id}");
            }
        }
        let Some(room) = rooms.get_mut(&room_id) else {
            self.send(ServerMsg::JoinError {
                error: "Room not found".to_string(),
            });
            return;
        };

        if room.is_banned(&requested_id) {
            self.send(ServerMsg::JoinError {
                error: "You have been removed from this room".to_string(),
            });
            return;
        }

        // A reclaim (existing seat + matching secret) always gets back in; a new
        // seat is blocked once the room is full.
        let is_reclaim = room.is_seat_owner(&requested_id, &seat_token);
        if !is_reclaim && room.live_user_count() >= max_users {
            self.send(ServerMsg::JoinError {
                error: "Room is full".to_string(),
            });
            return;
        }

        let (client_id, reconnected) =
            room.claim_seat(&requested_id, &seat_token, &self.conn_id, nickname);
        let seat_token_out = room.seat_token_of(&client_id);

        room.connections.insert(
            self.conn_id.clone(),
            ConnHandle {
                client_id: client_id.clone(),
                out: self.out.clone(),
                kill: self.kill_tx.take(),
            },
        );
        self.room_id = Some(room_id.clone());
        self.client_id = Some(client_id.clone());

        // Host status is granted by the room's secret host_token, by being the
        // first user in, or — in registered rooms — by being the signed-in
        // owner, who reclaims host on arrival even if it migrated away. Only on
        // arrival: a reconnect of a still-held seat keeps whatever host status
        // that seat has, or an owner who handed host to a friend would snatch
        // it straight back on their next network blip. Never by simply
        // claiming a client_id (which is public).
        let is_owner = matches!(
            (&self.user, room.owner_id),
            (Some(u), Some(owner)) if u.id == owner
        );
        let owner_arrives = is_owner && !reconnected;
        if owner_arrives || room.host_client_id.is_none() || room.is_host_token(&host_token) {
            room.set_host(&client_id);
        }

        if !reconnected {
            let nick = room
                .users
                .get(&client_id)
                .map(|u| u.nickname.clone())
                .unwrap_or_else(|| "someone".to_string());
            room.system_message(format!("{nick} joined"), history_limit);
        }
        // An empty persistent room gave its stream up; whoever comes back needs it.
        let restart = room.media_without_stream().map(|media| arm_stream(&self.state, room, media));
        room.broadcast_state(Some(self.conn_id.clone()));

        self.send(ServerMsg::Joined {
            you_are_host: room.is_host(&client_id),
            client_id,
            seat_token: seat_token_out,
            snapshot: room.snapshot(),
            chat_history: room.chat_history_view(history_limit),
            config: self.state.join_config(),
            account: self.user.as_ref().map(|u| AccountView {
                username: u.username.clone(),
                display_name: u.display_name.clone(),
                color: u.color.clone(),
            }),
        });
        drop(rooms);
        if let Some((generation, offset, media)) = restart {
            start_proxy_stream(self.state.clone(), room_id, media, generation, offset);
        }
    }

    async fn on_change_video(&mut self, url: String, title: Option<String>, is_live: Option<bool>) {
        if !self.allow_heavy() {
            return self.send(err("You're changing the video too fast — slow down"));
        }
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;

        let mut media = {
            let url = match sanitize_url(&url, self.cfg().url_max_len) {
                Some(u) => u,
                None => return self.send(err("Invalid URL")),
            };
            let cache = self.state.title_cache.lock().await;
            match detect_media(&url, &cache) {
                Some(m) => m,
                None => return self.send(err("Unsupported media")),
            }
        };
        apply_title(&mut media, title);
        apply_is_live(&mut media, is_live);

        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.may_control(&client_id) {
            return self.send(err("Locked"));
        }
        let nick = nick_of(room, &client_id);
        let proxy = install_media(&self.state, room, media.clone());
        room.system_message(format!("{nick} changed the video"), history_limit);
        room.broadcast_state(Some(self.conn_id.clone()));
        drop(rooms);
        self.start_media(room_id, media, proxy).await;
    }

    async fn on_play_pause(&mut self, paused: bool, current_time: Option<f64>) {
        self.with_room_unlocked(|room, conn_id| {
            if room.video.media.is_none() {
                return;
            }
            room.update_video_state(Some(paused), current_time);
            room.broadcast_state(Some(conn_id));
        })
        .await;
    }

    async fn on_seek(&mut self, current_time: f64) {
        if !(current_time.is_finite() && current_time >= 0.0) {
            return;
        }
        // Proxied media is muxed from the start as a growing VOD, so a seek is
        // purely a position update: the server moves `current_time` and every
        // client seeks its own local HLS player to match (drift-correction). We
        // never respawn ffmpeg on a seek — that would wipe the playlist and
        // black-reload the stream for the entire room on every scrub.
        self.with_room_unlocked(|room, conn_id| {
            if room.video.media.is_none() {
                return;
            }
            // `None`: a seek keeps the pause state, including a wait for
            // buffering viewers (see update_video_state).
            room.update_video_state(None, Some(current_time));
            room.broadcast_state(Some(conn_id));
        })
        .await;
    }

    async fn on_set_rate(&mut self, rate: f64) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;
        let allowed = self.cfg().allowed_rates.clone();
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if room.video.media.is_none() || !room.may_control(&client_id) {
            return;
        }
        if room.set_rate(rate, &allowed) {
            let nick = nick_of(room, &client_id);
            let r = room.video.rate;
            room.system_message(format!("{nick} set speed to {r}×"), history_limit);
            room.broadcast_state(Some(self.conn_id.clone()));
        }
    }

    async fn on_buffering(&mut self, buffering: bool) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if room.video.media.is_none() {
            return;
        }
        if let BufferOutcome::Changed = room.set_buffering(&client_id, buffering) {
            // Deliberately no `caused_by`. An auto-pause/resume is the server's
            // decision, not this viewer's intent, and the viewer it waited for
            // needs the new state as much as anyone: tagged with its own
            // conn_id, it discarded the resume as an echo and sat paused until
            // the next heartbeat, up to HEARTBEAT_MS behind everyone else.
            room.broadcast_state(None);
        }
    }

    async fn on_queue_add(&mut self, url: String, title: Option<String>, is_live: Option<bool>) {
        if !self.allow_heavy() {
            return self.send(err("You're adding to the queue too fast — slow down"));
        }
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let max_queue = self.cfg().max_queue_length;

        let mut media = {
            let url = match sanitize_url(&url, self.cfg().url_max_len) {
                Some(u) => u,
                None => return self.send(err("Invalid URL")),
            };
            let cache = self.state.title_cache.lock().await;
            match detect_media(&url, &cache) {
                Some(m) => m,
                None => return self.send(err("Unsupported media")),
            }
        };
        apply_title(&mut media, title);
        apply_is_live(&mut media, is_live);

        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.may_control(&client_id) {
            return self.send(err("Locked"));
        }
        if !room.enqueue(media.clone(), max_queue) {
            return self.send(err("Queue is full"));
        }
        room.broadcast_state(Some(self.conn_id.clone()));
        drop(rooms);
        self.spawn_enrich(room_id, media);
    }

    async fn on_queue_remove(&mut self, index: i64) {
        self.with_room_unlocked(|room, conn_id| {
            if room.dequeue_at(index).is_some() {
                room.broadcast_state(Some(conn_id));
            }
        })
        .await;
    }

    async fn on_queue_move(&mut self, from: i64, to: i64) {
        self.with_room_unlocked(|room, conn_id| {
            if room.move_queue_item(from, to) {
                room.broadcast_state(Some(conn_id));
            }
        })
        .await;
    }

    async fn on_queue_skip(&mut self, ended_media: Option<String>, ended_play: Option<u64>) {
        // A skip can spawn ffmpeg for the next item. Auto-advance skips (one
        // per viewer at the end of every video) fit easily; only a manual
        // flood hears about it.
        if !self.allow_heavy() {
            if ended_media.is_none() {
                self.send(err("You're skipping too fast — slow down"));
            }
            return;
        }
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.may_control(&client_id) {
            return;
        }
        // Auto-advance idempotency: an `ended`-driven skip names the media that
        // finished. If the room has already advanced past it (another viewer's
        // `ended` won the race), ignore this one — otherwise N viewers finishing
        // the same video would skip N items at once.
        if let Some(src) = &ended_media {
            let current = room.video.media.as_ref().map(|m| m.source.as_str());
            // The link alone is not enough when the same video is queued twice in
            // a row: the second viewer's `ended` would match the new play too.
            if current != Some(src.as_str()) || ended_play.is_some_and(|play| play != room.plays) {
                return;
            }
        }
        let nick = nick_of(room, &client_id);
        match room.shift_queue() {
            Some(next) => {
                let proxy = install_media(&self.state, room, next.clone());
                room.system_message(format!("{nick} skipped to the next video"), history_limit);
                room.broadcast_state(Some(self.conn_id.clone()));
                drop(rooms);
                self.start_media(room_id, next, proxy).await;
            }
            None => {
                room.clear_media();
                room.system_message(format!("{nick} skipped — queue empty"), history_limit);
                room.broadcast_state(Some(self.conn_id.clone()));
                drop(rooms);
                self.state.streams.stop(&room_id).await;
            }
        }
    }

    /// Jump to a queued item: it leaves the queue and becomes the current video.
    async fn on_queue_play(&mut self, index: i64) {
        if !self.allow_heavy() {
            return self.send(err("You're changing the video too fast — slow down"));
        }
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.may_control(&client_id) {
            return self.send(err("Locked"));
        }
        let Some(next) = room.dequeue_at(index) else { return };
        let nick = nick_of(room, &client_id);
        let proxy = install_media(&self.state, room, next.clone());
        room.system_message(format!("{nick} played a video from the queue"), history_limit);
        room.broadcast_state(Some(self.conn_id.clone()));
        drop(rooms);
        self.start_media(room_id, next, proxy).await;
    }

    async fn on_lock_room(&mut self, locked: bool) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.is_host(&client_id) {
            return;
        }
        room.locked = locked;
        let word = if locked { "locked" } else { "unlocked" };
        room.system_message(format!("Host {word} controls"), history_limit);
        room.broadcast_state(Some(self.conn_id.clone()));
    }

    async fn on_set_persistent(&mut self, persistent: bool) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.is_host(&client_id) {
            return;
        }
        room.set_persistent(persistent);
        let word = if persistent { "persistent" } else { "ephemeral" };
        room.system_message(format!("Room is now {word}"), history_limit);
        room.broadcast_state(Some(self.conn_id.clone()));
    }

    /// Host-only moderation: remove `target` (kick), optionally recording a ban
    /// that blocks their rejoin. The target's socket is notified then force-closed.
    async fn on_moderate(&mut self, target: String, ban: bool) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let target = match sanitize_client_id(&target) {
            Some(t) => t,
            None => return,
        };
        if target == client_id {
            return; // a host can't kick themselves
        }
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.is_host(&client_id) {
            return;
        }
        let Some(user) = room.users.get(&target) else { return };
        let nick = user.nickname.clone();

        // Notify then force-close every socket the target has open. Closing only
        // the one that owns the seat left a second tab connected, from where a
        // banned user kept chatting and pausing the video.
        let reason = if ban {
            "You were banned by the host"
        } else {
            "You were removed by the host"
        };
        for handle in room.connections.values_mut().filter(|h| h.client_id == target) {
            // try_send, not send: tokio's `send` is async, and the future it
            // returned used to be dropped unpolled, so this frame was never
            // queued at all. The kicked client saw only a dropped socket,
            // auto-reconnected and was straight back in the room — a kick
            // did nothing, and a ban showed the generic rejoin error.
            let _ = handle
                .out
                .try_send(Message::Text(ServerMsg::Kicked { reason: reason.to_string() }.to_json()));
            if let Some(kill) = handle.kill.take() {
                let _ = kill.send(());
            }
        }

        if ban {
            room.ban(&target);
        }
        room.remove_user(&target);
        let word = if ban { "banned" } else { "removed" };
        room.system_message(format!("{nick} was {word} by the host"), history_limit);
        // A departing user may have been the only one buffering.
        room.reconcile_auto_pause();
        room.broadcast_state(None);
    }

    /// Host-only: make another connected user the host.
    async fn on_transfer_host(&mut self, target: String) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let Some(target) = sanitize_client_id(&target) else { return };
        if target == client_id {
            return;
        }
        let history_limit = self.cfg().chat_history_limit;
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if !room.is_host(&client_id) {
            return;
        }
        let Some(nick) = room.transfer_host(&target) else {
            return self.send(err("That user is no longer in the room"));
        };
        room.system_message(format!("{nick} is now the host"), history_limit);
        room.broadcast_state(Some(self.conn_id.clone()));
    }

    async fn on_media_title(&mut self, title: String) {
        // Same sanitation as every other client-echoed string, and the same
        // lock gate as the rest of the playback intents.
        let title = sanitize_text(&title, 200);
        if title.is_empty() {
            return;
        }
        self.with_room_unlocked(|room, conn_id| {
            if room.video.media.is_none() {
                return;
            }
            if room.update_media_title(&title) {
                room.broadcast_state(Some(conn_id));
            }
        })
        .await;
    }

    async fn on_chat(&mut self, text: String) {
        let Some(room_id) = self.room_id.clone() else { return };
        let Some(client_id) = self.client_id.clone() else { return };
        if !self.chat_bucket.take(1.0) {
            return;
        }
        let text = sanitize_chat(&text, self.cfg().chat_max_len);
        if text.is_empty() {
            return;
        }
        let history_limit = self.cfg().chat_history_limit;
        let ts = now_ms();
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        // No seat, no voice: this socket's user was just removed.
        let Some(user) = room.users.get(&client_id) else { return };
        let (nickname, color) = (user.nickname.clone(), Some(user.color.clone()));
        room.push_chat(
            ChatEntry {
                kind: "chat",
                nickname: Some(nickname.clone()),
                color: color.clone(),
                text: text.clone(),
                client_id: Some(client_id.clone()),
                ts,
            },
            history_limit,
        );
        room.broadcast(&ServerMsg::ChatMessage {
            nickname,
            color,
            text,
            client_id,
            ts,
        });
    }

    async fn on_reaction(&mut self, emoji: String) {
        let Some(room_id) = self.room_id.clone() else { return };
        let Some(client_id) = self.client_id.clone() else { return };
        if !self.reaction_bucket.take(1.0) {
            return;
        }
        let Some(emoji) = sanitize_reaction(&emoji) else { return };
        let rooms = self.state.rooms.read().await;
        let Some(room) = rooms.get(&room_id) else { return };
        // No seat, no voice: this socket's user was just removed.
        let Some(user) = room.users.get(&client_id) else { return };
        let (nickname, color) = (user.nickname.clone(), Some(user.color.clone()));
        room.broadcast(&ServerMsg::Reaction {
            emoji,
            nickname,
            color,
            client_id,
            ts: now_ms(),
        });
    }

    async fn on_typing(&mut self, typing: bool) {
        let Some(room_id) = self.room_id.clone() else { return };
        let Some(client_id) = self.client_id.clone() else { return };
        let rooms = self.state.rooms.read().await;
        let Some(room) = rooms.get(&room_id) else { return };
        let Some(user) = room.users.get(&client_id) else { return };
        room.broadcast(&ServerMsg::Typing {
            client_id: user.client_id.clone(),
            nickname: user.nickname.clone(),
            typing,
        });
    }

    async fn on_sync_request(&mut self) {
        let Some(room_id) = self.room_id.clone() else { return };
        let rooms = self.state.rooms.read().await;
        if let Some(room) = rooms.get(&room_id) {
            self.send(ServerMsg::SyncSnapshot {
                snapshot: room.snapshot(),
            });
        }
    }

    /// Shared helper for intents gated by the room lock that mutate then
    /// broadcast. The closure runs with `&mut Room` and this connection's id.
    async fn with_room_unlocked<F: FnOnce(&mut crate::state::Room, String)>(&mut self, f: F) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        // Lock gate applies to all callers; media requirements (if any) are
        // checked inside the closure since they differ per intent.
        if !room.may_control(&client_id) {
            return;
        }
        f(room, self.conn_id.clone());
    }

    /// With the rooms lock released after `install_media`: bring the server-side
    /// stream in line with the new current media, and resolve its title.
    async fn start_media(&self, room_id: String, media: Media, proxy: Option<(u64, f64, Media)>) {
        match proxy {
            // Non-YouTube → (re)spawn the server-side HLS stream.
            Some((generation, offset, m)) => {
                start_proxy_stream(self.state.clone(), room_id.clone(), m, generation, offset)
            }
            // YouTube → IFrame path; tear down any ffmpeg/RAM-disk state.
            None => self.state.streams.stop(&room_id).await,
        }
        self.spawn_enrich(room_id, media);
    }

    /// Resolve a YouTube title in the background and rebroadcast when it lands.
    fn spawn_enrich(&self, room_id: String, media: Media) {
        if media.kind != "youtube" {
            return;
        }
        // Already has a real (non-placeholder) title.
        if !media.title.is_empty() && media.title != media.source {
            return;
        }
        let Some(id) = media.id.clone() else { return };
        let state = self.state.clone();
        let source = media.source.clone();
        tokio::spawn(async move {
            let cached = { state.title_cache.lock().await.get(&id) };
            let title = match cached {
                Some(t) => t,
                None => {
                    let Some(t) = crate::media::fetch_youtube_title(&state.http, &source).await
                    else {
                        return;
                    };
                    state.title_cache.lock().await.put(id.clone(), t.clone());
                    t
                }
            };

            let mut rooms = state.rooms.write().await;
            let Some(room) = rooms.get_mut(&room_id) else { return };
            let mut changed = false;
            if let Some(m) = room.video.media.as_mut() {
                if m.source == source && m.title != title {
                    m.title = title.clone();
                    changed = true;
                }
            }
            for item in room.queue.iter_mut() {
                if item.id.as_deref() == Some(id.as_str()) && item.title != title {
                    item.title = title.clone();
                    changed = true;
                }
            }
            if changed {
                room.broadcast_state(None);
            }
        });
    }

    /// Socket closed: free the connection, grey out the seat, and schedule the
    /// grace-window "left" announcement (which a quick reconnect cancels).
    async fn cleanup(&mut self) {
        let (Some(room_id), Some(client_id)) = (self.room_id.clone(), self.client_id.clone()) else {
            return;
        };
        // Forget the seat up front: whichever branch we leave by, this socket
        // no longer holds it, and a stale room_id/client_id would make a later
        // cleanup touch a seat that is not ours.
        self.room_id = None;
        self.client_id = None;

        let mut rooms = self.state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        // Take the kill channel back so a subsequent join can re-register it.
        // It is a oneshot, so without this a second join stored `None` and the
        // host could no longer force-close the socket -- kick/ban was evadable
        // by simply joining twice.
        if let Some(handle) = room.connections.remove(&self.conn_id) {
            self.kill_tx = handle.kill;
        }

        // Stale socket from a same-client takeover (a newer tab won the seat).
        match room.users.get(&client_id) {
            Some(u) if u.conn_id == self.conn_id => {}
            _ => return,
        }

        if room.pass_seat_to_other_tab(&client_id) {
            room.broadcast_state(None);
            return;
        }
        room.mark_disconnected(&client_id);
        room.broadcast_state(None); // others immediately see the seat grey out
        drop(rooms);

        schedule_leave(self.state.clone(), room_id, client_id);
    }
}

fn err(msg: &str) -> ServerMsg {
    ServerMsg::ActionError {
        error: msg.to_string(),
    }
}

/// Override a media's title with a client-supplied one (e.g. a resolved title),
/// after sanitizing it.
fn apply_title(media: &mut Media, title: Option<String>) {
    if let Some(t) = title {
        let t = sanitize_text(&t, 200);
        if !t.is_empty() {
            media.title = t;
        }
    }
}

/// Flag media as live when the resolver reported a live stream. We only ever
/// promote to live (never clear an already-detected live flag).
fn apply_is_live(media: &mut Media, is_live: Option<bool>) {
    if is_live == Some(true) {
        media.is_live = true;
    }
}

fn nick_of(room: &crate::state::Room, client_id: &str) -> String {
    room.users
        .get(client_id)
        .map(|u| u.nickname.clone())
        .unwrap_or_else(|| "someone".to_string())
}

/// Make `media` the room's current video and, for non-YouTube media, arm a fresh
/// proxy-stream generation. Returns `Some((generation, offset, media))` for the
/// caller to (re)spawn ffmpeg once the rooms lock is released, or `None` for
/// YouTube (which the caller handles by stopping any running ffmpeg). Kept a
/// free fn so it borrows only `&mut Room`, not the whole `Conn`.
fn install_media(
    state: &AppState,
    room: &mut crate::state::Room,
    media: Media,
) -> Option<(u64, f64, Media)> {
    room.set_media(media.clone());
    if media.kind == "youtube" {
        room.clear_stream();
        None
    } else {
        Some(arm_stream(state, room, media))
    }
}

/// Record a fresh proxy-stream generation for `media` on the room. The caller
/// starts it (`start_proxy_stream`) once the rooms lock is released.
fn arm_stream(state: &AppState, room: &mut crate::state::Room, media: Media) -> (u64, f64, Media) {
    let generation = state.streams.next_generation();
    // Always mux the whole source from its start as a growing VOD (offset 0).
    // Seeks are handled client-side, so ffmpeg is spawned once per media and
    // never respawned mid-playback. (A `?t=` deep-link start is applied as a
    // client-side seek via the room's initial `current_time`.)
    room.begin_stream(generation, 0.0);
    (generation, 0.0, media)
}

/// Background: resolve a non-YouTube source (separate video+audio via the yt-dlp
/// resolver, or a direct URL) and (re)spawn its ffmpeg → HLS stream. The
/// `generation`/`offset` were already recorded on the room by `begin_stream`, so
/// a superseding change/seek makes this a no-op via the generation guard.
fn start_proxy_stream(
    state: SharedState,
    room_id: String,
    media: Media,
    generation: u64,
    offset: f64,
) {
    tokio::spawn(async move {
        match crate::stream::prepare_source(&state, &media).await {
            Ok(prepared) => {
                let live = prepared.is_live || media.is_live;
                // Fold the resolver's real title / live flag into the room before
                // the (slower) ffmpeg spawn — if we're still the current stream.
                if prepared.title.is_some() || prepared.is_live {
                    let mut rooms = state.rooms.write().await;
                    let Some(room) = rooms.get_mut(&room_id) else { return };
                    if room.stream_generation() != Some(generation) {
                        return; // superseded while resolving
                    }
                    let mut changed = false;
                    if let Some(t) = &prepared.title {
                        if room.update_media_title(t) {
                            changed = true;
                        }
                    }
                    if prepared.is_live && room.set_media_live() {
                        changed = true;
                    }
                    if changed {
                        room.broadcast_state(None);
                    }
                }
                state
                    .streams
                    .start(state.clone(), room_id, generation, offset, prepared.source, live)
                    .await;
            }
            Err(e) => {
                tracing::warn!("stream {room_id}: source prep failed: {e}");
                let mut rooms = state.rooms.write().await;
                if let Some(room) = rooms.get_mut(&room_id) {
                    if room.mark_stream_error(generation, None) {
                        room.broadcast_state(None);
                    }
                }
            }
        }
    });
}

/// After the grace window, if the user is still gone: announce "left", migrate
/// host if needed, reconcile auto-pause, and reap the room if it is now empty.
fn schedule_leave(state: SharedState, room_id: String, client_id: String) {
    let grace = Duration::from_millis(state.config.reconnect_grace_ms);
    let history_limit = state.config.chat_history_limit;
    tokio::spawn(async move {
        sleep(grace).await;
        let mut rooms = state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        match room.users.get(&client_id) {
            Some(u) if u.disconnected => {}
            _ => return, // reconnected (or already removed) in the meantime
        }

        let was_host = room.is_host(&client_id);
        let nick = nick_of(room, &client_id);
        room.remove_user(&client_id);
        room.system_message(format!("{nick} left"), history_limit);
        if was_host {
            if let Some(new_host) = room.migrate_host() {
                room.system_message(format!("{new_host} is now the host"), history_limit);
            }
        }
        room.reconcile_auto_pause();
        if room.users.is_empty() {
            room.hold_while_empty();
        }

        if room.live_user_count() == 0 {
            let seen = room.last_join;
            drop(rooms);
            let ttl = Duration::from_millis(state.config.empty_room_ttl_ms);
            schedule_reap(state, room_id, seen, ttl);
        } else {
            room.broadcast_state(None);
        }
    });
}

/// Clean up a new room if nobody ever joins it. Nothing used to, so such rooms
/// piled up until the server restarted or hit MAX_ROOMS.
pub fn reap_if_unused(state: SharedState, room_id: String) {
    schedule_reap(state, room_id, 0, UNUSED_ROOM_TTL);
}

/// After `ttl`, clean up a room that is still empty: remove it, or — if it is
/// persistent — only free its stream (the next to join gets a new one).
///
/// `seen` is the room's `last_join` as of now. Any join since then means a later
/// timer is responsible. Without that check, the timer of an earlier absence
/// could delete a room seconds after its viewer had left for the second time.
fn schedule_reap(state: SharedState, room_id: String, seen: u64, ttl: Duration) {
    tokio::spawn(async move {
        sleep(ttl).await;
        let mut rooms = state.rooms.write().await;
        let Some(room) = rooms.get_mut(&room_id) else { return };
        if room.live_user_count() > 0 || room.last_join != seen {
            return;
        }
        let generation = room.stream_generation();
        if room.persistent {
            room.clear_stream();
        } else {
            rooms.remove(&room_id);
        }
        drop(rooms);
        // Free the ffmpeg child + reclaim the RAM disk.
        if let Some(generation) = generation {
            state.streams.release(&room_id, generation).await;
        }
    });
}

/// Periodic drift-correction tick to every room that has live users and media.
pub fn spawn_heartbeat(state: SharedState) {
    let period = Duration::from_millis(state.config.heartbeat_ms);
    tokio::spawn(async move {
        let mut tick = interval(period);
        loop {
            tick.tick().await;
            let rooms = state.rooms.read().await;
            for room in rooms.values() {
                if room.live_user_count() == 0 || room.video.media.is_none() {
                    continue;
                }
                room.broadcast(&ServerMsg::Heartbeat {
                    current_time: room.compute_live_time(),
                    paused: room.video.paused,
                    rate: room.video.rate.max(0.0),
                    server_time: now_ms(),
                });
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::AppState;
    use serde_json::Value;

    async fn test_state() -> SharedState {
        // One connection: every connection to `sqlite::memory:` is its own DB.
        let db = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite");
        sqlx::migrate!("./migrations").run(&db).await.expect("migrations");
        // Short timers, so the lifecycle tests can wait for them.
        let config = Config { reconnect_grace_ms: 40, empty_room_ttl_ms: 200, ..Config::from_env() };
        Arc::new(AppState::new(config, db, None))
    }

    /// A connection driven directly through `Conn::handle`, with its outbound
    /// queue and force-close channel kept for inspection.
    struct Client {
        conn: Conn,
        rx: mpsc::Receiver<Message>,
        kill_rx: oneshot::Receiver<()>,
    }

    impl Client {
        async fn join(state: &SharedState, room: &str, id: &str) -> Client {
            Client::join_as(state, room, id, None, None).await
        }

        async fn join_as(
            state: &SharedState,
            room: &str,
            id: &str,
            user: Option<AuthedUser>,
            seat_token: Option<String>,
        ) -> Client {
            let (out, rx) = mpsc::channel(OUT_QUEUE_DEPTH);
            let (kill_tx, kill_rx) = oneshot::channel();
            let mut client = Client { conn: Conn::new(state.clone(), out, kill_tx, user), rx, kill_rx };
            client
                .send(ClientMsg::JoinRoom {
                    room_id: room.to_string(),
                    nickname: Some(id.to_string()),
                    client_id: Some(id.to_string()),
                    host_token: None,
                    seat_token,
                })
                .await;
            client
        }

        async fn send(&mut self, msg: ClientMsg) {
            self.conn.handle(msg).await;
        }

        /// Every text frame queued so far, parsed.
        fn frames(&mut self) -> Vec<Value> {
            let mut out = Vec::new();
            while let Ok(msg) = self.rx.try_recv() {
                if let Message::Text(text) = msg {
                    out.push(serde_json::from_str(&text).expect("frames are JSON"));
                }
            }
            out
        }
    }

    fn of_type<'a>(frames: &'a [Value], kind: &str) -> Vec<&'a Value> {
        frames.iter().filter(|f| f["type"] == kind).collect()
    }

    fn youtube(id: &str) -> ClientMsg {
        // A title up front keeps spawn_enrich off the network.
        ClientMsg::QueueAdd {
            url: format!("https://www.youtube.com/watch?v={id}"),
            title: Some(format!("video {id}")),
            is_live: None,
        }
    }

    /// Regression: the Kicked frame was built with tokio's async `send` and
    /// the future dropped unpolled, so it never went out; the kicked client
    /// saw a plain disconnect and reconnected straight back into the room.
    #[tokio::test]
    async fn kick_tells_the_target_before_closing_its_socket() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        let mut guest = Client::join(&state, &room, "guest-001").await;
        guest.frames();

        host.send(ClientMsg::KickUser { client_id: "guest-001".into() }).await;

        let frames = guest.frames();
        let kicked = of_type(&frames, "kicked");
        assert_eq!(kicked.len(), 1, "got {frames:?}");
        assert_eq!(kicked[0]["reason"], "You were removed by the host");
        assert!(guest.kill_rx.try_recv().is_ok(), "the socket is force-closed");
        assert!(!state.rooms.read().await[&room].users.contains_key("guest-001"));
    }

    #[tokio::test]
    async fn a_ban_blocks_the_rejoin() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        let mut guest = Client::join(&state, &room, "guest-001").await;
        host.send(ClientMsg::BanUser { client_id: "guest-001".into() }).await;
        assert_eq!(of_type(&guest.frames(), "kicked")[0]["reason"], "You were banned by the host");

        let mut again = Client::join(&state, &room, "guest-001").await;
        assert_eq!(of_type(&again.frames(), "join_error").len(), 1);
    }

    #[tokio::test]
    async fn only_the_host_moderates() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let _host = Client::join(&state, &room, "host-0001").await;
        let mut guest = Client::join(&state, &room, "guest-001").await;
        guest.send(ClientMsg::KickUser { client_id: "host-0001".into() }).await;
        assert!(state.rooms.read().await[&room].users.contains_key("host-0001"));
    }

    #[tokio::test]
    async fn host_can_be_handed_over() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        let mut guest = Client::join(&state, &room, "guest-001").await;

        host.send(ClientMsg::TransferHost { client_id: "guest-001".into() }).await;
        assert!(state.rooms.read().await[&room].is_host("guest-001"));

        // The former host lost the controls that come with it.
        host.send(ClientMsg::KickUser { client_id: "guest-001".into() }).await;
        assert!(state.rooms.read().await[&room].users.contains_key("guest-001"));
        // A non-host cannot hand host around.
        host.send(ClientMsg::TransferHost { client_id: "host-0001".into() }).await;
        assert!(state.rooms.read().await[&room].is_host("guest-001"));
        let frames = guest.frames();
        assert!(of_type(&frames, "system_message")
            .iter()
            .any(|m| m["text"] == "guest-001 is now the host"));
    }

    #[tokio::test]
    async fn queue_play_jumps_to_that_item() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        host.send(youtube("aaaaaaaaaaa")).await;
        host.send(youtube("bbbbbbbbbbb")).await;
        host.send(youtube("ccccccccccc")).await;

        host.send(ClientMsg::QueuePlay { index: 1 }).await;
        let rooms = state.rooms.read().await;
        let r = &rooms[&room];
        assert_eq!(r.video.media.as_ref().unwrap().id.as_deref(), Some("bbbbbbbbbbb"));
        let left: Vec<_> = r.queue.iter().map(|m| m.id.clone().unwrap()).collect();
        assert_eq!(left, ["aaaaaaaaaaa", "ccccccccccc"]);
    }

    #[tokio::test]
    async fn queue_play_respects_the_lock_and_bounds() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        let mut guest = Client::join(&state, &room, "guest-001").await;
        host.send(youtube("aaaaaaaaaaa")).await;
        host.send(ClientMsg::LockRoom { locked: true }).await;

        guest.send(ClientMsg::QueuePlay { index: 0 }).await;
        host.send(ClientMsg::QueuePlay { index: 7 }).await;
        let rooms = state.rooms.read().await;
        assert!(rooms[&room].video.media.is_none());
        assert_eq!(rooms[&room].queue.len(), 1);
    }

    /// set_rate posts a system message, and used to skip the flood guard.
    #[tokio::test]
    async fn every_intent_is_flood_guarded() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        host.send(youtube("aaaaaaaaaaa")).await;
        host.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        for i in 0..200 {
            let rate = if i % 2 == 0 { 1.5 } else { 1.0 };
            host.send(ClientMsg::SetRate { rate }).await;
        }
        let rooms = state.rooms.read().await;
        let speed_changes = rooms[&room]
            .chat_history
            .iter()
            .filter(|e| e.text.contains("set speed"))
            .count();
        let cap = state.config.global_bucket.capacity as usize;
        assert!(speed_changes > 0 && speed_changes <= cap, "{speed_changes} speed changes");
    }

    /// A registered room's owner reclaims host when they arrive, but not when
    /// a seat they still hold reconnects — or a hand-over would not stick.
    #[tokio::test]
    async fn owner_reclaims_host_on_arrival_but_not_on_reconnect() {
        let state = test_state().await;
        let owner_id = match db::create_user(&state.db, "owner", "Owner", "x", 0).await.unwrap() {
            db::CreateUserOutcome::Created(id) => id,
            db::CreateUserOutcome::UsernameTaken => unreachable!(),
        };
        db::claim_slug(&state.db, "movie-night", owner_id, 0, 5).await.unwrap();
        let account = AuthedUser {
            id: owner_id,
            username: "owner".into(),
            display_name: "Owner".into(),
            color: None,
        };

        let mut owner = Client::join_as(&state, "movie-night", "owner-001", Some(account.clone()), None).await;
        let seat = of_type(&owner.frames(), "joined")[0]["seat_token"].as_str().unwrap().to_string();
        let _friend = Client::join(&state, "movie-night", "friend-01").await;
        owner.send(ClientMsg::TransferHost { client_id: "friend-01".into() }).await;

        // A blip: the same seat reconnects on a new socket.
        let _back = Client::join_as(&state, "movie-night", "owner-001", Some(account.clone()), Some(seat)).await;
        assert!(state.rooms.read().await["movie-night"].is_host("friend-01"));

        // Arriving afresh (the old seat is gone) makes the owner host again.
        state.rooms.write().await.get_mut("movie-night").unwrap().remove_user("owner-001");
        let _later = Client::join_as(&state, "movie-night", "owner-001", Some(account), None).await;
        assert!(state.rooms.read().await["movie-night"].is_host("owner-001"));
    }

    /// A second tab of the same browser: same client id, same seat secret.
    async fn second_tab(state: &SharedState, room: &str, id: &str, first: &mut Client) -> Client {
        let seat = of_type(&first.frames(), "joined")[0]["seat_token"].as_str().unwrap().to_string();
        Client::join_as(state, room, id, None, Some(seat)).await
    }

    /// Regression: only the newest tab was closed, and the banned user carried
    /// on from the other one — chatting as "guest" and pausing the video.
    #[tokio::test]
    async fn a_ban_closes_every_tab_and_silences_them() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        host.send(youtube("aaaaaaaaaaa")).await;
        host.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        let mut tab1 = Client::join(&state, &room, "guest-001").await;
        let mut tab2 = second_tab(&state, &room, "guest-001", &mut tab1).await;

        host.send(ClientMsg::BanUser { client_id: "guest-001".into() }).await;
        for tab in [&mut tab1, &mut tab2] {
            assert_eq!(of_type(&tab.frames(), "kicked").len(), 1);
            assert!(tab.kill_rx.try_recv().is_ok(), "every socket is force-closed");
        }

        // Messages that were already on their way when the ban landed.
        host.frames();
        tab1.send(ClientMsg::ChatMessage { text: "still here".into() }).await;
        tab1.send(ClientMsg::Reaction { emoji: "x".into() }).await;
        tab1.send(ClientMsg::PlayPause { paused: true, current_time: None }).await;
        tab1.send(youtube("bbbbbbbbbbb")).await;
        assert!(host.frames().is_empty(), "a removed user reaches nobody");
        let rooms = state.rooms.read().await;
        assert!(!rooms[&room].video.paused && rooms[&room].queue.is_empty());
    }

    /// Regression: closing a duplicate tab counted as leaving, though the first
    /// tab was still open; alone in the room, it was then deleted under them.
    #[tokio::test]
    async fn closing_one_of_two_tabs_keeps_the_seat() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut tab1 = Client::join(&state, &room, "alice-001").await;
        let mut tab2 = second_tab(&state, &room, "alice-001", &mut tab1).await;

        tab2.conn.cleanup().await;
        {
            let rooms = state.rooms.read().await;
            let r = &rooms[&room];
            assert_eq!(r.live_user_count(), 1);
            assert!(r.is_host("alice-001"));
            assert_eq!(r.users["alice-001"].conn_id, tab1.conn.conn_id);
        }
        tab1.conn.cleanup().await;
        assert_eq!(state.rooms.read().await[&room].live_user_count(), 0, "now they left");
    }

    /// A tab that closes while buffering must not leave the room waiting for it.
    #[tokio::test]
    async fn a_closed_tab_stops_holding_the_room() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut tab1 = Client::join(&state, &room, "alice-001").await;
        tab1.send(youtube("aaaaaaaaaaa")).await;
        tab1.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        let mut tab2 = second_tab(&state, &room, "alice-001", &mut tab1).await;
        tab2.send(ClientMsg::BufferingStart).await;
        assert!(state.rooms.read().await[&room].video.paused);
        tab2.conn.cleanup().await;
        assert!(!state.rooms.read().await[&room].video.paused);
    }

    #[tokio::test]
    async fn chat_keeps_a_heart() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut host = Client::join(&state, &room, "host-0001").await;
        host.send(ClientMsg::ChatMessage { text: "I <3 this movie".into() }).await;
        assert_eq!(of_type(&host.frames(), "chat_message")[0]["text"], "I <3 this movie");
    }

    async fn exists(state: &SharedState, room: &str) -> bool {
        state.rooms.read().await.contains_key(room)
    }

    /// Regression: the timer started when a viewer first left also ran out for
    /// their second absence, and deleted the room right after they were gone.
    #[tokio::test]
    async fn an_old_timer_does_not_delete_the_room_early() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room, "alice-001").await;
        alice.conn.cleanup().await; // timer runs out at 40 + 200 ms
        sleep(Duration::from_millis(150)).await;
        let mut alice = Client::join(&state, &room, "alice-001").await;
        sleep(Duration::from_millis(50)).await;
        alice.conn.cleanup().await; // the one that counts: 200 + 40 + 200 ms
        sleep(Duration::from_millis(120)).await;
        assert!(exists(&state, &room).await, "left 120 ms ago");
        sleep(Duration::from_millis(250)).await;
        assert!(!exists(&state, &room).await, "and cleaned up in the end");
    }

    #[tokio::test]
    async fn a_room_nobody_joins_is_cleaned_up() {
        let state = test_state().await;
        let (unused, _) = state.create_room().await.unwrap();
        let (used, _) = state.create_room().await.unwrap();
        let _alice = Client::join(&state, &used, "alice-001").await;
        for room in [&unused, &used] {
            schedule_reap(state.clone(), room.clone(), 0, Duration::from_millis(30));
        }
        sleep(Duration::from_millis(100)).await;
        assert!(!exists(&state, &unused).await);
        assert!(exists(&state, &used).await);
    }

    /// Regression: the clock of an empty persistent room ran on, hours past the
    /// end of the video by the time somebody came back.
    #[tokio::test]
    async fn a_persistent_room_waits_where_it_was_left() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room, "alice-001").await;
        alice.send(ClientMsg::SetPersistent { persistent: true }).await;
        alice.send(youtube("aaaaaaaaaaa")).await;
        alice.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        alice.send(ClientMsg::Seek { current_time: 100.0 }).await;
        alice.conn.cleanup().await;
        sleep(Duration::from_millis(400)).await;
        {
            let rooms = state.rooms.read().await;
            assert!(rooms[&room].video.paused, "nobody is watching");
            assert!((rooms[&room].compute_live_time() - 100.0).abs() < 0.03);
        }
        let _bob = Client::join(&state, &room, "bob-00001").await;
        let rooms = state.rooms.read().await;
        assert!(!rooms[&room].video.paused, "picks up where it was left");
        assert!((rooms[&room].compute_live_time() - 100.0).abs() < 0.1);
    }

    #[tokio::test]
    async fn a_deliberate_pause_survives_an_empty_room() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room, "alice-001").await;
        alice.send(youtube("aaaaaaaaaaa")).await;
        alice.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        alice.send(ClientMsg::PlayPause { paused: true, current_time: Some(5.0) }).await;
        alice.conn.cleanup().await;
        sleep(Duration::from_millis(80)).await;
        let _back = Client::join(&state, &room, "alice-001").await;
        assert!(state.rooms.read().await[&room].video.paused);
    }

    /// An empty persistent room must not sit on RAM and an ffmpeg slot forever.
    #[tokio::test]
    async fn an_empty_persistent_room_gives_up_its_stream_and_gets_it_back() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room, "alice-001").await;
        alice.send(ClientMsg::SetPersistent { persistent: true }).await;
        let first = {
            let mut rooms = state.rooms.write().await;
            let r = rooms.get_mut(&room).unwrap();
            // An address that fails the guard, so no ffmpeg is needed here.
            let media = detect_media("http://127.0.0.1/film.mp4", &Default::default()).unwrap();
            let (generation, ..) = install_media(&state, r, media).unwrap();
            r.mark_stream_ready(generation);
            generation
        };
        alice.conn.cleanup().await;
        sleep(Duration::from_millis(400)).await;
        {
            let rooms = state.rooms.read().await;
            assert!(rooms[&room].video.stream.is_none(), "released");
            assert!(rooms[&room].video.media.is_some(), "but not forgotten");
        }
        let mut bob = Client::join(&state, &room, "bob-00001").await;
        let joined = of_type(&bob.frames(), "joined")[0].clone();
        assert_eq!(joined["snapshot"]["video"]["stream"]["ready"], false, "being prepared again");
        assert!(state.rooms.read().await[&room].stream_generation() > Some(first));
    }

    /// Regression: with the same video queued twice in a row, the second viewer
    /// to reach the end skipped the repeat as well.
    #[tokio::test]
    async fn the_same_video_twice_is_played_twice() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room, "alice-001").await;
        let mut bob = Client::join(&state, &room, "bob-00001").await;
        for id in ["aaaaaaaaaaa", "aaaaaaaaaaa", "bbbbbbbbbbb"] {
            alice.send(youtube(id)).await;
        }
        alice.send(ClientMsg::QueueSkip { ended_media: None, ended_play: None }).await;
        let play = of_type(&bob.frames(), "room_state").last().unwrap()["snapshot"]["video"]["play_id"].as_u64();
        assert!(play.is_some());
        let ended = || ClientMsg::QueueSkip {
            ended_media: Some("https://www.youtube.com/watch?v=aaaaaaaaaaa".into()),
            ended_play: play,
        };
        alice.send(ended()).await;
        bob.send(ended()).await;
        let rooms = state.rooms.read().await;
        assert_eq!(rooms[&room].video.media.as_ref().unwrap().id.as_deref(), Some("aaaaaaaaaaa"));
        assert_eq!(rooms[&room].queue.len(), 1, "the next video is still queued");
    }

    #[tokio::test]
    async fn room_links_are_not_case_sensitive() {
        let state = test_state().await;
        let (room, _) = state.create_room().await.unwrap();
        let mut alice = Client::join(&state, &room.to_uppercase(), "alice-001").await;
        assert_eq!(of_type(&alice.frames(), "joined").len(), 1);
    }
}
