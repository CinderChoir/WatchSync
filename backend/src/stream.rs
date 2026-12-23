//! On-demand HLS proxy: one ffmpeg child per room, mux/transcoding a source
//! stream into HLS segments on the shared RAM disk (`{streams_dir}/{room}/`).
//!
//! Lifecycle (driven from `ws.rs`):
//!   • media set (non-YouTube) → [`StreamManager::start`] spawns ffmpeg.
//!   • seek                    → `start` again with a new `-ss` offset (the old
//!                               child is killed first).
//!   • media cleared / room reaped → [`StreamManager::stop`] kills + wipes.
//!
//! Zombie prevention is belt-and-suspenders:
//!   1. Every child is `kill_on_drop(true)`, so dropping a handle SIGKILLs and
//!      reaps it even on a panic/early-return path.
//!   2. Each child is owned by a supervisor task that `child.wait().await`s it
//!      (reaping the PID) and `child.kill().await`s it on an explicit signal.
//!   3. A monotonic generation guards every async callback so a superseded
//!      ffmpeg can never report ready/exit against a newer stream.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, ChildStderr, Command};
use tokio::sync::{oneshot, Mutex};
use tokio::time::{interval, sleep, Instant, MissedTickBehavior};

use crate::protocol::Media;
use crate::state::AppState;

/// Playlist filename written into each room dir. Segment URIs in it are relative
/// (`seg_00001.ts`), so they resolve under the same `/api/streams/{room}/` path.
const PLAYLIST_NAME: &str = "index.m3u8";
const SEGMENT_PATTERN: &str = "seg_%05d.ts";
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// How often a running stream's output is measured against its limit. ffmpeg
/// remuxes as fast as the origin delivers, so this bounds the overshoot.
const USAGE_INTERVAL: Duration = Duration::from_millis(500);
/// ffmpeg stderr lines kept for the log. At `-loglevel warning` a healthy run
/// prints nothing, and a failing one says why in its last few lines.
const STDERR_TAIL_LINES: usize = 20;
const STDERR_LINE_MAX: usize = 300;
/// Protocols an input (and anything a playlist in it refers to) may use.
const INPUT_PROTOCOLS: &str = "crypto,data,http,https,tcp,tls,httpproxy";

/// The inputs ffmpeg should mux. Either a single combined source (direct file,
/// HLS, or an already-muxed resolver result) or a separate video + audio pair.
pub struct StreamSource {
    pub video_url: String,
    pub video_headers: Vec<(String, String)>,
    pub audio_url: Option<String>,
    pub audio_headers: Vec<(String, String)>,
}

impl StreamSource {
    /// A single combined input (no separate audio track).
    pub fn single(url: String, headers: Vec<(String, String)>) -> Self {
        StreamSource {
            video_url: url,
            video_headers: headers,
            audio_url: None,
            audio_headers: Vec::new(),
        }
    }
}

struct Session {
    generation: u64,
    /// Fires the explicit `child.kill().await` in the supervisor. `Option` so we
    /// can take it once.
    kill: Option<oneshot::Sender<()>>,
}

pub struct StreamManager {
    dir: PathBuf,
    hls_segment_sec: u32,
    max_bytes: u64,
    /// ffmpeg processes allowed to run at once, across all rooms.
    max_streams: usize,
    audio_bitrate: String,
    ready_timeout: Duration,
    /// The egress guard ffmpeg has to go through. `None` when private addresses
    /// are allowed anyway (ALLOW_PRIVATE_URLS).
    egress: Option<SocketAddr>,
    next_gen: AtomicU64,
    sessions: Mutex<HashMap<String, Session>>,
}

impl StreamManager {
    pub fn new(
        dir: PathBuf,
        hls_segment_sec: u32,
        audio_bitrate: String,
        ready_timeout_sec: u64,
        max_bytes: u64,
        max_streams: usize,
        egress: Option<SocketAddr>,
    ) -> Self {
        StreamManager {
            dir,
            hls_segment_sec: hls_segment_sec.max(1),
            max_bytes,
            max_streams: max_streams.max(1),
            audio_bitrate,
            ready_timeout: Duration::from_secs(ready_timeout_sec.max(1)),
            egress,
            next_gen: AtomicU64::new(0),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    /// A fresh monotonic generation, recorded on the room's `StreamInfo` before
    /// `start` is called so callbacks can detect supersession.
    pub fn next_generation(&self) -> u64 {
        self.next_gen.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Spawn ffmpeg for `room_id` at content-second `offset`, killing any prior
    /// child for the room. Idempotent against superseding generations: if a
    /// newer (or equal) stream already owns the room, this is a no-op.
    /// `live` switches the playlist to a sliding window (see `build_command`).
    pub async fn start(
        &self,
        state: Arc<AppState>,
        room_id: String,
        generation: u64,
        offset: f64,
        source: StreamSource,
        live: bool,
    ) {
        // The room may have moved on (another change/seek) while we were
        // resolving the source URLs.
        if current_generation_is(&state, &room_id, generation).await != Some(true) {
            return;
        }

        let room_dir = self.dir.join(&room_id);
        let mut cmd = self.build_command(&room_dir, offset, &source, live);

        // LOCK ORDER: `sessions` then `rooms`, never the reverse. Every
        // streams.stop() call site drops the rooms guard before calling in, so
        // this direction is the one the codebase already relies on -- keep it.
        let mut sessions = self.sessions.lock().await;

        // Re-check the generation while HOLDING `sessions`. The check at the
        // top of this fn is not enough: between it and the insert below, a reap
        // could run stop(), find no session to kill, wipe the directory, and
        // drop the room -- after which this spawn would create a child with no
        // session record and no room, so nothing would ever kill it. It then
        // transcodes into the shared tmpfs until ENOSPC takes out every other
        // room's ffmpeg too.
        if current_generation_is(&state, &room_id, generation).await != Some(true) {
            return;
        }

        // Another spawn already owns this room with an equal/newer generation.
        if let Some(existing) = sessions.get(&room_id) {
            if existing.generation >= generation {
                return;
            }
        }
        // Kill the prior (older) child before touching its files.
        if let Some(mut old) = sessions.remove(&room_id) {
            if let Some(tx) = old.kill.take() {
                let _ = tx.send(());
            }
        }
        // Fresh, empty room dir on the RAM disk. tmpfs ops are fast, but an
        // event playlist can hold thousands of segments, so the unlink walk
        // goes to the blocking pool rather than stalling a runtime worker.
        let dir_for_reset = room_dir.clone();
        let reset = tokio::task::spawn_blocking(move || {
            let _ = std::fs::remove_dir_all(&dir_for_reset);
            std::fs::create_dir_all(&dir_for_reset)
        })
        .await;
        match reset {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                drop(sessions);
                tracing::error!("stream {room_id}: failed to create {room_dir:?}: {e}");
                mark_error(&state, &room_id, generation, None).await;
                return;
            }
            Err(e) => {
                drop(sessions);
                tracing::error!("stream {room_id}: room dir reset task failed: {e}");
                mark_error(&state, &room_id, generation, None).await;
                return;
            }
        }

        // `sessions` holds exactly the ffmpeg processes still running (a
        // finished one is forgotten), so its size is the current load. Checked
        // after the reset above, so a refused room still frees its old files.
        if sessions.len() >= self.max_streams {
            drop(sessions);
            tracing::warn!("stream {room_id}: refused, {} streams already running", self.max_streams);
            let reason = "The server is busy preparing other videos — try again in a few minutes.";
            mark_error(&state, &room_id, generation, Some(reason.to_string())).await;
            return;
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                drop(sessions);
                tracing::error!("stream {room_id}: ffmpeg spawn failed: {e}");
                mark_error(&state, &room_id, generation, None).await;
                return;
            }
        };
        tracing::info!("stream {room_id}: ffmpeg gen={generation} offset={offset:.1}s live={live}");
        let stderr_tail = child.stderr.take().map(collect_stderr_tail);

        let (kill_tx, kill_rx) = oneshot::channel();
        sessions.insert(
            room_id.clone(),
            Session {
                generation,
                kill: Some(kill_tx),
            },
        );
        drop(sessions);

        // Supervisor owns the child (reaps + explicit kill). Readiness poller
        // flips the room to ready once the playlist lands.
        tokio::spawn(supervise(
            child,
            kill_rx,
            stderr_tail,
            room_dir.clone(),
            state.clone(),
            room_id.clone(),
            generation,
        ));
        let playlist = room_dir.join(PLAYLIST_NAME);
        tokio::spawn(poll_ready(playlist, state, room_id, generation, self.ready_timeout));
    }

    /// Kill every live ffmpeg child. Used on shutdown so children are not
    /// orphaned to init when the process goes away (see the call site in
    /// `main`). Directories are left alone — the next boot wipes the tmpfs.
    pub async fn stop_all(&self) {
        let mut sessions = self.sessions.lock().await;
        let count = sessions.len();
        for (_room, mut session) in sessions.drain() {
            if let Some(tx) = session.kill.take() {
                let _ = tx.send(());
            }
        }
        if count > 0 {
            tracing::info!("stopped {count} ffmpeg child(ren) on shutdown");
        }
    }

    /// Kill the room's ffmpeg (if any) and wipe its RAM-disk directory.
    pub async fn stop(&self, room_id: &str) {
        if let Some(mut s) = self.sessions.lock().await.remove(room_id) {
            if let Some(tx) = s.kill.take() {
                let _ = tx.send(());
            }
        }
        let room_dir = self.dir.join(room_id);
        let _ = tokio::fs::remove_dir_all(&room_dir).await;
    }

    /// Like `stop`, for a caller that has already let go of the rooms lock: does
    /// nothing if a stream newer than `generation` has started in the meantime.
    pub async fn release(&self, room_id: &str, generation: u64) {
        let mut sessions = self.sessions.lock().await;
        if sessions.get(room_id).is_some_and(|s| s.generation > generation) {
            return;
        }
        if let Some(tx) = sessions.remove(room_id).and_then(|mut s| s.kill.take()) {
            let _ = tx.send(());
        }
        let _ = tokio::fs::remove_dir_all(self.dir.join(room_id)).await;
    }

    /// Drop the session record if it's still `generation` (called by the
    /// supervisor when ffmpeg exits on its own, e.g. EOF on a finite file).
    async fn forget(&self, room_id: &str, generation: u64) {
        let mut sessions = self.sessions.lock().await;
        if sessions.get(room_id).map(|s| s.generation) == Some(generation) {
            sessions.remove(room_id);
        }
    }

    /// Kill `generation`'s ffmpeg if it still runs and delete its files, unless
    /// a newer stream (or a `stop`) has already taken the room over. A failed
    /// stream's output is unplayable, and on the shared RAM disk it would only
    /// take space from the other rooms.
    async fn discard(&self, room_id: &str, generation: u64) {
        let mut sessions = self.sessions.lock().await;
        if sessions.get(room_id).map(|s| s.generation) != Some(generation) {
            return;
        }
        if let Some(tx) = sessions.remove(room_id).and_then(|mut s| s.kill.take()) {
            let _ = tx.send(());
        }
        // Still under the lock, so a new stream cannot be writing here yet.
        let _ = tokio::fs::remove_dir_all(self.dir.join(room_id)).await;
    }

    fn build_command(&self, room_dir: &Path, offset: f64, source: &StreamSource, live: bool) -> Command {
        let mut cmd = Command::new("ffmpeg");
        // Run inside the room dir so segment URIs in the playlist stay relative.
        cmd.current_dir(room_dir)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            // Piped and drained into a short tail for the log (see
            // collect_stderr_tail). It used to go to /dev/null, so no ffmpeg
            // failure — a 403 from the origin, a codec it cannot remux — ever
            // reached `docker logs`, which the README tells operators to read.
            .stderr(Stdio::piped())
            .arg("-nostdin")
            .arg("-hide_banner")
            .arg("-loglevel")
            .arg("warning")
            .arg("-y");

        if let Some(guard) = self.egress {
            // An environment variable rather than `-http_proxy`, because it also
            // reaches what ffmpeg opens on its own: playlist entries, keys and
            // redirects. `no_proxy` could punch holes into it.
            cmd.env("http_proxy", format!("http://{guard}")).env_remove("no_proxy");
        }

        add_input(&mut cmd, offset, &source.video_url, &source.video_headers);
        let separate = source.audio_url.is_some();
        if let Some(audio) = &source.audio_url {
            add_input(&mut cmd, offset, audio, &source.audio_headers);
        }

        if separate {
            // Distinct inputs: video from 0, audio from 1.
            cmd.arg("-map").arg("0:v:0").arg("-map").arg("1:a:0");
        } else {
            // One input: its video + (optional) audio. `?` makes the audio map
            // non-fatal for video-only sources.
            cmd.arg("-map").arg("0:v:0?").arg("-map").arg("0:a:0?");
        }

        // Pass video through (cheap); transcode audio to AAC so the browser can
        // always decode it (this is what fixes MKV's AC-3/DTS audio).
        cmd.arg("-c:v")
            .arg("copy")
            .arg("-c:a")
            .arg("aac")
            .arg("-b:a")
            .arg(&self.audio_bitrate)
            .arg("-f")
            .arg("hls")
            .arg("-hls_time")
            .arg(self.hls_segment_sec.to_string())
            .arg("-hls_segment_type")
            .arg("mpegts")
            .arg("-hls_segment_filename")
            .arg(SEGMENT_PATTERN);
        if live {
            // Live sources have no end and no shared scrub position (the client
            // plays the live edge), so keep a sliding window and delete old
            // segments — an event playlist would grow the RAM disk until ENOSPC.
            cmd.arg("-hls_list_size")
                .arg("12")
                .arg("-hls_flags")
                .arg("independent_segments+delete_segments");
        } else {
            // Finite media: an event playlist keeps every segment, so the room's
            // whole timeline stays seekable off the RAM disk.
            cmd.arg("-hls_playlist_type")
                .arg("event")
                .arg("-hls_flags")
                .arg("independent_segments");
        }
        // No `-fs` here: the HLS muxer writes its own files, so ffmpeg never
        // sees a size to compare and ignores the option (a 5 MB limit let 47 MB
        // through). `supervise` measures the directory instead.
        cmd.arg(PLAYLIST_NAME);
        cmd
    }
}

/// Append one input (its headers, reconnect flags, optional `-ss`, then `-i`).
/// Order matters: all of these are *input* options and must precede `-i`.
fn add_input(cmd: &mut Command, offset: f64, url: &str, headers: &[(String, String)]) {
    // Pin the protocols this input may use: an .m3u8 can name arbitrary
    // sub-resources, and it is written by whoever pasted the link. `file` must
    // stay out — listing it let a remote playlist republish media files off
    // this container's disk, such as another room's segments. This is an input
    // option, so it has to be repeated per input, and it does not affect the
    // HLS muxer writing its segments. `crypto`/`data` are for encrypted HLS.
    cmd.arg("-protocol_whitelist").arg(INPUT_PROTOCOLS);
    if !headers.is_empty() {
        // ffmpeg wants CRLF-separated "Key: Value" lines in a single arg — so a
        // \r or \n inside a key or value injects extra headers into ffmpeg's
        // outbound request. These pairs come from the resolver, i.e. from
        // yt-dlp's extraction of a user-pasted page, so they are not trusted.
        // Drop any pair containing a control character rather than silently
        // sanitizing it: a header that needs one is a header we should not send.
        let mut blob = String::new();
        for (k, v) in headers {
            if has_control_chars(k) || has_control_chars(v) || k.is_empty() {
                tracing::warn!("dropping stream header with control characters: {k:?}");
                continue;
            }
            blob.push_str(k);
            blob.push_str(": ");
            blob.push_str(v);
            blob.push_str("\r\n");
        }
        if !blob.is_empty() {
            cmd.arg("-headers").arg(blob);
        }
    }
    // Survive transient drops on signed CDN URLs (http/https inputs only).
    if url.starts_with("http") {
        cmd.arg("-reconnect")
            .arg("1")
            .arg("-reconnect_streamed")
            .arg("1")
            .arg("-reconnect_delay_max")
            .arg("5");
    }
    // Input-side seek: with `-c:v copy` ffmpeg starts at the nearest keyframe and
    // shifts output timestamps to ~0, which is exactly the offset model the
    // client maps against. Skip for ~0 so live/short sources aren't perturbed.
    if offset > 0.25 {
        cmd.arg("-ss").arg(format!("{offset:.3}"));
    }
    cmd.arg("-i").arg(url);
}

/// Drain ffmpeg's stderr — an undrained pipe blocks the child once it fills —
/// keeping the last few lines for the log.
fn collect_stderr_tail(stderr: ChildStderr) -> tokio::task::JoinHandle<Vec<String>> {
    tokio::spawn(async move {
        let mut reader = BufReader::new(stderr);
        let mut tail: VecDeque<String> = VecDeque::with_capacity(STDERR_TAIL_LINES);
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match reader.read_until(b'\n', &mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let line: String = redact_urls(String::from_utf8_lossy(&buf).trim_end())
                        .chars()
                        .take(STDERR_LINE_MAX)
                        .collect();
                    if line.is_empty() {
                        continue;
                    }
                    if tail.len() == STDERR_TAIL_LINES {
                        tail.pop_front();
                    }
                    tail.push_back(line);
                }
            }
        }
        tail.into()
    })
}

/// Reduce every URL in an ffmpeg line to its scheme and host. ffmpeg quotes
/// the input URL in its errors, and a media URL can carry signed CDN tokens
/// and says what someone was watching; the privacy policy promises video URLs
/// stay in memory, and the host is all a diagnosis needs.
fn redact_urls(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    loop {
        let start = match (rest.find("http://"), rest.find("https://")) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => break,
        };
        out.push_str(&rest[..start]);
        let tail = &rest[start..];
        let end = tail.find(char::is_whitespace).unwrap_or(tail.len());
        let token = &tail[..end];
        // Keep punctuation ffmpeg puts right after the URL ("…mp4: Server …").
        let bare = token.trim_end_matches([':', ',', ';', ')', '\'', '"']);
        match url::Url::parse(bare) {
            Ok(u) => {
                out.push_str(u.scheme());
                out.push_str("://");
                out.push_str(u.host_str().unwrap_or("?"));
                out.push_str("/…");
            }
            Err(_) => out.push_str("<url>"),
        }
        out.push_str(&token[bare.len()..]);
        rest = &tail[end..];
    }
    out.push_str(rest);
    out
}

/// ` — ffmpeg said: …` for a log line, or nothing when it said nothing.
fn describe_tail(tail: &[String]) -> String {
    if tail.is_empty() {
        String::new()
    } else {
        format!(" — ffmpeg said: {}", tail.join(" | "))
    }
}

/// Owns the child: reaps it on natural exit, kills it on signal or once its
/// output outgrows the per-room limit. The child is dropped at the end of this
/// task, so `kill_on_drop` is the final backstop.
async fn supervise(
    mut child: Child,
    mut kill_rx: oneshot::Receiver<()>,
    stderr_tail: Option<tokio::task::JoinHandle<Vec<String>>>,
    room_dir: PathBuf,
    state: Arc<AppState>,
    room_id: String,
    generation: u64,
) {
    let max_bytes = state.streams.max_bytes;
    let mut measure = interval(USAGE_INTERVAL);
    measure.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let status = loop {
        tokio::select! {
            _ = &mut kill_rx => {
                // Explicit, awaited kill (per the lifecycle contract).
                let _ = child.kill().await;
                return;
            }
            status = child.wait() => break status,
            _ = measure.tick() => {
                if let Err(overrun) = measure_output(&room_dir, max_bytes).await {
                    let _ = child.kill().await;
                    tracing::warn!("stream {room_id}: stopped, {}", overrun.log_line(max_bytes));
                    fail(&state, &room_id, generation, Some(overrun.user_message(max_bytes))).await;
                    return;
                }
            }
        }
    };

    // The pipe closes with the child, so this finishes promptly.
    let tail = match stderr_tail {
        Some(handle) => handle.await.unwrap_or_default(),
        None => Vec::new(),
    };
    match status {
        // A clean exit on a finite source means the event playlist is now a
        // complete VOD — if the files are really there. On a full streams
        // volume ffmpeg's HLS muxer writes empty segments and an empty
        // playlist, says nothing at -loglevel warning, and still exits 0; the
        // room then sat on a frozen player with no error.
        Ok(s) if s.success() => {
            let dir = room_dir.clone();
            let verdict = tokio::task::spawn_blocking(move || check_output(&dir))
                .await
                .unwrap_or_else(|e| Err(format!("its output could not be checked ({e})")));
            if let Err(why) = verdict {
                tracing::warn!(
                    "stream {room_id}: ffmpeg exited cleanly but {why} — is the streams \
                     volume full? (raise STREAMS_TMPFS_SIZE){}",
                    describe_tail(&tail)
                );
                let reason = Overrun::DiskFull.user_message(max_bytes);
                fail(&state, &room_id, generation, Some(reason)).await;
            } else if let Err(overrun) = measure_output(&room_dir, max_bytes).await {
                // A short burst can finish between two measurements. Same
                // answer as if it had been caught, not one that depends on
                // how fast the origin was.
                tracing::warn!("stream {room_id}: discarded, {}", overrun.log_line(max_bytes));
                fail(&state, &room_id, generation, Some(overrun.user_message(max_bytes))).await;
            }
        }
        Ok(s) => {
            tracing::warn!("stream {room_id}: ffmpeg exited {s}{}", describe_tail(&tail));
            fail(&state, &room_id, generation, None).await;
        }
        Err(e) => {
            tracing::warn!("stream {room_id}: waiting on ffmpeg failed: {e}");
            fail(&state, &room_id, generation, None).await;
        }
    }
    state.streams.forget(&room_id, generation).await;
}

/// Why a running stream has to be stopped.
#[derive(Debug, PartialEq)]
enum Overrun {
    /// Its own output passed STREAM_MAX_BYTES.
    TooLarge,
    /// The shared streams volume has no room left.
    DiskFull,
}

impl Overrun {
    fn user_message(&self, max_bytes: u64) -> String {
        match self {
            Overrun::TooLarge => {
                format!("This video is too large for this server (limit {}).", human_size(max_bytes))
            }
            Overrun::DiskFull => {
                "The server's video storage is full — try again once another room has finished.".to_string()
            }
        }
    }

    fn log_line(&self, max_bytes: u64) -> String {
        match self {
            Overrun::TooLarge => {
                format!("output passed STREAM_MAX_BYTES ({})", human_size(max_bytes))
            }
            Overrun::DiskFull => {
                "the streams volume is full (raise STREAMS_TMPFS_SIZE and SERVER_MEM_LIMIT)".to_string()
            }
        }
    }
}

fn human_size(bytes: u64) -> String {
    const MIB: f64 = 1024.0 * 1024.0;
    let mib = bytes as f64 / MIB;
    if mib >= 1024.0 {
        format!("{:.1} GB", mib / 1024.0)
    } else {
        format!("{mib:.0} MB")
    }
}

/// `check_usage` on the blocking pool: an event playlist can hold thousands of
/// segments to stat.
async fn measure_output(room_dir: &Path, max_bytes: u64) -> Result<(), Overrun> {
    let dir = room_dir.to_path_buf();
    tokio::task::spawn_blocking(move || check_usage(&dir, max_bytes))
        .await
        .unwrap_or(Ok(()))
}

/// Whether a stream may keep writing. A segment that is empty although a later
/// one exists is what a full volume looks like from here: ffmpeg's HLS muxer
/// ignores the failed writes and carries on. (The newest may be empty simply
/// because nothing has been flushed to it yet.)
fn check_usage(room_dir: &Path, max_bytes: u64) -> Result<(), Overrun> {
    // Not there yet, or already wiped by a stop: nothing to judge.
    let Ok(entries) = std::fs::read_dir(room_dir) else { return Ok(()) };
    let mut total = 0u64;
    let mut empty = 0usize;
    // Compared by length first: past seg_99999 the numbers grow a digit.
    let mut newest: Option<(usize, String, u64)> = None;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else { continue };
        total += meta.len();
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with("seg_") {
            continue;
        }
        if meta.len() == 0 {
            empty += 1;
        }
        let candidate = (name.len(), name, meta.len());
        if newest.as_ref().is_none_or(|n| candidate > *n) {
            newest = Some(candidate);
        }
    }
    let newest_empty = newest.is_some_and(|(_, _, len)| len == 0);
    if total > max_bytes {
        Err(Overrun::TooLarge)
    } else if empty > usize::from(newest_empty) {
        Err(Overrun::DiskFull)
    } else {
        Ok(())
    }
}

/// Why a finished stream's output cannot be played, if it cannot: the
/// playlist must list at least one segment, and every segment it lists must
/// exist and be non-empty.
fn check_output(room_dir: &Path) -> Result<(), String> {
    let playlist = std::fs::read_to_string(room_dir.join(PLAYLIST_NAME))
        .map_err(|e| format!("its playlist is unreadable ({e})"))?;
    let mut listed = 0usize;
    for name in playlist.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with('#')) {
        listed += 1;
        // ffmpeg writes bare file names; anything else is not ours to stat.
        if name.contains(['/', '\\']) {
            continue;
        }
        match std::fs::metadata(room_dir.join(name)) {
            Ok(meta) if meta.len() > 0 => {}
            Ok(_) => return Err(format!("segment {name} is empty")),
            Err(_) => return Err(format!("segment {name} is missing")),
        }
    }
    if listed == 0 {
        return Err("its playlist lists no segments".to_string());
    }
    Ok(())
}

/// Poll for a playable playlist, then flip the room to ready. Gives up (marks
/// error) after the configured timeout, and bails early if superseded.
async fn poll_ready(
    playlist: PathBuf,
    state: Arc<AppState>,
    room_id: String,
    generation: u64,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    loop {
        if playlist_ready(&playlist).await {
            mark_ready(&state, &room_id, generation).await;
            return;
        }
        match current_generation_is(&state, &room_id, generation).await {
            Some(true) => {}
            // Room gone or a newer stream took over — stop polling.
            _ => return,
        }
        if Instant::now() >= deadline {
            // Stop it too: left running, ffmpeg went on filling the RAM disk for
            // a stream nobody was going to be shown.
            tracing::warn!("stream {room_id}: no playlist within {timeout:?}");
            fail(&state, &room_id, generation, None).await;
            return;
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// Ready once ffmpeg has written the playlist *and* listed at least one segment.
async fn playlist_ready(path: &Path) -> bool {
    match tokio::fs::read_to_string(path).await {
        Ok(body) => body.contains("#EXTINF"),
        Err(_) => false,
    }
}

async fn mark_ready(state: &AppState, room_id: &str, generation: u64) {
    let mut rooms = state.rooms.write().await;
    if let Some(room) = rooms.get_mut(room_id) {
        if room.mark_stream_ready(generation) {
            tracing::info!("stream {room_id}: ready gen={generation}");
            room.broadcast_state(None);
        }
    }
}

/// Report a stream as failed, then free what it still holds. In that order, so
/// viewers drop the player before its segments start answering 404.
async fn fail(state: &AppState, room_id: &str, generation: u64, reason: Option<String>) {
    mark_error(state, room_id, generation, reason).await;
    state.streams.discard(room_id, generation).await;
}

async fn mark_error(state: &AppState, room_id: &str, generation: u64, reason: Option<String>) {
    let mut rooms = state.rooms.write().await;
    if let Some(room) = rooms.get_mut(room_id) {
        if room.mark_stream_error(generation, reason) {
            room.broadcast_state(None);
        }
    }
}

/// `Some(true)` if the room exists and its current stream is still `generation`;
/// `Some(false)` if it exists but moved on; `None` if the room is gone.
async fn current_generation_is(state: &AppState, room_id: &str, generation: u64) -> Option<bool> {
    let rooms = state.rooms.read().await;
    let room = rooms.get(room_id)?;
    Some(room.stream_generation() == Some(generation))
}

// ---------------------------------------------------------------------------
// Source preparation (resolver call + direct-URL fast path)
// ---------------------------------------------------------------------------

/// New resolver contract (see `resolver/app.py`).
#[derive(Deserialize)]
struct ResolverResponse {
    video_url: String,
    #[serde(default)]
    audio_url: Option<String>,
    #[serde(default)]
    video_headers: HashMap<String, String>,
    #[serde(default)]
    audio_headers: HashMap<String, String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    is_live: bool,
}

/// What ffmpeg should mux, plus metadata the resolver discovered (title/live).
pub struct PreparedSource {
    pub source: StreamSource,
    pub title: Option<String>,
    pub is_live: bool,
}

/// Turn a room's media into ffmpeg inputs. Direct media URLs (HLS / known file
/// extensions) are fed straight in; generic page URLs go through the yt-dlp
/// resolver to extract separate video+audio + the headers needed to fetch them.
pub async fn prepare_source(state: &AppState, media: &Media) -> Result<PreparedSource, String> {
    // Scheme gate first, and unconditionally. `sanitize_url` already enforces
    // http(s) on the inbound WS path, but that guarantee lives in ws.rs and
    // this fn is `pub`; re-asserting it here is what stops a future caller from
    // handing ffmpeg a `file:`/`concat:` input. Note `allow_private_urls` must
    // NOT skip this: that flag is about reaching a LAN Jellyfin/NAS.
    if !is_allowed_stream_url(&media.source) {
        return Err("URL scheme is not allowed".to_string());
    }
    // SSRF gate: everything below ends with a server-side fetch of the pasted
    // URL (ffmpeg directly, or yt-dlp via the resolver), so refuse hosts that
    // resolve to private/internal addresses unless explicitly allowed.
    if !state.config.allow_private_urls && !crate::media::is_public_target(&media.source).await {
        return Err("URL host is not allowed (private/unresolvable address)".to_string());
    }

    // Direct, already-playable URL → single ffmpeg input, no resolver hop.
    if media.kind == "hls" || crate::media::is_direct_media_url(&media.source) {
        return Ok(PreparedSource {
            source: StreamSource::single(media.source.clone(), Vec::new()),
            title: None,
            is_live: media.is_live,
        });
    }

    // Generic page URL → resolver. With no resolver configured, fall back to a
    // best-effort single input (ffmpeg will most likely fail and mark error).
    let Some(base) = state.config.resolver_url.clone() else {
        return Ok(PreparedSource {
            source: StreamSource::single(media.source.clone(), Vec::new()),
            title: None,
            is_live: media.is_live,
        });
    };

    let endpoint = format!("{base}/resolve");
    let resp = state
        .http
        .get(&endpoint)
        .query(&[("url", &media.source)])
        .timeout(Duration::from_secs(25))
        .send()
        .await
        .map_err(|e| format!("resolver unavailable: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("resolver returned {}", resp.status()));
    }
    let body: ResolverResponse = resp
        .json()
        .await
        .map_err(|e| format!("bad resolver response: {e}"))?;

    let source = StreamSource {
        video_url: body.video_url,
        video_headers: into_pairs(body.video_headers),
        audio_url: body.audio_url.filter(|u| !u.is_empty()),
        audio_headers: into_pairs(body.audio_headers),
    };
    if source.video_url.is_empty() {
        return Err("resolver returned no video url".to_string());
    }

    // The gate above covered `media.source` — the page URL the user pasted.
    // These URLs are different: yt-dlp extracted them *from* that page, so they
    // are attacker-influenced and have never been checked. Without this, a
    // crafted page whose extractor yields `file:///etc/passwd` or
    // `http://watchsync-server:3000/...` hands that straight to `ffmpeg -i`.
    for url in [Some(&source.video_url), source.audio_url.as_ref()]
        .into_iter()
        .flatten()
    {
        if !is_allowed_stream_url(url) {
            return Err("resolver returned a disallowed stream url".to_string());
        }
        if !state.config.allow_private_urls && !crate::media::is_public_target(url).await {
            return Err("resolver returned a private/unresolvable stream url".to_string());
        }
    }
    Ok(PreparedSource {
        source,
        title: body.title.filter(|t| !t.trim().is_empty()),
        is_live: body.is_live,
    })
}

fn into_pairs(map: HashMap<String, String>) -> Vec<(String, String)> {
    map.into_iter().collect()
}

/// `true` if `s` holds any ASCII control character (CR/LF included).
fn has_control_chars(s: &str) -> bool {
    s.chars().any(|c| c.is_ascii_control())
}

/// `true` for a URL that is safe to hand to `ffmpeg -i`. Scheme-only check;
/// the host still has to clear `media::is_public_target`. Deliberately an
/// allow-list: ffmpeg speaks a long tail of protocols (`file:`, `concat:`,
/// `subfile:`, `pipe:`, …) that must never come from an untrusted source.
fn is_allowed_stream_url(url: &str) -> bool {
    if has_control_chars(url) || url.len() > 8192 {
        return false;
    }
    let lower = url.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ffmpeg speaks a long tail of protocols beyond http(s). Resolver output
    /// is derived from a user-pasted page, so it is untrusted input to `-i`.
    #[test]
    fn stream_url_scheme_allowlist() {
        for url in [
            "file:///etc/passwd",
            "concat:/etc/passwd|/etc/shadow",
            "subfile,,start,0,end,100,,:/etc/passwd",
            "pipe:0",
            "ftp://example.com/x.mp4",
            "data:video/mp4;base64,AAAA",
            "rtmp://example.com/live",
            "",
        ] {
            assert!(!is_allowed_stream_url(url), "{url} must be rejected");
        }
        for url in [
            "http://example.com/a.mp4",
            "https://example.com/a.m3u8?sig=abc",
            "HTTPS://EXAMPLE.COM/A.MP4",
        ] {
            assert!(is_allowed_stream_url(url), "{url} must be allowed");
        }
    }

    #[test]
    fn stream_url_rejects_control_chars_and_overlong() {
        assert!(!is_allowed_stream_url("http://example.com/a\r\nHost: evil"));
        assert!(!is_allowed_stream_url("http://example.com/a\n"));
        assert!(!is_allowed_stream_url(&format!("https://e.com/{}", "a".repeat(9000))));
    }

    /// A \r or \n in a resolver-supplied header injects extra headers into
    /// ffmpeg's outbound request, so such pairs are dropped entirely.
    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("watchsync-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    const PLAYLIST: &str = "#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\nseg_00000.ts\n#EXTINF:4.0,\nseg_00001.ts\n#EXT-X-ENDLIST\n";

    #[test]
    fn finished_output_with_real_segments_passes() {
        let dir = scratch_dir("ok");
        std::fs::write(dir.join(PLAYLIST_NAME), PLAYLIST).unwrap();
        std::fs::write(dir.join("seg_00000.ts"), b"x").unwrap();
        std::fs::write(dir.join("seg_00001.ts"), b"x").unwrap();
        assert_eq!(check_output(&dir), Ok(()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What ffmpeg leaves behind on a full volume, while exiting 0.
    #[test]
    fn empty_playlist_or_segments_fail_the_check() {
        let dir = scratch_dir("full");
        std::fs::write(dir.join(PLAYLIST_NAME), "").unwrap();
        assert!(check_output(&dir).unwrap_err().contains("no segments"));

        std::fs::write(dir.join(PLAYLIST_NAME), PLAYLIST).unwrap();
        std::fs::write(dir.join("seg_00000.ts"), b"x").unwrap();
        std::fs::write(dir.join("seg_00001.ts"), b"").unwrap();
        assert!(check_output(&dir).unwrap_err().contains("seg_00001.ts is empty"));

        std::fs::remove_file(dir.join("seg_00001.ts")).unwrap();
        assert!(check_output(&dir).unwrap_err().contains("missing"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_missing_playlist_fails_the_check() {
        let dir = scratch_dir("none");
        assert!(check_output(&dir).unwrap_err().contains("unreadable"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn logged_ffmpeg_output_keeps_only_the_host_of_urls() {
        assert_eq!(
            redact_urls(
                "https://cdn.example.com/v/abc.mp4?sig=SECRET&exp=1: Server returned 403 Forbidden"
            ),
            "https://cdn.example.com/…: Server returned 403 Forbidden"
        );
        assert_eq!(
            redact_urls("Opening 'http://a.example/x.ts' and https://b.example/y.m3u8 failed"),
            "Opening 'http://a.example/…' and https://b.example/… failed"
        );
        assert_eq!(redact_urls("[https @ 0x5b] HTTP error 403 Forbidden"), "[https @ 0x5b] HTTP error 403 Forbidden");
        assert_eq!(redact_urls("bad https://[oops"), "bad <url>");
    }

    #[test]
    fn control_chars_detected_in_header_pairs() {
        assert!(has_control_chars("evil\r\nX-Injected: 1"));
        assert!(has_control_chars("line\nbreak"));
        assert!(has_control_chars("tab\there"));
        assert!(!has_control_chars("Mozilla/5.0 (X11; Linux x86_64)"));
        assert!(!has_control_chars("https://www.youtube.com/"));
    }

    /// Regression: `-fs` was meant to be this limit, and ffmpeg ignores it for
    /// HLS output, so nothing bounded a room's stream.
    #[test]
    fn output_past_the_limit_is_too_large() {
        let dir = scratch_dir("limit");
        assert_eq!(check_usage(&dir, 10), Ok(()), "nothing written yet");
        std::fs::write(dir.join("seg_00000.ts"), [0u8; 6]).unwrap();
        assert_eq!(check_usage(&dir, 10), Ok(()));
        std::fs::write(dir.join("seg_00001.ts"), [0u8; 6]).unwrap();
        assert_eq!(check_usage(&dir, 10), Err(Overrun::TooLarge));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(check_usage(&dir, 10), Ok(()), "already wiped");
    }

    #[test]
    fn an_empty_segment_behind_the_newest_means_a_full_disk() {
        let dir = scratch_dir("enospc");
        std::fs::write(dir.join("seg_99998.ts"), b"x").unwrap();
        std::fs::write(dir.join("seg_99999.ts"), b"").unwrap();
        assert_eq!(check_usage(&dir, 100), Ok(()), "the newest is just not flushed yet");
        std::fs::write(dir.join("seg_100000.ts"), b"").unwrap();
        assert_eq!(check_usage(&dir, 100), Err(Overrun::DiskFull));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_limit_is_named_in_the_error() {
        assert_eq!(
            Overrun::TooLarge.user_message(1536 * 1024 * 1024),
            "This video is too large for this server (limit 1.5 GB)."
        );
        assert_eq!(human_size(20 * 1024 * 1024), "20 MB");
    }

    /// Regression: the whitelist named `file`, which let a remote playlist read
    /// media files off this container. It also has to cover every input.
    #[test]
    fn no_input_may_read_local_files() {
        let manager = StreamManager::new(PathBuf::from("/tmp"), 4, "192k".into(), 30, 1, 1, None);
        let source = StreamSource {
            video_url: "https://a.example/v.m3u8".into(),
            video_headers: Vec::new(),
            audio_url: Some("https://a.example/a.m3u8".into()),
            audio_headers: Vec::new(),
        };
        let cmd = manager.build_command(Path::new("/tmp"), 0.0, &source, false);
        let args: Vec<_> = cmd.as_std().get_args().map(|a| a.to_str().unwrap()).collect();
        let mut allowed = None;
        let mut inputs = 0;
        for pair in args.windows(2) {
            match pair[0] {
                "-protocol_whitelist" => allowed = Some(pair[1]),
                "-i" => {
                    let list = allowed.take().expect("each input has its own whitelist");
                    assert!(!list.split(',').any(|p| p == "file"), "{list}");
                    inputs += 1;
                }
                _ => {}
            }
        }
        assert_eq!(inputs, 2);
    }

    #[test]
    fn ffmpeg_goes_through_the_egress_guard() {
        let guard: SocketAddr = "127.0.0.1:4567".parse().unwrap();
        let source = StreamSource::single("https://a.example/v.m3u8".into(), Vec::new());
        let env = |egress| {
            let m = StreamManager::new(PathBuf::from("/tmp"), 4, "192k".into(), 30, 1, 1, egress);
            let cmd = m.build_command(Path::new("/tmp"), 0.0, &source, false);
            let vars: HashMap<_, _> = cmd
                .as_std()
                .get_envs()
                .map(|(k, v)| (k.to_str().unwrap().to_string(), v.map(|v| v.to_str().unwrap().to_string())))
                .collect();
            vars
        };
        let guarded = env(Some(guard));
        assert_eq!(guarded["http_proxy"].as_deref(), Some("http://127.0.0.1:4567"));
        assert_eq!(guarded["no_proxy"], None, "explicitly removed");
        assert!(env(None).is_empty());
    }

    /// The reaper lets go of the rooms lock before freeing files; whoever comes
    /// back in that moment must not lose their new stream to it.
    #[tokio::test]
    async fn release_leaves_a_newer_stream_alone() {
        let root = scratch_dir("release");
        let m = StreamManager::new(root.clone(), 4, "192k".into(), 30, 1, 1, None);
        std::fs::create_dir_all(root.join("room")).unwrap();
        let (tx, mut rx) = oneshot::channel();
        m.sessions.lock().await.insert("room".into(), Session { generation: 2, kill: Some(tx) });

        m.release("room", 1).await;
        assert!(root.join("room").exists() && rx.try_recv().is_err());
        m.release("room", 2).await;
        assert!(!root.join("room").exists() && rx.try_recv().is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }
}
