// Moan Screen Stream + Camera Live relay — Rust + Axum.
//
// A faithful port of calnyx-camera-share/deliveries/04-relay/server.js
// (Node + ws). It carries NO video of its own — it only passes JPEG
// frames between phones and viewers:
//
//   Phone  --wss-->  this server  --wss-->  any browser, anywhere
//   Phone  --wss-->  this server  --wss-->  the other phone (Camera Live)
//
// MODES — one room is either a screen stream or a Camera Live room:
//   * screen (default): 1 broadcaster (the phone) + any number of
//     passive viewers (browsers).
//   * camera (Camera Live, 1-to-1): max 2 publishers in the room —
//     the host (broadcaster) + 1 viewer who also publishes their
//     own camera. A 3rd publisher is rejected with "Room full."
//     Forwarding is strictly paired: the viewer receives ONLY host
//     frames, the host receives ONLY viewer frames. Passive browser
//     viewers of a camera room receive host frames only, never the
//     viewer's camera. Camera frames are the same raw JPEG binary
//     as screen frames; "camera" is a property of the room (the
//     "mode" field), not a per-frame header.
//
// Protocol (must match ScreenStreamService.kt / CameraLiveService.kt
// and the viewer page — field names and error strings are exact,
// the app matches on them):
//   Host   -> {"type":"create","password":"..."}                  (screen)
//   Host   -> {"type":"create","mode":"camera","password":"..."}   (camera, password min 4)
//   Server -> {"type":"created","room":"ABC123","mode":"screen"|"camera","role":"host"}
//   Viewer -> {"type":"join","room":"ABC123","password":"..."}    (passive watch)
//   Server -> {"type":"joined","room":"ABC123","mode":"screen"|"camera"}
//           | {"type":"error","message": <one of the strings below>}
//   Camera viewer (publishes own camera):
//          -> {"type":"join-publish","room":"ABC123","password":"..."}
//   Server -> {"type":"joined","room":"ABC123","mode":"camera","role":"viewer"}
//   Server -> {"type":"peer-joined","role":"viewer"}  (to the host, when the viewer joins)
//           | {"type":"peer-left","role":"viewer"}     (to the host, when the viewer leaves)
//           | {"type":"viewers","count":0|1}           (to the host: 1 while the viewer is in)
//   Server -> {"type":"ended"}               (to viewers + camera viewer, when host stops)
//   Phone  -> binary JPEG frame               (screen: to passive viewers;
//                                              camera host: to viewer + passive viewers;
//                                              camera viewer: to host ONLY)
//
// Error strings — each is distinct, so the app can show the right
// message without guessing. Do NOT reword them.
//   "Password must be at least 2 characters."   (screen create)
//   "Password must be at least 4 characters."   (camera create)
//   "Room not found. Check the code."           (join / join-publish, bad code)
//   "Wrong password."                           (join / join-publish, bad password)
//   "Room full. This Camera Live room already has a viewer."
//                                               (join-publish, 2 publishers already)
//   "Room is a screen stream, not Camera Live." (join-publish on a screen room)
//   "Already connected to this room."           (same socket tries to join twice)
//
// Password is enforced on the server on every WebSocket connect:
// length on "create", equality on "join" / "join-publish". The
// #pw= fragment in the share link is client-side only — it is never
// sent to the server in the URL, the client sends it in the JSON
// join message. The server never logs passwords.
//
// Deploy: Render free Web Service, Docker (see Dockerfile and
// render.yaml). Render sets PORT itself. The share link is then
// https://<your-app>.onrender.com/?room=ABC123
// Free-tier note: Render sleeps the service after ~15 min idle,
// so the first connection after a sleep takes ~30-60 s to wake.
// While a stream is live it stays awake.
//
// NOTE: there is no cargo/rustc on the machine this was written on,
// so this was NOT compiled or run here. Run `cargo build` on a PC
// first — see README.md.

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::StatusCode,
    response::Html,
    routing::get,
    Router,
};
use futures_util::{sink::SinkExt, stream::StreamExt};
use rand::Rng;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    env,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::{mpsc, Mutex};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

// Room code: 6 chars, no confusing 0/O/1/I (same as server.js).
// 31 chars, not 32: the alphabet has no L (23 letters + 8
// digits) — server.js has the same 31-char string, it just
// never notices because JS uses .length.
const CODE_CHARS: &[u8; 31] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";

// Distinct error strings (see header). The app matches on these.
const ERR_PASSWORD_SHORT_SCREEN: &str = "Password must be at least 2 characters.";
const ERR_PASSWORD_SHORT_CAMERA: &str = "Password must be at least 4 characters.";
const ERR_ROOM_NOT_FOUND: &str = "Room not found. Check the code.";
const ERR_WRONG_PASSWORD: &str = "Wrong password.";
const ERR_ROOM_FULL: &str = "Room full. This Camera Live room already has a viewer.";
const ERR_NOT_CAMERA_ROOM: &str = "Room is a screen stream, not Camera Live.";
const ERR_ALREADY_CONNECTED: &str = "Already connected to this room.";

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

// One outgoing channel per socket. Anything the server must send to
// a socket goes through its `Tx`; a forwarder task writes the
// channel to the socket. `UnboundedSender::send` never blocks, so
// sending while holding the rooms lock cannot deadlock — this is
// what lets the whole relay stay single-locked like Node's
// single-threaded event loop.
type Tx = mpsc::UnboundedSender<Message>;
type ClientId = u64;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Screen,
    Camera,
}

impl Mode {
    fn as_str(&self) -> &'static str {
        match self {
            Mode::Screen => "screen",
            Mode::Camera => "camera",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Broadcaster,
    Viewer,
    ViewerPublisher,
}

// code -> Room. Mirrors the `rooms` Map in server.js:
//   mode: "screen" | "camera"
//   broadcaster: the host phone (screen phone, or camera host)
//   viewer_publisher: the one Camera Live viewer who also publishes
//     (camera rooms only, None until they join)
//   viewers: passive browser watchers (screen: any number;
//     camera: host frames only, never counted as a publisher)
struct Room {
    password: String,
    mode: Mode,
    broadcaster: Option<(ClientId, Tx)>,
    viewer_publisher: Option<(ClientId, Tx)>,
    viewers: HashMap<ClientId, Tx>,
}

struct AppState {
    rooms: Mutex<HashMap<String, Room>>,
    next_id: AtomicU64,
}

// ---------------------------------------------------------------------------
// Small helpers (mirrors of the server.js helpers)
// ---------------------------------------------------------------------------

fn send_json(tx: &Tx, value: Value) {
    // Fails only if the peer is gone — same as server.js's
    // readyState check, so failures are silently ignored.
    let _ = tx.send(Message::Text(value.to_string()));
}

fn send_error(tx: &Tx, message: &str) {
    send_json(tx, json!({ "type": "error", "message": message }));
}

fn gen_code() -> String {
    let mut rng = rand::thread_rng();
    (0..6)
        .map(|_| CODE_CHARS[rng.gen_range(0..CODE_CHARS.len())] as char)
        .collect()
}

fn publisher_count(room: &Room) -> usize {
    room.broadcaster.is_some() as usize + room.viewer_publisher.is_some() as usize
}

// Passive viewers whose channel is still open — the Rust
// equivalent of server.js's `v.readyState === 1` check. A viewer
// whose socket died but whose disconnect cleanup has not run yet
// is not counted.
fn live_viewer_count(room: &Room) -> usize {
    room.viewers.values().filter(|tx| !tx.is_closed()).count()
}

// Screen rooms only: tell the phone how many passive viewers are in.
fn notify_viewers(room: &Room) {
    if room.mode != Mode::Screen {
        return;
    }
    if let Some((_, host)) = &room.broadcaster {
        send_json(
            host,
            json!({ "type": "viewers", "count": live_viewer_count(room) }),
        );
    }
}

// Camera Live: the host's "viewers" count is peer presence — 1 while
// the viewer publisher is in, 0 while the host is alone. Passive
// browser watchers are not counted here.
fn notify_camera_peer(room: &Room) {
    if let Some((_, host)) = &room.broadcaster {
        send_json(
            host,
            json!({
                "type": "viewers",
                "count": if room.viewer_publisher.is_some() { 1 } else { 0 },
            }),
        );
    }
}

// Host stopped: the room is gone, viewers and the camera viewer
// see "ended". (If the viewer leaves, the room stays live — see
// handle_disconnect, which only notifies the host.)
fn end_room(rooms: &mut HashMap<String, Room>, code: &str) {
    if let Some(room) = rooms.remove(code) {
        let ended = json!({ "type": "ended", "message": "Stream ended." });
        for (_, tx) in room.viewers {
            send_json(&tx, ended.clone());
        }
        if let Some((_, vp)) = room.viewer_publisher {
            send_json(&vp, ended);
        }
    }
}

// ---------------------------------------------------------------------------
// HTTP routes
// ---------------------------------------------------------------------------

async fn health() -> (StatusCode, &'static str) {
    (StatusCode::OK, "ok")
}

async fn viewer_page() -> Html<&'static str> {
    Html(VIEWER_HTML)
}

// WebSocketUpgrade MUST be the last handler argument in axum
// (it consumes the request) — with it first the handler does
// not implement Handler at all.
async fn ws_handler(
    State(state): State<Arc<AppState>>,
    ws: WebSocketUpgrade,
) -> impl axum::response::IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

#[tokio::main]
async fn main() {
    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(10000);

    let state = Arc::new(AppState {
        rooms: Mutex::new(HashMap::new()),
        next_id: AtomicU64::new(1),
    });

    let app = Router::new()
        .route("/health", get(health))
        // Viewer page: / , /?room=ABC123 , /watch/ABC123 — server.js
        // serves the page for every path except /health, so the
        // wildcard below does the same here (static routes win
        // over the wildcard in matchit, so /health and /stream
        // still route first).
        .route("/", get(viewer_page))
        .route("/stream", get(ws_handler))
        .route("/*path", get(viewer_page))
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("Moan Screen Stream + Camera Live relay listening on {port}");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind");
    axum::serve(listener, app).await.expect("server error");
}


// ---------------------------------------------------------------------------
// WebSocket handling — the port of `wss.on("connection", ...)`
// ---------------------------------------------------------------------------

async fn handle_socket(socket: WebSocket, state: Arc<AppState>) {
    let id = state.next_id.fetch_add(1, Ordering::Relaxed);

    // Split the socket: one task forwards everything this
    // connection must send, the handler task below reads what it
    // sends us. (Axum 0.7 pattern — see the axum websocket example.)
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_tx.send(msg).await.is_err() {
                break;
            }
        }
        // Channel drained (handler dropped its `tx`) or the socket
        // died: send the closing frame and stop.
        let _ = ws_tx.close().await;
    });

    // server.js: ws._role = null, ws._room = null.
    let mut role: Option<Role> = None;
    let mut room_code: Option<String> = None;

    while let Some(result) = ws_rx.next().await {
        let msg = match result {
            Ok(m) => m,
            Err(_) => break,
        };
        match msg {
            Message::Text(text) => {
                // Returns true when the socket must close
                // (short password on create — see handle_text).
                if handle_text(&state, id, &tx, &mut role, &mut room_code, &text).await
                {
                    let _ = tx.send(Message::Close(None));
                    break;
                }
            }
            Message::Binary(bytes) => {
                handle_binary(&state, &role, &room_code, bytes).await;
            }
            // The Android clients ping every 20 s (OkHttp
            // pingInterval) and fail the socket if no pong comes
            // back, so answer every ping. (If axum already
            // answers pings itself, this branch simply never
            // fires — or the client gets a harmless second pong.)
            Message::Ping(data) => {
                let _ = tx.send(Message::Pong(data));
            }
            Message::Pong(_) => {}
            Message::Close(_) => break,
        }
    }

    // Disconnect — the port of ws.on("close") in server.js.
    handle_disconnect(&state, id, role, room_code).await;
    // Dropping `tx` here ends the forwarder task once its queue drains.
}

// Binary = a JPEG frame from a publisher. Routing is by sender
// role + room mode — never broadcast to everyone:
//   screen broadcaster -> passive viewers only
//   camera host        -> viewer publisher + passive viewers (host frames)
//   camera viewer      -> host ONLY (viewer frames)
// Passive viewers never send frames; anything else is dropped.
async fn handle_binary(
    state: &Arc<AppState>,
    role: &Option<Role>,
    room_code: &Option<String>,
    bytes: Vec<u8>,
) {
    let (Some(code), Some(role)) = (room_code.as_ref(), role) else {
        return;
    };
    let rooms = state.rooms.lock().await;
    let Some(room) = rooms.get(code) else {
        return;
    };
    match role {
        Role::Broadcaster => {
            if let Some((_, vp)) = &room.viewer_publisher {
                let _ = vp.send(Message::Binary(bytes.clone()));
            }
            for (_, v) in room.viewers.iter() {
                let _ = v.send(Message::Binary(bytes.clone()));
            }
        }
        Role::ViewerPublisher => {
            if let Some((_, host)) = &room.broadcaster {
                let _ = host.send(Message::Binary(bytes));
            }
        }
        Role::Viewer => {
            // Passive viewers never send frames — drop.
        }
    }
}

// JSON messages. Parsed as serde_json::Value (not a struct) on
// purpose: server.js reads fields with `typeof x === "string"`
// guards, so a non-string password/room is treated as "" rather
// than rejecting the whole message — this does exactly that.
//
// Returns true when the socket must be closed after this message
// (server.js closes the socket after the short-password error
// on create, and only there).
async fn handle_text(
    state: &Arc<AppState>,
    id: ClientId,
    tx: &Tx,
    role: &mut Option<Role>,
    room_code: &mut Option<String>,
    text: &str,
) -> bool {
    let msg: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) => return false, // unparseable: ignore, like server.js
    };
    let msg_type = msg.get("type").and_then(|t| t.as_str()).unwrap_or("");
    // Non-string fields read as "" — same as server.js's typeof guards.
    let field = |name: &str| -> &str {
        msg.get(name).and_then(|v| v.as_str()).unwrap_or("")
    };

    match msg_type {
        "create" => {
            // Phone starts a stream. Password is mandatory: min 2
            // chars for screen, min 4 for Camera Live.
            if role.is_some() {
                send_error(tx, ERR_ALREADY_CONNECTED);
                return false;
            }
            let mode = if field("mode") == "camera" {
                Mode::Camera
            } else {
                Mode::Screen
            };
            let min_pw = if mode == Mode::Camera { 4 } else { 2 };
            let pw = field("password");
            // Node's String.length counts UTF-16 code units, so
            // count those here too — byte length would differ for
            // non-ASCII passwords.
            if pw.encode_utf16().count() < min_pw {
                send_error(
                    tx,
                    if mode == Mode::Camera {
                        ERR_PASSWORD_SHORT_CAMERA
                    } else {
                        ERR_PASSWORD_SHORT_SCREEN
                    },
                );
                return true; // server.js closes the socket here
            }
            let mut rooms = state.rooms.lock().await;
            let mut code = gen_code();
            while rooms.contains_key(&code) {
                code = gen_code();
            }
            rooms.insert(
                code.clone(),
                Room {
                    password: pw.to_string(),
                    mode,
                    broadcaster: Some((id, tx.clone())),
                    viewer_publisher: None,
                    viewers: HashMap::new(),
                },
            );
            *role = Some(Role::Broadcaster);
            *room_code = Some(code.clone());
            send_json(
                tx,
                json!({ "type": "created", "room": code, "mode": mode.as_str(), "role": "host" }),
            );
            false
        }
        "join" => {
            // Passive watch (browser). Works for both modes; a camera
            // room's passive viewers receive host frames only.
            if role.is_some() {
                send_error(tx, ERR_ALREADY_CONNECTED);
                return false;
            }
            let code = field("room").trim().to_uppercase();
            let mut rooms = state.rooms.lock().await;
            let Some(room) = rooms.get_mut(&code) else {
                send_error(tx, ERR_ROOM_NOT_FOUND);
                return false;
            };
            if field("password") != room.password {
                send_error(tx, ERR_WRONG_PASSWORD);
                return false;
            }
            let mode_str = room.mode.as_str();
            room.viewers.insert(id, tx.clone());
            *role = Some(Role::Viewer);
            *room_code = Some(code.clone());
            send_json(tx, json!({ "type": "joined", "room": code, "mode": mode_str }));
            // Screen only: the phone's viewer count is the passive
            // count. Camera: the host's count is peer presence
            // (viewer publisher), handled by notify_camera_peer,
            // not here.
            notify_viewers(room);
            false
        }
        "join-publish" => {
            // Camera Live viewer who also publishes their own camera.
            // Password is checked BEFORE the room-full check, so a
            // wrong password never leaks whether the room is full.
            if role.is_some() {
                send_error(tx, ERR_ALREADY_CONNECTED);
                return false;
            }
            let code = field("room").trim().to_uppercase();
            let mut rooms = state.rooms.lock().await;
            let Some(room) = rooms.get_mut(&code) else {
                send_error(tx, ERR_ROOM_NOT_FOUND);
                return false;
            };
            if field("password") != room.password {
                send_error(tx, ERR_WRONG_PASSWORD);
                return false;
            }
            if room.mode != Mode::Camera {
                send_error(tx, ERR_NOT_CAMERA_ROOM);
                return false;
            }
            // 1-to-1 rule: host + 1 viewer publisher is already 2 publishers.
            if room.viewer_publisher.is_some() || publisher_count(room) >= 2 {
                send_error(tx, ERR_ROOM_FULL);
                return false;
            }
            room.viewer_publisher = Some((id, tx.clone()));
            *role = Some(Role::ViewerPublisher);
            *room_code = Some(code.clone());
            send_json(
                tx,
                json!({ "type": "joined", "room": code, "mode": "camera", "role": "viewer" }),
            );
            if let Some((_, host)) = &room.broadcaster {
                send_json(host, json!({ "type": "peer-joined", "role": "viewer" }));
            }
            notify_camera_peer(room);
            false
        }
        // Unknown type: ignore, like server.js (no branch matches).
        _ => false,
    }
}

async fn handle_disconnect(
    state: &Arc<AppState>,
    id: ClientId,
    role: Option<Role>,
    room_code: Option<String>,
) {
    let (Some(code), Some(role)) = (room_code, role) else {
        return;
    };
    let mut rooms = state.rooms.lock().await;
    match role {
        Role::Broadcaster => {
            // Host / phone stopped: the room is gone, viewers and
            // the camera viewer see "ended".
            end_room(&mut rooms, &code);
        }
        Role::ViewerPublisher => {
            // Camera viewer left: the host keeps streaming, only
            // its peer is gone. The room stays live for a later viewer.
            if let Some(room) = rooms.get_mut(&code) {
                room.viewer_publisher = None;
                if let Some((_, host)) = &room.broadcaster {
                    send_json(host, json!({ "type": "peer-left", "role": "viewer" }));
                }
                notify_camera_peer(room);
            }
        }
        Role::Viewer => {
            if let Some(room) = rooms.get_mut(&code) {
                room.viewers.remove(&id);
                if room.mode == Mode::Screen {
                    notify_viewers(room);
                }
            }
        }
    }
}


// ---------------------------------------------------------------------------
// Viewer page — verbatim from server.js, except the title/heading
// say "Moan Screen Stream" instead of "CalNyx Screen Stream".
// Same behaviour: room code + password prefill from the URL,
// auto-join when both are present, Watch button, binary JPEG
// frames shown as blob URLs.
// ---------------------------------------------------------------------------

const VIEWER_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Moan Screen Stream</title>
<style>
  * { box-sizing: border-box; }
  body { margin: 0; background: #111; color: #f5f5f5; font-family: sans-serif; min-height: 100vh; display: flex; align-items: center; justify-content: center; }
  .card { width: min(92vw, 420px); background: #1f1f1f; border: 1px solid #434343; border-radius: 16px; padding: 24px; text-align: center; }
  h1 { font-size: 20px; margin: 0 0 4px; }
  p { color: #c7c7c7; font-size: 14px; margin: 0 0 16px; }
  input { width: 100%; padding: 12px 14px; margin-bottom: 12px; border-radius: 10px; border: 1px solid #434343; background: #333; color: #f5f5f5; font-size: 16px; }
  button { width: 100%; padding: 13px; border: 0; border-radius: 10px; background: #f5f5f5; color: #111; font-size: 16px; font-weight: bold; cursor: pointer; }
  button:disabled { opacity: 0.5; cursor: default; }
  #status { margin-top: 12px; font-size: 13px; color: #c7c7c7; min-height: 18px; }
  #screen { display: none; position: fixed; inset: 0; background: #000; }
  #screen img { width: 100%; height: 100%; object-fit: contain; }
  #screen .bar { position: fixed; left: 0; right: 0; bottom: 0; padding: 10px; text-align: center; font-size: 13px; color: #c7c7c7; background: rgba(0,0,0,0.6); }
</style>
</head>
<body>
<div class="card" id="joinCard">
  <h1>Moan Screen Stream</h1>
  <p>Enter the room code and password to watch this stream.</p>
  <input id="room" placeholder="Room code (ABC123)" maxlength="6" autocomplete="off">
  <input id="pw" type="password" placeholder="Password" autocomplete="off">
  <button id="watchBtn">Watch</button>
  <div id="status"></div>
</div>
<div id="screen">
  <img id="img" alt="">
  <div class="bar" id="bar">Live</div>
</div>
<script>
  var params = new URLSearchParams(location.search);
  var roomInput = document.getElementById('room');
  var pwInput = document.getElementById('pw');
  var statusEl = document.getElementById('status');
  var btn = document.getElementById('watchBtn');
  var room = (params.get('room') || '').toUpperCase();
  if (room) roomInput.value = room;
  // Password passed as #pw=... (fragment: never sent to the server).
  var hash = new URLSearchParams(location.hash.slice(1));
  var fragPw = hash.get('pw') || '';
  if (fragPw) pwInput.value = fragPw;
  var ws = null;
  var lastUrl = null;
  function setStatus(t) { statusEl.textContent = t; }
  function connect() {
    var code = roomInput.value.trim().toUpperCase();
    var pw = pwInput.value;
    if (code.length !== 6) { setStatus('Enter the 6-letter room code.'); return; }
    if (pw.length < 2) { setStatus('Enter the password (at least 2 characters).'); return; }
    btn.disabled = true;
    setStatus('Connecting...');
    var proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(proto + '//' + location.host + '/stream');
    ws.binaryType = 'arraybuffer';
    ws.onopen = function() {
      ws.send(JSON.stringify({ type: 'join', room: code, password: pw }));
    };
    ws.onmessage = function(ev) {
      if (typeof ev.data === 'string') {
        var msg;
        try { msg = JSON.parse(ev.data); } catch (e) { return; }
        if (msg.type === 'joined') {
          document.getElementById('joinCard').style.display = 'none';
          document.getElementById('screen').style.display = 'block';
          // Same page shows JPEG frames for screen and camera rooms;
          // only the label differs.
          document.getElementById('bar').textContent =
            msg.mode === 'camera' ? 'Live - camera - room ' + code : 'Live - room ' + code;
        } else if (msg.type === 'error') {
          btn.disabled = false;
          setStatus(msg.message || 'Could not join.');
          try { ws.close(); } catch (e) {}
        } else if (msg.type === 'ended') {
          document.getElementById('bar').textContent = msg.message || 'Stream ended.';
          setTimeout(function() { location.reload(); }, 3000);
        }
        return;
      }
      // Binary JPEG frame — same format for screen and camera.
      var blob = new Blob([ev.data], { type: 'image/jpeg' });
      var url = URL.createObjectURL(blob);
      var img = document.getElementById('img');
      img.src = url;
      if (lastUrl) URL.revokeObjectURL(lastUrl);
      lastUrl = url;
    };
    ws.onclose = function() {
      var bar = document.getElementById('bar');
      if (document.getElementById('screen').style.display === 'block') {
        bar.textContent = 'Disconnected. Reload to try again.';
      } else {
        btn.disabled = false;
        setStatus('Connection failed. Try again.');
      }
    };
    ws.onerror = function() { btn.disabled = false; setStatus('Connection failed. Try again.'); };
  }
  btn.addEventListener('click', connect);
  pwInput.addEventListener('keydown', function(e) { if (e.key === 'Enter') connect(); });
  // Auto-join when both room and password are already in the link.
  if (room && fragPw) connect();
</script>
</body>
</html>"##;
