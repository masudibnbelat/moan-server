# Moan relay — Rust + Axum

The relay server for the Moan app's Third Eye (Screen Share + Camera Live
video call, 1-to-1). A faithful port of the Node.js relay
`calnyx-camera-share/deliveries/04-relay/server.js` — same protocol,
same error strings, same viewer page (rebranded to "Moan Screen Stream").
It carries no video of its own; it only passes JPEG frames between
phones and viewers.

## Run on a PC

Needs Rust (stable) — install from https://rustup.rs if needed.

```sh
cargo run            # debug build, listens on :10000
cargo run --release  # release build
PORT=8080 cargo run  # another port
```

First build writes `Cargo.lock` — commit it, it is the true exact
pin of every dependency (the versions in `Cargo.toml` pin each
crate to its requested series).

Check it is up:

```sh
curl http://localhost:10000/health   # -> ok
```

Open http://localhost:10000/ in a browser for the viewer page.

## Point the app at it

In the Moan app, Third Eye settings → relay URL = the base URL of
this server, e.g. `https://moan-relay.onrender.com` (no `/stream`,
no trailing slash). The app derives everything else itself:

- WebSocket: `wss://<host>/stream` (or `ws://` for plain `http://`)
- Share link: `https://<host>/?room=ABC123#pw=<password>`

For local testing on the same Wi-Fi, use `http://<your-PC-IP>:10000`.

## Deploy on Render (free)

1. Push this folder to a GitHub repo.
2. Render dashboard → **New → Blueprint** → pick the repo.
   (`render.yaml` creates one free Web Service from the Dockerfile.
   Render injects `PORT` itself; `/health` is the health check.)
3. Or manually: **New → Web Service**, runtime **Docker**, plan **Free**,
   build from this repo.

Free-tier note (same as the Node relay): Render sleeps the service
after ~15 min idle, so the first connection after a sleep takes
~30–60 s to wake. While a stream is live it stays awake. The app
already retries connects for this reason.

## Protocol (summary — see `src/main.rs` for the exact contract)

- `GET /health` → plain text `ok`
- `GET /` (and any other path) → viewer HTML page
- `GET /stream` → WebSocket

Messages (JSON, exact field names):

| Direction | Message |
|---|---|
| Host → | `{"type":"create","password":"..."}` (screen) or `{"type":"create","mode":"camera","password":"..."}` |
| Server → | `{"type":"created","room":"ABC123","mode":"screen"\|"camera","role":"host"}` |
| Viewer → | `{"type":"join","room":"ABC123","password":"..."}` |
| Server → | `{"type":"joined","room":"ABC123","mode":"screen"\|"camera"}` or `{"type":"error","message":"..."}` |
| Camera viewer → | `{"type":"join-publish","room":"ABC123","password":"..."}` |
| Server → | `{"type":"joined","room":"ABC123","mode":"camera","role":"viewer"}`, host gets `{"type":"peer-joined","role":"viewer"}` |
| Server → | `{"type":"peer-left","role":"viewer"}` (host, when the camera viewer leaves), `{"type":"viewers","count":N}`, `{"type":"ended","message":"Stream ended."}` (viewers + camera viewer, when the host stops) |

Binary JPEG frames route by sender role + room mode: screen
broadcaster → passive viewers; camera host → viewer publisher +
passive viewers; camera viewer → host only. Passive viewers never
send frames.

Rules: password min 2 chars (screen) / 4 (camera) on create;
password checked before the room-full check on `join-publish`;
camera room max 2 publishers; a socket that already has a role gets
"Already connected to this room." on a second create/join; room code
is 6 chars from `ABCDEFGHJKMNPQRSTUVWXYZ23456789`; passwords are
never logged.

## Honest note

This was written on a machine with **no cargo/rustc**, so it has
**not been compiled or run**. Before deploying, run `cargo build`
on a PC and fix anything the compiler flags. The Axum 0.7 API
used (`Router`, `WebSocketUpgrade::on_upgrade`, `Message::Binary`,
`State`, `axum::serve`) is the pinned 0.7.5 surface; one judgement
call to know about: `futures-util` was added as a sixth dependency
because polling the split socket needs `StreamExt::next()` and
sending needs `SinkExt::send()` — it is already a transitive
dependency of axum, so it adds no new code to the build.
# moan-server
