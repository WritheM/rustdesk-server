# WritheM build of rustdesk-server

This fork of [rustdesk/rustdesk-server](https://github.com/rustdesk/rustdesk-server) carries one change: **RustDesk clients can register over the WebSocket port**, so a client in WebSocket mode (`allow-websocket=Y`, "Use WebSocket") shows online and can receive connections.

## Why

Upstream hbbs accepts key registration (`RegisterPk`) only over UDP. Over TCP/WebSocket it answers `NOT_SUPPORT` and closes the connection. The client logs `unknown RegisterPkResponse` and stays on "Connecting to the RustDesk network…".

WritheM clients use WebSocket only, through `https://r.writhem.com/ws/id` and `/ws/relay`. Without this change they can connect out but nobody can connect to them.

## What changed

- **`src/rendezvous_server/ws_peer.rs`** (new):
  - A `RegisterPk` on a WebSocket connection runs the same checks as the UDP path.
  - The connection is then kept as that peer's channel.
  - Messages hbbs would send the peer over UDP go down the WebSocket instead: punch hole, relay request, and local-address fetch.
  - hbbs sends an empty frame every 15 s. The client echoes it, and each echo keeps the peer online.
- **`src/rendezvous_server.rs`**: three small hooks, all marked `WritheM`:
  - the module declaration;
  - routing in the message loop;
  - the WebSocket read loop.
- **`.github/workflows/writhem.yaml`**: builds `hbbs`/`hbbr` (amd64, musl) and pushes `ghcr.io/writhem/rustdesk-server`.

UDP and plain-TCP behaviour is unchanged.

## Updating from upstream

The RustDesk portal (r.writhem.com, admin → Server) has an **Update server** button. It:

1. syncs `master` with upstream through GitHub's sync-fork API;
2. starts `writhem-image`;
3. reports the published tags.

If upstream changes the same lines, the sync stops with a conflict. Merge `upstream/master` by hand and keep the three hooks.

Deploy: delete and re-apply `S:\src\helm\rustdesk\rustdesk.yaml`. hbbs and hbbr use the moving `writhem` tag with `imagePullPolicy: Always`. Each build also gets a pinned tag such as `1.1.17-wm.3` for rollback.
