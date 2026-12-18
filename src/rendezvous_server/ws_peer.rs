//! WritheM: registration over the WebSocket port.
//!
//! Upstream hbbs only accepts `RegisterPk` over UDP and answers it with `NOT_SUPPORT` on
//! TCP/WebSocket, so a client in WebSocket mode ("Use WebSocket", `allow-websocket=Y`) can make
//! outgoing connections but can never register and never shows online.
//!
//! This module lets a WebSocket connection register a peer and then keeps that connection open
//! as the peer's channel: messages hbbs would have sent the peer over UDP (punch hole, relay and
//! local-address requests) go down the WebSocket instead. hbbs sends an empty frame every
//! `WS_HEARTBEAT_SECS`; the client answers with an empty frame, which keeps it online.
//!
//! Only the WebSocket listener uses this. UDP and plain TCP behave exactly as upstream.

use super::*;
use std::sync::atomic::AtomicU64;

/// How often hbbs sends a heartbeat on a registered connection. Each answer refreshes the
/// peer's registration, which expires after `REG_TIMEOUT` (30 s), so this must stay well below it.
const WS_HEARTBEAT_SECS: u64 = 15;
/// Sent to the client in `RegisterPkResponse.keep_alive` (seconds): the client drops the
/// connection when it hears nothing for 1.5 times this.
const WS_KEEP_ALIVE_SECS: i32 = 60;

struct WsPeer {
    id: String,
    conn: u64,
    tx: mpsc::UnboundedSender<Bytes>,
}

/// Peers registered over WebSocket, by the address hbbs knows them by (`Peer::socket_addr`).
static WS_PEERS: Lazy<std::sync::Mutex<HashMap<SocketAddr, WsPeer>>> =
    Lazy::new(|| std::sync::Mutex::new(HashMap::new()));
static NEXT_CONN: AtomicU64 = AtomicU64::new(1);

struct Registration {
    id: String,
    addr: SocketAddr,
    conn: u64,
    tx: mpsc::UnboundedSender<Bytes>,
}

/// State of one WebSocket connection, owned by its read loop.
#[derive(Default)]
pub(super) struct WsConn {
    reg: Option<Registration>,
}

impl WsConn {
    /// Forget this connection's registration when its read loop ends.
    pub(super) fn close(&mut self) {
        if let Some(reg) = self.reg.take() {
            let mut lock = WS_PEERS.lock().unwrap();
            if lock.get(&reg.addr).map(|p| p.conn) == Some(reg.conn) {
                lock.remove(&reg.addr);
            }
            log::info!("WebSocket registration of {} closed ({})", reg.id, reg.addr);
        }
    }
}

/// Deliver a message to a peer registered over WebSocket. `false` when `addr` is not one, so the
/// caller sends it over UDP as before.
pub(super) fn send_to_ws_peer(addr: SocketAddr, msg: &RendezvousMessage) -> bool {
    let lock = WS_PEERS.lock().unwrap();
    let Some(peer) = lock.get(&try_into_v4(addr)) else {
        return false;
    };
    match msg.write_to_bytes() {
        Ok(bytes) => {
            if peer.tx.send(Bytes::from(bytes)).is_err() {
                log::debug!("WebSocket channel of {} is gone", peer.id);
            }
        }
        Err(err) => log::error!("Failed to encode message for {}: {}", peer.id, err),
    }
    true
}

/// Owns the write half of a registered connection: forwards queued messages and sends the
/// heartbeat. Ends when the queue closes or a write fails.
fn spawn_writer(mut ws: WsSink, mut rx: mpsc::UnboundedReceiver<Bytes>) {
    tokio::spawn(async move {
        let mut heartbeat = interval(Duration::from_secs(WS_HEARTBEAT_SECS));
        heartbeat.tick().await;
        loop {
            let frame = tokio::select! {
                msg = rx.recv() => match msg {
                    Some(bytes) => bytes,
                    None => break,
                },
                _ = heartbeat.tick() => Bytes::new(),
            };
            if ws.send(tungstenite::Message::Binary(frame)).await.is_err() {
                break;
            }
        }
        allow_err!(ws.close().await);
    });
}

impl RendezvousServer {
    /// Handles what a WebSocket client sends to register and stay registered. `true` when the
    /// message was handled here; anything else goes on to `handle_tcp` as upstream.
    pub(super) async fn handle_ws_message(
        &mut self,
        bytes: &[u8],
        sink: &mut Option<Sink>,
        addr: SocketAddr,
        conn: &mut WsConn,
    ) -> bool {
        if bytes.is_empty() {
            // The client's answer to our heartbeat.
            if let Some(reg) = &conn.reg {
                if let Some(peer) = self.pm.get_in_memory(&reg.id).await {
                    let mut peer = peer.write().await;
                    if try_into_v4(peer.socket_addr) == reg.addr {
                        peer.last_reg_time = Instant::now();
                    }
                }
            }
            return conn.reg.is_some();
        }
        let Ok(msg_in) = RendezvousMessage::parse_from_bytes(bytes) else {
            return false;
        };
        let Some(rendezvous_message::Union::RegisterPk(rk)) = msg_in.union else {
            return false;
        };
        let addr = try_into_v4(addr);
        let id = rk.id.clone();
        let res = self.ws_register_pk(rk, addr).await;
        let mut msg_out = RendezvousMessage::new();
        msg_out.set_register_pk_response(RegisterPkResponse {
            result: res.into(),
            keep_alive: WS_KEEP_ALIVE_SECS,
            ..Default::default()
        });
        if res != register_pk_response::Result::OK {
            log::info!("WebSocket registration of {} from {} refused: {:?}", id, addr, res);
            match &conn.reg {
                Some(reg) => {
                    if let Ok(bytes) = msg_out.write_to_bytes() {
                        reg.tx.send(Bytes::from(bytes)).ok();
                    }
                }
                None => Self::send_to_sink(sink, msg_out).await,
            }
            return true;
        }
        if conn.reg.is_none() {
            let Some(Sink::Ws(ws)) = sink.take() else {
                return false;
            };
            let (tx, rx) = mpsc::unbounded_channel();
            spawn_writer(ws, rx);
            conn.reg = Some(Registration {
                id: id.clone(),
                addr,
                conn: NEXT_CONN.fetch_add(1, Ordering::SeqCst),
                tx,
            });
        }
        if let Some(reg) = conn.reg.as_mut() {
            reg.id = id.clone();
            WS_PEERS.lock().unwrap().insert(
                addr,
                WsPeer {
                    id: id.clone(),
                    conn: reg.conn,
                    tx: reg.tx.clone(),
                },
            );
            if let Ok(bytes) = msg_out.write_to_bytes() {
                reg.tx.send(Bytes::from(bytes)).ok();
            }
            log::info!("WebSocket registration of {} from {}", id, addr);
        }
        true
    }

    /// The checks `handle_udp` makes for `RegisterPk`, plus what `update_addr` does for a UDP
    /// `RegisterPeer`: on success the peer is online at `addr`.
    async fn ws_register_pk(
        &mut self,
        rk: RegisterPk,
        addr: SocketAddr,
    ) -> register_pk_response::Result {
        use register_pk_response::Result::*;
        if rk.uuid.is_empty() || rk.pk.is_empty() {
            return UUID_MISMATCH;
        }
        let id = rk.id;
        let ip = addr.ip().to_string();
        if id.len() < 6 || id.len() > MAX_PEER_ID_LEN {
            return UUID_MISMATCH;
        } else if !self.check_ip_blocker(&ip, &id).await {
            return TOO_FREQUENT;
        }
        let peer = self.pm.get_or(&id).await;
        let (changed, ip_changed) = {
            let peer = peer.read().await;
            if peer.uuid.is_empty() {
                (true, false)
            } else {
                if peer.uuid == rk.uuid {
                    if peer.info.ip != ip && peer.pk != rk.pk {
                        log::warn!(
                            "Peer {} ip/pk mismatch: {}/{:?} vs {}/{:?}",
                            id,
                            ip,
                            rk.pk,
                            peer.info.ip,
                            peer.pk,
                        );
                        return UUID_MISMATCH;
                    }
                } else {
                    log::warn!("Peer {} uuid mismatch: {:?} vs {:?}", id, rk.uuid, peer.uuid);
                    return UUID_MISMATCH;
                }
                let ip_changed = peer.info.ip != ip;
                (
                    peer.uuid != rk.uuid || peer.pk != rk.pk || ip_changed,
                    ip_changed,
                )
            }
        };
        let mut req_pk = peer.read().await.reg_pk;
        if req_pk.1.elapsed().as_secs() > 6 {
            req_pk.0 = 0;
        } else if req_pk.0 > 2 {
            return TOO_FREQUENT;
        }
        req_pk.0 += 1;
        req_pk.1 = Instant::now();
        peer.write().await.reg_pk = req_pk;
        if ip_changed {
            let mut lock = IP_CHANGES.lock().await;
            if let Some((tm, ips)) = lock.get_mut(&id) {
                if tm.elapsed().as_secs() > IP_CHANGE_DUR {
                    *tm = Instant::now();
                    ips.clear();
                    ips.insert(ip.clone(), 1);
                } else if let Some(v) = ips.get_mut(&ip) {
                    *v += 1;
                } else {
                    ips.insert(ip.clone(), 1);
                }
            } else {
                lock.insert(id.clone(), (Instant::now(), HashMap::from([(ip.clone(), 1)])));
            }
        }
        if changed {
            let res = self
                .pm
                .update_pk(id, peer.clone(), addr, rk.uuid, rk.pk, ip)
                .await;
            if res != OK {
                return res;
            }
        }
        let mut w = peer.write().await;
        w.socket_addr = addr;
        w.last_reg_time = Instant::now();
        OK
    }
}
