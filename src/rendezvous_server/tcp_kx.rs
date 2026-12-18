//! WritheM: key exchange on the TCP port (21116).
//!
//! Before a client sends something it wants kept private over TCP, such as its sign-in token in a
//! punch-hole request, it waits up to 18 s for the server to start a key exchange. RustDesk
//! Server Pro starts one as soon as a client connects. Upstream hbbs never does, so every such
//! connection waits out the timeout and then goes on in the clear.
//!
//! This sends the exchange as soon as a TCP client connects: an ephemeral X25519 key signed with
//! the server's ed25519 key (`id_ed25519`). A client that answers with a sealed symmetric key
//! gets an encrypted connection, the original "version 0" scheme: one key, both directions,
//! counter nonces, which current clients still accept. A client that sends anything else is
//! served in the clear, as before. WebSocket connections are left alone: the client treats wss
//! as encrypted already and never waits there.

use super::*;
use hbb_common::tcp::Encrypt;
use sodiumoxide::crypto::box_;

/// How long to wait for the client's first message after sending the exchange. Upstream waits
/// 30 s for every message on these connections, so this keeps that bound.
const FIRST_MESSAGE_MS: u64 = 30_000;

/// What the key exchange left: the encryption for this connection, if the client took part,
/// and the client's first message, if it sent something other than its half of the exchange.
pub(super) struct KxOutcome {
    pub(super) enc: Option<Encrypt>,
    pub(super) first: Option<BytesMut>,
    /// `false` when the connection failed or closed before the client sent anything.
    pub(super) open: bool,
}

impl RendezvousServer {
    pub(super) async fn tcp_key_exchange(
        &self,
        framed: &mut Framed<TcpStream, BytesCodec>,
        addr: SocketAddr,
    ) -> KxOutcome {
        let Some(sk) = self.inner.sk.as_ref() else {
            return KxOutcome { enc: None, first: None, open: true };
        };
        let (our_pk_b, our_sk_b) = box_::gen_keypair();
        let mut msg_out = RendezvousMessage::new();
        msg_out.set_key_exchange(KeyExchange {
            keys: vec![sign::sign(&our_pk_b.0, sk).into()],
            ..Default::default()
        });
        let Ok(bytes) = msg_out.write_to_bytes() else {
            return KxOutcome { enc: None, first: None, open: true };
        };
        if framed.send(Bytes::from(bytes)).await.is_err() {
            return KxOutcome { enc: None, first: None, open: false };
        }
        let first = match timeout(FIRST_MESSAGE_MS, framed.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            _ => return KxOutcome { enc: None, first: None, open: false },
        };
        if let Ok(msg_in) = RendezvousMessage::parse_from_bytes(&first) {
            if let Some(rendezvous_message::Union::KeyExchange(ex)) = msg_in.union {
                if ex.keys.len() == 2 {
                    match Encrypt::decode(&ex.keys[1], &ex.keys[0], &our_sk_b) {
                        Ok(key) => {
                            log::debug!("TCP connection from {} secured", addr);
                            return KxOutcome {
                                enc: Some(Encrypt::new(key)),
                                first: None,
                                open: true,
                            };
                        }
                        Err(err) => {
                            log::warn!("Key exchange with {} failed: {}", addr, err);
                            return KxOutcome { enc: None, first: None, open: false };
                        }
                    }
                }
                log::warn!("Malformed key exchange from {}", addr);
                return KxOutcome { enc: None, first: None, open: false };
            }
        }
        KxOutcome { enc: None, first: Some(first), open: true }
    }
}
