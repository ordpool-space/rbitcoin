//! Subscriber for Bitcoin Core's ZMQ `sequence` topic (`-zmqpubsequence`,
//! Core `doc/zmq.md`): the part of ZMTP 3.0 (<https://rfc.zeromq.org/spec/23/>)
//! a SUB socket with the NULL mechanism needs. ZMTP has no authentication
//! here, so the address must belong to a trusted node.

use crate::error::NetError;
use bitcoin::hashes::Hash;
use bitcoin::{BlockHash, Txid};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

const TOPIC: &[u8] = b"sequence";
/// Greeting: signature (10), version (2), mechanism (20), as-server (1), filler (31).
const GREETING_LEN: usize = 64;
const VERSION_MAJOR: u8 = 3;
const MECHANISM: &[u8; 20] = b"NULL\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";
const FLAG_MORE: u8 = 1;
const FLAG_LONG: u8 = 2;
const FLAG_COMMAND: u8 = 4;
/// The largest frame read. Core's largest here is a 41-byte body. A READY
/// command carries a few short properties.
const MAX_FRAME: u64 = 1024;

/// One `sequence` notification. `mempool_sequence` also grows for a tx a block
/// takes out of the pool, which has no notification, so a jump in it is no loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SequenceEvent {
    /// `A`: the tx entered the mempool.
    Added { txid: Txid, mempool_sequence: u64 },
    /// `R`: the tx left the mempool for a reason other than a block.
    Removed { txid: Txid, mempool_sequence: u64 },
    /// `C`
    BlockConnected(BlockHash),
    /// `D`
    BlockDisconnected(BlockHash),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SequenceMessage {
    pub event: SequenceEvent,
    /// The publisher's message count skipped at least one since the last
    /// message read here. The first message of a connection never sets it: what
    /// came before the subscription is unknown.
    pub lost: bool,
}

/// A connection subscribed to `sequence`.
pub struct SequenceSubscriber<S> {
    stream: S,
    next_number: Option<u32>,
}

struct Frame {
    flags: u8,
    body: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> SequenceSubscriber<S> {
    /// Greet, exchange READY and subscribe. The caller bounds the time.
    pub async fn subscribe(mut stream: S) -> Result<Self, NetError> {
        stream.write_all(&greeting()).await.map_err(NetError::Io)?;
        let mut theirs = [0u8; GREETING_LEN];
        stream.read_exact(&mut theirs).await.map_err(NetError::Io)?;
        check_greeting(&theirs)?;

        let mut ready = b"\x05READY\x0bSocket-Type".to_vec();
        ready.extend_from_slice(&3u32.to_be_bytes());
        ready.extend_from_slice(b"SUB");
        write_frame(&mut stream, FLAG_COMMAND, &ready).await?;
        let answer = read_frame(&mut stream).await?;
        if answer.flags & FLAG_COMMAND == 0 || !answer.body.starts_with(b"\x05READY") {
            return Err(NetError::Protocol("zmq: peer did not answer READY"));
        }

        let mut subscribe = vec![1u8];
        subscribe.extend_from_slice(TOPIC);
        write_frame(&mut stream, 0, &subscribe).await?;
        Ok(Self {
            stream,
            next_number: None,
        })
    }

    /// The next notification. Not cancel safe: a dropped call can leave half a
    /// message read, so drop the subscriber with it.
    pub async fn next(&mut self) -> Result<SequenceMessage, NetError> {
        let topic = self.part(true).await?;
        let body = self.part(true).await?;
        let number = self.part(false).await?;
        if topic != TOPIC {
            return Err(NetError::Protocol("zmq: message of another topic"));
        }
        let event = parse_event(&body)?;
        let number = <[u8; 4]>::try_from(number.as_slice())
            .map(u32::from_le_bytes)
            .map_err(|_| NetError::Protocol("zmq: message number is not 4 bytes"))?;
        let lost = self.next_number.is_some_and(|next| next != number);
        self.next_number = Some(number.wrapping_add(1));
        Ok(SequenceMessage { event, lost })
    }

    /// One message part, skipping commands between messages. `more` says
    /// whether another part of the same message has to follow.
    async fn part(&mut self, more: bool) -> Result<Vec<u8>, NetError> {
        loop {
            let frame = read_frame(&mut self.stream).await?;
            if frame.flags & FLAG_COMMAND != 0 {
                continue;
            }
            if (frame.flags & FLAG_MORE != 0) != more {
                return Err(NetError::Protocol("zmq: message does not have 3 parts"));
            }
            return Ok(frame.body);
        }
    }
}

fn greeting() -> [u8; GREETING_LEN] {
    let mut g = [0u8; GREETING_LEN];
    g[0] = 0xff;
    g[9] = 0x7f;
    g[10] = VERSION_MAJOR;
    g[12..32].copy_from_slice(MECHANISM);
    g
}

fn check_greeting(g: &[u8; GREETING_LEN]) -> Result<(), NetError> {
    if g[0] != 0xff || g[9] != 0x7f {
        return Err(NetError::Protocol("zmq: not a ZMTP peer"));
    }
    if g[10] < VERSION_MAJOR {
        return Err(NetError::Protocol("zmq: peer speaks ZMTP below 3.0"));
    }
    if &g[12..32] != MECHANISM {
        return Err(NetError::Protocol("zmq: peer wants authentication"));
    }
    Ok(())
}

async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    flags: u8,
    body: &[u8],
) -> Result<(), NetError> {
    let len = u8::try_from(body.len()).map_err(|_| NetError::Protocol("zmq: frame too long"))?;
    let mut frame = vec![flags, len];
    frame.extend_from_slice(body);
    stream.write_all(&frame).await.map_err(NetError::Io)
}

async fn read_frame<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Frame, NetError> {
    let flags = stream.read_u8().await.map_err(NetError::Io)?;
    let len = if flags & FLAG_LONG != 0 {
        stream.read_u64().await.map_err(NetError::Io)?
    } else {
        u64::from(stream.read_u8().await.map_err(NetError::Io)?)
    };
    if len > MAX_FRAME {
        return Err(NetError::Protocol("zmq: frame too long"));
    }
    let mut body = vec![0u8; len as usize];
    stream.read_exact(&mut body).await.map_err(NetError::Io)?;
    Ok(Frame { flags, body })
}

/// Hash as RPC shows it (32 bytes), label, and for `A` and `R` the mempool
/// sequence (8 bytes, little endian).
fn parse_event(body: &[u8]) -> Result<SequenceEvent, NetError> {
    const BAD: NetError = NetError::Protocol("zmq: malformed sequence body");
    let (hash, rest) = body.split_first_chunk::<32>().ok_or(BAD)?;
    let mut hash = *hash;
    hash.reverse();
    let (label, sequence) = rest.split_first().ok_or(BAD)?;
    let mempool_sequence = <[u8; 8]>::try_from(sequence).map(u64::from_le_bytes);
    match (label, mempool_sequence) {
        (b'A', Ok(mempool_sequence)) => Ok(SequenceEvent::Added {
            txid: Txid::from_byte_array(hash),
            mempool_sequence,
        }),
        (b'R', Ok(mempool_sequence)) => Ok(SequenceEvent::Removed {
            txid: Txid::from_byte_array(hash),
            mempool_sequence,
        }),
        (b'C', _) if sequence.is_empty() => Ok(SequenceEvent::BlockConnected(
            BlockHash::from_byte_array(hash),
        )),
        (b'D', _) if sequence.is_empty() => Ok(SequenceEvent::BlockDisconnected(
            BlockHash::from_byte_array(hash),
        )),
        _ => Err(BAD),
    }
}
