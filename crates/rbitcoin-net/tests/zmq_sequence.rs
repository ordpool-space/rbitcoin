use rbitcoin_net::error::NetError;
use rbitcoin_net::zmq_sequence::{SequenceEvent, SequenceSubscriber};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};

const TXID: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddee01";

fn greeting(major: u8, mechanism: &[u8]) -> Vec<u8> {
    let mut g = vec![0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0x7f, major, 1];
    g.extend_from_slice(mechanism);
    g.resize(64, 0);
    g
}

fn frame(flags: u8, body: &[u8]) -> Vec<u8> {
    let mut f = vec![flags, body.len() as u8];
    f.extend_from_slice(body);
    f
}

fn body(label: u8, sequence: Option<u64>) -> Vec<u8> {
    let mut b: Vec<u8> = (0..32)
        .map(|i| u8::from_str_radix(&TXID[2 * i..2 * i + 2], 16).unwrap())
        .collect();
    b.push(label);
    b.extend(sequence.into_iter().flat_map(u64::to_le_bytes));
    b
}

pub(crate) fn message(body: &[u8], number: u32) -> Vec<u8> {
    [
        frame(1, b"sequence"),
        frame(1, body),
        frame(0, &number.to_le_bytes()),
    ]
    .concat()
}

/// A publisher that greets, checks what the subscriber sends, and then writes
/// `stream`.
pub(crate) async fn publisher<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, stream: Vec<u8>) {
    s.write_all(&greeting(3, b"NULL")).await.unwrap();
    let mut theirs = [0u8; 64];
    s.read_exact(&mut theirs).await.unwrap();
    assert_eq!((theirs[0], theirs[9], theirs[10]), (0xff, 0x7f, 3));
    assert_eq!(&theirs[12..17], b"NULL\0");
    s.write_all(&frame(4, b"\x05READY\x0bSocket-Type\0\0\0\x03PUB"))
        .await
        .unwrap();
    let want = [
        frame(4, b"\x05READY\x0bSocket-Type\0\0\0\x03SUB"),
        frame(0, b"\x01sequence"),
    ]
    .concat();
    let mut got = vec![0u8; want.len()];
    s.read_exact(&mut got).await.unwrap();
    assert_eq!(got, want);
    s.write_all(&stream).await.unwrap();
}

async fn subscribed(stream: Vec<u8>) -> SequenceSubscriber<DuplexStream> {
    let (ours, theirs) = tokio::io::duplex(8192);
    let (sub, ()) = tokio::join!(
        SequenceSubscriber::subscribe(ours),
        publisher(theirs, stream)
    );
    sub.unwrap()
}

async fn refused(greeting: Vec<u8>, answer: Vec<u8>) -> NetError {
    let (ours, mut theirs) = tokio::io::duplex(8192);
    theirs.write_all(&greeting).await.unwrap();
    theirs.write_all(&answer).await.unwrap();
    SequenceSubscriber::subscribe(ours).await.err().unwrap()
}

#[tokio::test]
async fn reads_each_label_with_the_hash_as_rpc_shows_it() {
    let mut long_body = vec![1 | 2];
    long_body.extend_from_slice(&41u64.to_be_bytes());
    long_body.extend_from_slice(&body(b'R', Some(8)));
    let stream = [
        message(&body(b'A', Some(7)), 0),
        // A command between two messages is skipped, and a long frame is read.
        frame(4, b"\x04PING\0\0"),
        frame(1, b"sequence"),
        long_body,
        frame(0, &1u32.to_le_bytes()),
        message(&body(b'C', None), 2),
        message(&body(b'D', None), 3),
    ]
    .concat();
    let mut sub = subscribed(stream).await;
    let mut got = Vec::new();
    for _ in 0..4 {
        let m = sub.next().await.unwrap();
        assert!(!m.lost);
        got.push(m.event);
    }
    assert_eq!(
        got,
        [
            SequenceEvent::Added {
                txid: TXID.parse().unwrap(),
                mempool_sequence: 7
            },
            SequenceEvent::Removed {
                txid: TXID.parse().unwrap(),
                mempool_sequence: 8
            },
            SequenceEvent::BlockConnected(TXID.parse().unwrap()),
            SequenceEvent::BlockDisconnected(TXID.parse().unwrap()),
        ]
    );
    assert!(matches!(sub.next().await, Err(NetError::Io(_))), "closed");
}

#[tokio::test]
async fn only_a_skipped_message_number_is_a_loss() {
    // The mempool sequence jumps from 1 to 9, as after a block. The message
    // number wraps, then skips one, then goes on.
    let stream = [(1, u32::MAX), (9, 0), (10, 2), (11, 3)]
        .map(|(sequence, number)| message(&body(b'R', Some(sequence)), number))
        .concat();
    let mut sub = subscribed(stream).await;
    let mut lost = Vec::new();
    for _ in 0..4 {
        lost.push(sub.next().await.unwrap().lost);
    }
    assert_eq!(lost, [false, false, true, false]);
}

#[tokio::test]
async fn malformed_messages_are_errors() {
    let long = [vec![1 | 2], 1025u64.to_be_bytes().to_vec()].concat();
    let other_topic = [frame(1, b"hashtx"), frame(1, b"x"), frame(0, &[0; 4])].concat();
    let two_parts = [frame(1, b"sequence"), frame(0, &body(b'A', Some(1)))].concat();
    let four_parts = [
        frame(1, b"sequence"),
        frame(1, &body(b'A', Some(1))),
        frame(1, &[0; 4]),
    ]
    .concat();
    let short_number = [
        frame(1, b"sequence"),
        frame(1, &body(b'A', Some(1))),
        frame(0, &[0; 3]),
    ]
    .concat();
    for (stream, want) in [
        (long, "zmq: frame too long"),
        (other_topic, "zmq: message of another topic"),
        (two_parts, "zmq: message does not have 3 parts"),
        (four_parts, "zmq: message does not have 3 parts"),
        (short_number, "zmq: message number is not 4 bytes"),
        (message(&[0; 31], 0), "zmq: malformed sequence body"),
        (
            message(&body(b'R', None), 0),
            "zmq: malformed sequence body",
        ),
        (
            message(&body(b'C', Some(1)), 0),
            "zmq: malformed sequence body",
        ),
        (
            message(&body(b'X', Some(1)), 0),
            "zmq: malformed sequence body",
        ),
    ] {
        match subscribed(stream).await.next().await {
            Err(NetError::Protocol(got)) => assert_eq!(got, want),
            other => panic!("{want}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_peer_that_is_no_open_zmtp_3_publisher_is_refused() {
    for (greeting, answer, want) in [
        (vec![b'H'; 64], vec![], "zmq: not a ZMTP peer"),
        (
            greeting(2, b"NULL"),
            vec![],
            "zmq: peer speaks ZMTP below 3.0",
        ),
        (
            greeting(3, b"CURVE"),
            vec![],
            "zmq: peer wants authentication",
        ),
        (
            greeting(3, b"NULL"),
            frame(4, b"\x05ERROR\x02no"),
            "zmq: peer did not answer READY",
        ),
    ] {
        match refused(greeting, answer).await {
            NetError::Protocol(got) => assert_eq!(got, want),
            other => panic!("{want}: {other:?}"),
        }
    }
}
