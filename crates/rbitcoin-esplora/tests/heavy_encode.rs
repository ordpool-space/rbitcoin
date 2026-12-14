//! Large reply encodes run [`HEAVY_ENCODES`] at a time on the blocking
//! pool, each holding its slot and its reply-budget share until it ends.
//! Its own test binary, so no other test's encode moves the process-wide
//! slot counts; the tests here take turns.

use rbitcoin_esplora::server::{heavy_encode, heavy_encodes, ReplyBytes, HEAVY_ENCODES};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The tests here share the process-wide slots: one at a time.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// An encode that reports its thread's name, waits for its release and
/// returns `[i]`.
fn blocking_encode(
    i: u8,
    started: &mpsc::Sender<(u8, String)>,
) -> (mpsc::Sender<()>, rbitcoin_esplora::server::EncodeBody) {
    let (go, wait) = mpsc::channel::<()>();
    let started = started.clone();
    (
        go,
        Box::new(move || {
            let name = std::thread::current().name().unwrap_or("").to_string();
            let _ = started.send((i, name));
            let _ = wait.recv();
            vec![i]
        }),
    )
}

/// Until `f()` holds, or panic after 10 s.
async fn until(what: &str, f: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "{what}: {:?}", heavy_encodes());
        tokio::task::yield_now().await;
    }
}

/// While two encodes run, a third waits for a slot and holds no thread:
/// it has not started, the scripts pool still runs a job, and the two
/// running are on the blocking pool, not on `rbtc-scripts-*`. Once one
/// ends the third runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_encodes_run_and_a_third_waits_without_a_thread() {
    let _turn = TURN.lock().await;
    assert_eq!(HEAVY_ENCODES, 2);
    let budget = ReplyBytes::new(1 << 20);
    let (_, started0, _) = heavy_encodes();
    let (started_tx, started) = mpsc::channel();
    let mut release = Vec::new();
    let mut jobs = Vec::new();
    for i in 0..3u8 {
        let (go, encode) = blocking_encode(i, &started_tx);
        release.push(go);
        let share = budget.try_take(10).expect("share");
        jobs.push(tokio::spawn(heavy_encode(encode, share)));
    }
    let first = started
        .recv_timeout(Duration::from_secs(10))
        .expect("first");
    let second = started
        .recv_timeout(Duration::from_secs(10))
        .expect("second");
    until("no encode waits", || heavy_encodes().0 == 1).await;
    assert_eq!(heavy_encodes().2, 0, "both slots taken");
    assert_eq!(heavy_encodes().1 - started0, 2, "started");
    assert!(started.try_recv().is_err(), "a third encode started");
    let free = tokio::time::timeout(
        Duration::from_secs(10),
        rbitcoin_consensus::script_pool::run_cpu(|| 7),
    )
    .await
    .expect("the scripts pool is busy");
    assert_eq!(free, Some(7));
    for (_, name) in [&first, &second] {
        assert!(!name.starts_with("rbtc-scripts"), "{name}");
    }
    release[usize::from(first.0)].send(()).unwrap();
    let third = started
        .recv_timeout(Duration::from_secs(10))
        .expect("third");
    assert!(!third.1.starts_with("rbtc-scripts"), "{}", third.1);
    assert_eq!(heavy_encodes().0, 0);
    assert_eq!(heavy_encodes().1 - started0, 3);
    for go in &release {
        let _ = go.send(());
    }
    let mut out = Vec::new();
    for job in jobs {
        let (bytes, share) = job.await.unwrap().expect("encoded");
        assert_eq!(share.num_permits(), 10);
        out.push(bytes);
    }
    assert_eq!(out, vec![vec![0], vec![1], vec![2]]);
}

/// A request dropped while its encode runs does not end the encode's hold:
/// the slot stays taken, so with a second encode running a third waits, and
/// the share stays charged to the budget until the encode returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_request_keeps_its_slot_and_share_until_the_encode_ends() {
    let _turn = TURN.lock().await;
    let budget = ReplyBytes::new(1000);
    let (_, started0, _) = heavy_encodes();
    let (started_tx, started) = mpsc::channel();
    let (go_a, encode_a) = blocking_encode(0, &started_tx);
    let dropped = tokio::spawn(heavy_encode(encode_a, budget.try_take(600).expect("share")));
    started
        .recv_timeout(Duration::from_secs(10))
        .expect("a started");
    dropped.abort();
    assert!(dropped.await.unwrap_err().is_cancelled());
    assert_eq!(budget.available(), 400, "the running encode's share");

    let (go_b, encode_b) = blocking_encode(1, &started_tx);
    let b = tokio::spawn(heavy_encode(encode_b, budget.try_take(100).expect("share")));
    started
        .recv_timeout(Duration::from_secs(10))
        .expect("b started");
    assert_eq!(
        heavy_encodes().2,
        0,
        "the dropped request's encode holds its slot"
    );
    let (go_c, encode_c) = blocking_encode(2, &started_tx);
    let c = tokio::spawn(heavy_encode(encode_c, budget.try_take(100).expect("share")));
    until("c waits", || heavy_encodes().0 == 1).await;
    assert_eq!(heavy_encodes().2, 0, "c waits for a slot");
    assert_eq!(heavy_encodes().1 - started0, 2);
    assert!(started.try_recv().is_err(), "a third encode started");

    go_a.send(()).unwrap();
    let (i, _) = started
        .recv_timeout(Duration::from_secs(10))
        .expect("c started");
    assert_eq!(i, 2);
    until("a's share back", || budget.available() == 800).await;
    go_b.send(()).unwrap();
    go_c.send(()).unwrap();
    assert_eq!(b.await.unwrap().expect("b").0, vec![1]);
    assert_eq!(c.await.unwrap().expect("c").0, vec![2]);
}
