//! Large reply encodes run [`HEAVY_ENCODES`] at a time on the blocking
//! pool. Its own test binary, so no other test's encode moves the
//! process-wide slot counts.

use rbitcoin_esplora::server::{heavy_encode, heavy_encodes, HEAVY_ENCODES};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// While two encodes run, a third waits for a slot and holds no thread:
/// it has not started, the scripts pool still runs a job, and the two
/// running are on the blocking pool, not on `rbtc-scripts-*`. Once one
/// ends the third runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_encodes_run_and_a_third_waits_without_a_thread() {
    assert_eq!(HEAVY_ENCODES, 2);
    let (started_tx, started) = mpsc::channel::<(usize, String)>();
    let mut release = Vec::new();
    let mut jobs = Vec::new();
    for i in 0..3usize {
        let (go, wait) = mpsc::channel::<()>();
        release.push(go);
        let started_tx = started_tx.clone();
        jobs.push(tokio::spawn(heavy_encode(Box::new(move || {
            let name = std::thread::current().name().unwrap_or("").to_string();
            let _ = started_tx.send((i, name));
            let _ = wait.recv();
            vec![i as u8]
        }))));
    }
    let first = started
        .recv_timeout(Duration::from_secs(10))
        .expect("first");
    let second = started
        .recv_timeout(Duration::from_secs(10))
        .expect("second");
    let deadline = Instant::now() + Duration::from_secs(10);
    while heavy_encodes().0 != 1 {
        assert!(
            Instant::now() < deadline,
            "no encode waits: {:?}",
            heavy_encodes()
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(heavy_encodes().1, 2, "started");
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
    release[first.0].send(()).unwrap();
    let third = started
        .recv_timeout(Duration::from_secs(10))
        .expect("third");
    assert!(!third.1.starts_with("rbtc-scripts"), "{}", third.1);
    assert_eq!(heavy_encodes(), (0, 3));
    for go in &release {
        let _ = go.send(());
    }
    let mut out = Vec::new();
    for job in jobs {
        out.push(job.await.unwrap());
    }
    assert_eq!(out, vec![Some(vec![0]), Some(vec![1]), Some(vec![2])]);
}
