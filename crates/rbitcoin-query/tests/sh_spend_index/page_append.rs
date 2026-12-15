//! The scripthash list appends of the connect path write the same bytes
//! whether a page's fk stream is decoded once per run of appends or once
//! per appended fk.

use super::*;
use rbitcoin_store::scripthash::set_append_reads_each_fk;
use rbitcoin_store::scripthash_pages::sh_page_tail_decodes;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Where a scripthash body file keeps its free count (`free_seq`): after
/// the 16-byte file header, at the alloc header's free count word.
const FREE_SEQ_AT: usize = 240;

/// The scripthash table's files under `dir`, by path below `dir`.
fn sh_files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                todo.push(p);
            } else {
                let rel = p.strip_prefix(dir).unwrap().to_path_buf();
                if rel.to_string_lossy().starts_with("scripthash") {
                    out.insert(rel, std::fs::read(&p).unwrap());
                }
            }
        }
    }
    out
}

/// A's list grows from one create through a slab to an extent with linked
/// pages: one block per batch of 1, 2, 4, ... 2048 creates, then three
/// blocks of 700 applied as one batch, which runs over a page into a new
/// linked tail page. B gets one create a block alongside. Then a reorg
/// takes out four blocks, connects two of them again and two others
/// paying A. Then the spend index lists of A grow and a reorg below its
/// history frees pages (in the spend table, which appends through the same
/// path), and the ingest body is sealed.
///
/// Returns the scripthash files, a body's free count as the frees since
/// the store was made (it starts at a random value), the pages freed
/// and the stream decodes the run took.
fn run(each_fk: bool) -> (BTreeMap<PathBuf, Vec<u8>>, u64, u64) {
    let (dir, q) = new_query("shsr-page-append");
    let start = sh_files(dir.path());
    set_append_reads_each_fk(each_fk);
    let d0 = sh_page_tail_decodes();
    let mut g = Gen::default();
    g.first(&q);
    let mut a = Vec::new();
    for n in [1u32, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048] {
        a.extend(g.pay_each(&q, A, n));
        g.pay_each(&q, B, 1);
    }
    g.no_apply = true;
    for _ in 0..3 {
        g.pay_each(&q, A, 700);
    }
    g.no_apply = false;
    q.apply_sh_pending().unwrap();
    assert_eq!(
        q.sh_list_layout(&script_hash(A)).unwrap().creates.kind,
        rbitcoin_store::scripthash_range::ShListKind::Extent,
        "A's creates are an extent of linked pages"
    );
    let tip = q.tip_height().unwrap().0;
    let hashes: Vec<[u8; 32]> = (tip - 3..=tip)
        .map(|h| q.header_at_height(Height(h)).unwrap().unwrap().1.hash)
        .collect();
    for _ in 0..4 {
        g.disconnect(&q);
    }
    for (h, hash) in (tip - 3..=tip - 2).zip(hashes) {
        g.reconnect(&q, h, hash);
    }
    g.pay_each(&q, A, 300);
    g.pay_each(&q, A, 900);
    // The spend index: A's spenders in a history list from the scan and a
    // live list after it, then a reorg below the history whose blocks come
    // back, which moves those spends to the live list and frees the
    // history pages they filled.
    for c in a[..2_400].chunks(300) {
        g.spend(&q, c, 1);
    }
    q.set_sh_spend_index(true).unwrap();
    let stop = AtomicBool::new(false);
    q.sh_spend_activate(ShSpendBackfillThrottle::default(), &stop)
        .unwrap()
        .expect("scan ran");
    assert!(!round(&q).stopped);
    // The spend table's bodies were made by the activation.
    let made = sh_files(dir.path());
    let free0 = q.sh_free_counts();
    for c in a[2_400..3_600].chunks(300) {
        g.spend(&q, c, 1);
    }
    let tip = q.tip_height().unwrap().0;
    let fork = tip - 4 - 4;
    let hashes: Vec<[u8; 32]> = (fork + 1..=tip)
        .map(|h| q.header_at_height(Height(h)).unwrap().unwrap().1.hash)
        .collect();
    for _ in fork + 1..=tip {
        g.disconnect(&q);
    }
    for (h, hash) in (fork + 1..=tip).zip(hashes) {
        g.reconnect(&q, h, hash);
    }
    q.store.scripthash.seal_ingest().unwrap();
    let decodes = sh_page_tail_decodes() - d0;
    set_append_reads_each_fk(false);
    let free1 = q.sh_free_counts();
    assert_eq!(free0.len(), free1.len());
    let freed: u64 = free1
        .iter()
        .zip(&free0)
        .map(|(e, s)| e.wrapping_sub(*s))
        .sum();
    drop(q);
    let mut end = sh_files(dir.path());
    for (path, bytes) in end.iter_mut() {
        let was = start
            .get(path)
            .or_else(|| made.get(path))
            .filter(|b| path.to_string_lossy().contains("body") && b.len() >= FREE_SEQ_AT + 8);
        if let Some(was) = was {
            let at = FREE_SEQ_AT..FREE_SEQ_AT + 8;
            let s = u64::from_le_bytes(was[at.clone()].try_into().unwrap());
            let e = u64::from_le_bytes(bytes[at.clone()].try_into().unwrap());
            bytes[at].copy_from_slice(&e.wrapping_sub(s).to_le_bytes());
        }
    }
    (end, freed, decodes)
}

/// The run writes every scripthash file byte for byte the same both ways:
/// page headers, fk counts, links, the extent headers, the slab and alloc
/// headers, and each body's free count as the frees since the store was
/// made, which the reorg moves. Decoding once per run of appends takes a
/// fraction of the decodes of one per fk: the run appends more than 8,000
/// creates of A.
#[test]
fn page_appends_write_the_bytes_of_an_append_per_fk() {
    let (each, each_freed, each_decodes) = run(true);
    let (kept, kept_freed, kept_decodes) = run(false);
    assert_eq!(
        each.keys().collect::<Vec<_>>(),
        kept.keys().collect::<Vec<_>>()
    );
    assert!(each.keys().any(|p| p.to_string_lossy().contains("body")));
    for (path, bytes) in &each {
        let other = &kept[path];
        let at = bytes.iter().zip(other).position(|(a, b)| a != b);
        assert!(
            bytes.len() == other.len() && at.is_none(),
            "{path:?}: {} vs {} bytes, first difference at {at:?}",
            bytes.len(),
            other.len()
        );
    }
    assert_eq!(each_freed, kept_freed);
    assert!(kept_freed > 0, "the reorg frees pages");
    assert!(each_decodes >= 8_000, "per fk: {each_decodes} decodes");
    assert!(
        kept_decodes * 10 < each_decodes,
        "kept {kept_decodes} decodes, per fk {each_decodes}"
    );
}
