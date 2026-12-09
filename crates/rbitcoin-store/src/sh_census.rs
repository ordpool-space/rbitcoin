//! Read-only census of the scripthash index of a store directory.
//!
//! Counts keys by head mode, creates per key, and keys above a create
//! threshold, and sums the bytes of the scripthash files. With
//! `count_spends` it also counts the spend edges of Class A (`input.body`):
//! one per input with a parent, the upper bound of the postings a
//! per-script spend index holds.
//!
//! It never opens the store: no lock, no repair, no write, no mmap. Every
//! file is opened read-only and read with positional reads, so it runs
//! beside a node that keeps writing. What that writer can do meanwhile,
//! and what the census does about it:
//!
//! - Head words are read twice; a word that differs between the reads, or
//!   decodes as no valid mode, counts as `unknown`.
//! - An extent's last page is read between two reads of its head word; a
//!   moved word, a short read, or a page that is no extent page counts as
//!   `unknown`. An extent page without a stamped count counts as
//!   `keys_extent_unstamped`, outside `creates`; with `walk_unstamped` its
//!   page chain is walked instead (`keys_extent_walked`), and a chain that
//!   does not decode or end at the last page, or a head word that moved
//!   during the walk, counts as `unknown`.
//! - The overflow layers (ingest, L0 segments, L1) are rescanned when a
//!   file of theirs appears or goes during the pass, up to [`OVF_TRIES`]
//!   times;
//!   a pass that never sees a stable listing is reported as `ovf_unstable`,
//!   since a key can then be missed or counted in two layers. A pass that
//!   starts between the two steps of a seal or a promotion is rescanned the
//!   same way (`ovf_settled`). A segment gone before it is opened counts
//!   in `vanished`.
//! - Spend edges are counted for creates up to the stamp: the smaller of
//!   `class_a.synced` and the logical `input.loc` rows when the census
//!   starts. Every full window of 1024 creates is checked against its
//!   `input.off` checkpoint, and the rows of the last window are read again
//!   at the end. A mismatch, which only a reorg reaching below the stamp
//!   makes, reports the spend counts as unknown instead of a number.
//!   The strong bit is read from the `strong_tx.body` file, which can lag
//!   the node's memory near the tip.
//!
//! Memory is fixed: at most [`CENSUS_BUF`] bytes per open stream (two for
//! a head scan, four for the spend scan), a 4 KiB page, the walk window of
//! 256 KiB, 33 histogram
//! counters, and the list of scripthash file names with their sizes.

use crate::error::StoreError;
use crate::file::FILE_HEADER_LEN;
use crate::scripthash::ShFiles;
use crate::scripthash_layout::{unpack8, ShHeadValue, SH_HEAD_SLOT_SIZE};
use crate::scripthash_pages::{sh_page_extent_creates, SH_PAGE_SIZE};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

/// Bytes read per positional read of a sequential scan.
pub const CENSUS_BUF: usize = 1 << 20;
/// Passes over the overflow layers before reporting them unstable.
pub const OVF_TRIES: u32 = 5;
/// Wait before the next pass, times the pass number.
const OVF_BACKOFF: Duration = Duration::from_millis(200);
/// Header of a sealed sorted segment (`SHSR`): magic, version, count at 6.
const SHSR_HEADER_LEN: u64 = 32;
const SHSR_MAGIC: &[u8; 4] = b"SHSR";
const FILE_MAGIC: &[u8; 4] = b"RBT1";
/// Bytes read at once while walking an extent's page chain. An extent's
/// pages are contiguous, so one read usually covers many of them.
const WALK_WINDOW: usize = 256 << 10;
/// A progress line per this many walked extents.
const WALK_NOTE_EVERY: u64 = 1000;
/// Creates per `input.off` checkpoint.
const INPUT_WINDOW: u64 = 1024;

/// What the census counts.
#[derive(Clone, Copy, Debug)]
pub struct ShCensusOpts {
    /// Keys with more creates than this are reported as above it.
    pub min_creates: u32,
    /// Also scan `input.loc`, `input.off`, `input.body`, and `strong_tx.body`.
    pub count_spends: bool,
    /// Count an extent whose last page has no stamped count by walking its
    /// page chain, instead of reporting it apart as unstamped.
    pub walk_unstamped: bool,
}

/// Spend edges of Class A through the census stamp.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpendCensus {
    /// Creates covered.
    pub stamp_creates: u64,
    /// Logical `input.loc` rows when the scan started, at or above the stamp.
    pub loc_rows: u64,
    pub inputs: u64,
    /// Inputs with a parent (every input but a coinbase one).
    pub spend_edges: u64,
    /// Spend edges of transactions whose strong bit is set.
    pub strong_spend_edges: u64,
    /// Creates with no `n_in` stamped yet.
    pub unstamped: u64,
}

/// Result of [`sh_census`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShCensus {
    pub keys_inline: u64,
    pub keys_slab: u64,
    pub keys_extent: u64,
    /// Extents with no stamped count, not walked and outside `creates`.
    pub keys_extent_unstamped: u64,
    /// Extents with no stamped count, counted by walking their pages. They
    /// are part of `keys_extent`, `creates`, `above` and `hist`.
    pub keys_extent_walked: u64,
    /// Pages read by those walks.
    pub walked_pages: u64,
    /// Sum of the create counts of inline, slab, and stamped or walked extent keys.
    pub creates: u64,
    /// Keys with more creates than `min_creates`, unwalked unstamped extents excluded.
    pub above: u64,
    /// Head words that could not be read consistently.
    pub unknown: u64,
    /// Overflow segments listed but gone when opened.
    pub vanished: u64,
    /// The overflow listing changed during every pass.
    pub ovf_unstable: bool,
    /// Main shards without a pack commit (`.packed`), not counted.
    pub unsealed_shards: u64,
    /// `hist[i]` counts keys with `2^i <= creates < 2^(i+1)`.
    pub hist: Vec<u64>,
    /// Bytes on disk of each scripthash file, by path below the store.
    pub files: Vec<(String, u64)>,
    /// `Some(None)`: the spend scan saw Class A rewritten under it.
    pub spends: Option<Option<SpendCensus>>,
}

/// One `pread`, the count it read.
fn pread_some(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    crate::scripthash_sorted_head::pread_file(file, off, buf)
}

/// Positional read of the whole buffer. `Ok(false)` when the file ends
/// first.
fn pread_ro(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<bool> {
    let mut done = 0usize;
    while done < buf.len() {
        let n = pread_some(file, off + done as u64, &mut buf[done..])?;
        if n == 0 {
            return Ok(false);
        }
        done += n;
    }
    Ok(true)
}

fn open_ro(path: &Path) -> Result<Option<File>, StoreError> {
    match File::open(path) {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(StoreError::io(path, e)),
    }
}

fn file_len(file: &File, path: &Path) -> Result<u64, StoreError> {
    Ok(file.metadata().map_err(|e| StoreError::io(path, e))?.len())
}

/// Logical length from a common file header, capped at the file size.
fn logical_len(file: &File, path: &Path) -> Result<u64, StoreError> {
    let mut h = [0u8; FILE_HEADER_LEN];
    if !pread_ro(file, 0, &mut h).map_err(|e| StoreError::io(path, e))? || &h[..4] != FILE_MAGIC {
        return Ok(0);
    }
    let mut w = [0u8; 8];
    w.copy_from_slice(&h[8..16]);
    Ok(u64::from_le_bytes(w).min(file_len(file, path)?))
}

/// Sorted directory entries, or none when the directory is missing.
fn list_dir(dir: &Path) -> Result<Vec<PathBuf>, StoreError> {
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(StoreError::io(dir, e)),
    };
    let mut out: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
    out.sort();
    Ok(out)
}

fn file_name(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn word_at(buf: &[u8], i: usize) -> u64 {
    let mut w = [0u8; 8];
    w.copy_from_slice(&buf[i..i + 8]);
    u64::from_le_bytes(w)
}

/// Where a head word lives, so it can be read again after its page.
#[derive(Clone, Copy)]
struct WordAt<'a> {
    file: &'a File,
    off: u64,
}

struct Census<'a> {
    out: ShCensus,
    min_creates: u32,
    walk_unstamped: bool,
    progress: &'a mut dyn FnMut(&str),
    started: Instant,
}

impl Census<'_> {
    fn note(&mut self, what: &str) {
        let line = format!(
            "sh-census: {what} keys={} creates={} above={} unknown={} elapsed={:.0?}",
            self.out.keys_inline + self.out.keys_slab + self.out.keys_extent,
            self.out.creates,
            self.out.above,
            self.out.unknown,
            self.started.elapsed(),
        );
        (self.progress)(&line);
    }

    fn count_key(&mut self, creates: u32) {
        self.out.creates += u64::from(creates);
        if creates > self.min_creates {
            self.out.above += 1;
        }
        if creates > 0 {
            self.out.hist[creates.ilog2() as usize] += 1;
        }
    }

    /// One head word, read the same twice. `body` holds its slab or extent.
    fn value(&mut self, word: u64, at: WordAt<'_>, body: Option<&File>) {
        let Ok(val) = unpack8(word) else {
            self.out.unknown += 1;
            return;
        };
        match val {
            ShHeadValue::Empty => {}
            ShHeadValue::Inline { used, .. } => {
                self.out.keys_inline += 1;
                self.count_key(u32::from(used));
            }
            ShHeadValue::Slab { used, .. } => {
                self.out.keys_slab += 1;
                self.count_key(u32::from(used));
            }
            ShHeadValue::Extent { last_page } => {
                let mut page = [0u8; SH_PAGE_SIZE];
                let read = body.is_some_and(|f| pread_ro(f, last_page, &mut page).unwrap_or(false));
                let mut again = [0u8; 8];
                let same = pread_ro(at.file, at.off, &mut again).unwrap_or(false)
                    && u64::from_le_bytes(again) == word;
                if !read
                    || !same
                    || page[crate::scripthash_pages::SH_PAGE_OFF_VER]
                        != crate::scripthash_pages::SH_PAGE_EXTENT_VER
                {
                    self.out.unknown += 1;
                    return;
                }
                let n = sh_page_extent_creates(&page);
                if n == 0 && self.walk_unstamped {
                    let walked = body.and_then(|f| walk_extent(f, last_page, &page));
                    let still = pread_ro(at.file, at.off, &mut again).unwrap_or(false)
                        && u64::from_le_bytes(again) == word;
                    match walked {
                        Some((creates, pages)) if still => {
                            self.out.keys_extent += 1;
                            self.out.keys_extent_walked += 1;
                            self.out.walked_pages += pages;
                            self.count_key(u32::try_from(creates).unwrap_or(u32::MAX));
                            if self.out.keys_extent_walked.is_multiple_of(WALK_NOTE_EVERY) {
                                let what = format!(
                                    "walked {} unstamped extents, {} pages",
                                    self.out.keys_extent_walked, self.out.walked_pages
                                );
                                self.note(&what);
                            }
                        }
                        _ => self.out.unknown += 1,
                    }
                } else if n == 0 {
                    self.out.keys_extent_unstamped += 1;
                } else {
                    self.out.keys_extent += 1;
                    self.count_key(n);
                }
            }
        }
    }

    /// Words of `stride` bytes at `word_off` within each record, from
    /// `first` for `n` records. Each chunk is read twice; a word that
    /// differs between the reads counts as unknown. An all-zero record is
    /// empty.
    fn records(
        &mut self,
        path: &Path,
        f: &File,
        (first, n): (u64, u64),
        (stride, word_off): (usize, usize),
        body: Option<&File>,
    ) -> Result<(), StoreError> {
        let per = (CENSUS_BUF / stride) as u64;
        let mut a = vec![0u8; per as usize * stride];
        let mut b = vec![0u8; per as usize * stride];
        let mut i = 0u64;
        while i < n {
            let take = per.min(n - i);
            let len = take as usize * stride;
            let off = first + i * stride as u64;
            let ok_a = pread_ro(f, off, &mut a[..len]).map_err(|e| StoreError::io(path, e))?;
            let ok_b = pread_ro(f, off, &mut b[..len]).map_err(|e| StoreError::io(path, e))?;
            if !ok_a || !ok_b {
                self.out.unknown += 1;
                return Ok(());
            }
            for r in 0..take as usize {
                let rec = r * stride;
                if a[rec..rec + stride] != b[rec..rec + stride] {
                    self.out.unknown += 1;
                    continue;
                }
                if a[rec..rec + stride].iter().all(|x| *x == 0) {
                    continue;
                }
                let at = WordAt {
                    file: f,
                    off: off + (rec + word_off) as u64,
                };
                self.value(word_at(&a, rec + word_off), at, body);
            }
            i += take;
        }
        Ok(())
    }

    /// An MPHF `.val`: one pack8 word per slot from offset 0.
    fn val_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            self.out.vanished += 1;
            return Ok(());
        };
        let n = file_len(&f, path)? / 8;
        self.records(path, &f, (0, n), (8, 0), body)
    }

    /// The ingest OA: `(key16 ‖ pack8)` slots after the file header.
    fn ingest_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            return Ok(());
        };
        let slot = SH_HEAD_SLOT_SIZE as u64;
        let n = file_len(&f, path)?.saturating_sub(FILE_HEADER_LEN as u64) / slot;
        self.records(
            path,
            &f,
            (FILE_HEADER_LEN as u64, n),
            (SH_HEAD_SLOT_SIZE, 16),
            body,
        )
    }

    /// A sealed sorted segment: `SHSR` header with the record count.
    fn shsr_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            self.out.vanished += 1;
            return Ok(());
        };
        let mut head = [0u8; SHSR_HEADER_LEN as usize];
        if !pread_ro(&f, 0, &mut head).map_err(|e| StoreError::io(path, e))?
            || &head[..4] != SHSR_MAGIC
        {
            return Ok(());
        }
        let slot = SH_HEAD_SLOT_SIZE as u64;
        let avail = file_len(&f, path)?.saturating_sub(SHSR_HEADER_LEN) / slot;
        let n = word_at(&head, 6).min(avail);
        self.records(
            path,
            &f,
            (SHSR_HEADER_LEN, n),
            (SH_HEAD_SLOT_SIZE, 16),
            body,
        )
    }
}

/// Overflow files that hold heads (`ingest`, `NNNNNN`, `NNNNNN.val`,
/// `NNNNNN.mphf`), each with its modification time.
type OvfListing = Vec<(String, Option<SystemTime>)>;

/// A key moves between layers only when a file appears or goes: a seal
/// writes a segment and removes the ingest, a promotion writes its L1 and
/// removes the segments. A write in place (an ingest slot, an L1 `.val`
/// word) changes one key's value and moves none, so it is not compared.
fn same_names(a: &OvfListing, b: &OvfListing) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.0 == y.0)
}

fn six_digits(n: &str) -> bool {
    n.len() == 6 && n.bytes().all(|b| b.is_ascii_digit())
}

fn ovf_listing(dir: &Path) -> Result<OvfListing, StoreError> {
    let mut out = Vec::new();
    for p in list_dir(dir)? {
        let n = file_name(&p);
        let stem = n
            .strip_suffix(".val")
            .or_else(|| n.strip_suffix(".mphf"))
            .unwrap_or(&n);
        if n != "ingest" && !six_digits(stem) {
            continue;
        }
        let mtime = std::fs::metadata(&p).and_then(|m| m.modified()).ok();
        out.push((n, mtime));
    }
    Ok(out)
}

/// `false` while a seal or a promotion is between its two steps.
///
/// A seal writes a segment from the ingest and then removes the ingest; a
/// promotion writes its L1 and then removes the segments it holds. Segments
/// and the L1 `.mphf` are written once. So an ingest not modified after the
/// newest segment or L1, or a segment not modified after the L1 `.mphf`,
/// still holds keys the newer file holds too. A time the filesystem cannot
/// give, or two writes within one timestamp tick, also read as unsettled.
fn ovf_settled(listing: &OvfListing) -> bool {
    let mtime = |pred: &dyn Fn(&str) -> bool| -> Vec<Option<SystemTime>> {
        listing
            .iter()
            .filter(|(n, _)| pred(n))
            .map(|(_, t)| *t)
            .collect()
    };
    let segments = mtime(&six_digits);
    let l1 = mtime(&|n| n.ends_with(".mphf"));
    let ingest = mtime(&|n| n == "ingest");
    let all_after = |late: &[Option<SystemTime>], early: &[Option<SystemTime>]| {
        late.iter().all(|l| {
            early
                .iter()
                .all(|e| matches!((l, e), (Some(l), Some(e)) if l > e))
        })
    };
    let written_once: Vec<_> = segments.iter().chain(&l1).copied().collect();
    all_after(&ingest, &written_once) && all_after(&segments, &l1)
}

/// Scripthash files below `store`, with their sizes.
fn sh_files(store: &Path) -> Result<Vec<(String, u64)>, StoreError> {
    let mut out = Vec::new();
    for top in list_dir(store)? {
        if !file_name(&top).starts_with("scripthash") {
            continue;
        }
        let mut stack = vec![top];
        while let Some(p) = stack.pop() {
            let Ok(meta) = std::fs::metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                stack.extend(list_dir(&p)?);
            } else {
                let rel = p
                    .strip_prefix(store)
                    .map(|r| r.to_string_lossy().into_owned())
                    .unwrap_or_default();
                out.push((rel, meta.len()));
            }
        }
    }
    out.sort();
    Ok(out)
}

fn main_heads(c: &mut Census<'_>, store: &Path) -> Result<(), StoreError> {
    let head = ShFiles::CREATES.head(store);
    let body = ShFiles::CREATES.body_dir(store);
    let mut shards: Vec<(PathBuf, PathBuf, String)> = Vec::new();
    if head.is_dir() {
        for p in list_dir(&head)? {
            let name = file_name(&p);
            if let Some(nn) = name.strip_suffix(".val") {
                let target = if body.is_dir() {
                    body.join(nn)
                } else {
                    body.clone()
                };
                shards.push((head.join(nn), target, nn.to_owned()));
            }
        }
    } else {
        shards.push((head.clone(), body.clone(), "0".to_owned()));
    }
    for (base, body_path, nn) in shards {
        let sidecar = |s: &str| {
            let mut o = base.as_os_str().to_os_string();
            o.push(s);
            PathBuf::from(o)
        };
        if !sidecar(".val").is_file() {
            continue;
        }
        if !sidecar(".packed").is_file() {
            c.out.unsealed_shards += 1;
            continue;
        }
        let f = open_ro(&body_path)?;
        c.val_file(&sidecar(".val"), f.as_ref())?;
        c.note(&format!("main shard {nn}"));
    }
    Ok(())
}

fn overflow_heads(c: &mut Census<'_>, store: &Path) -> Result<(), StoreError> {
    let dir = ShFiles::CREATES.ovf_dir(store);
    let body_path = if dir.join("body").is_file() {
        dir.join("body")
    } else {
        ShFiles::CREATES.body_dir(store)
    };
    let body = open_ro(&body_path)?;
    for attempt in 1..=OVF_TRIES {
        let saved = c.out.clone();
        let before = ovf_listing(&dir)?;
        for (name, _) in &before {
            let p = dir.join(name);
            if name == "ingest" {
                c.ingest_file(&p, body.as_ref())?;
            } else if name.ends_with(".val") {
                c.val_file(&p, body.as_ref())?;
            } else if six_digits(name) {
                c.shsr_file(&p, body.as_ref())?;
            } else {
                continue;
            }
            c.note(&format!("overflow {name} pass {attempt}"));
        }
        if ovf_settled(&before) && same_names(&ovf_listing(&dir)?, &before) {
            c.note("overflow");
            return Ok(());
        }
        c.out = saved;
        c.note(&format!(
            "overflow changed during pass {attempt}, rescanning"
        ));
        std::thread::sleep(OVF_BACKOFF * attempt);
    }
    c.out.ovf_unstable = true;
    Ok(())
}

/// Creates and pages of the list whose last page is `last`, at
/// `last_page`: the `n_fks` of every page from the list's first page along
/// the `next` links. Entries are strictly increasing across pages, so the
/// sum is the create count. `None` when a page does not read or decode, the
/// chain exceeds [`crate::scripthash::SH_PAGE_CHAIN_MAX`] pages, or it ends
/// anywhere but at `last_page`: a writer moved the list under the walk.
fn walk_extent(body: &File, last_page: u64, last: &[u8; SH_PAGE_SIZE]) -> Option<(u64, u64)> {
    use crate::scripthash_pages::{
        sh_page_first_off, sh_page_n_fks, sh_page_next, SH_PAGE_DELTA_VER, SH_PAGE_EXTENT_VER,
        SH_PAGE_OFF_VER,
    };
    let mut off = sh_page_first_off(last).ok()?;
    let mut window = vec![0u8; WALK_WINDOW];
    let mut win_off = 0u64;
    let mut win_len = 0usize;
    let mut creates = 0u64;
    let mut pages = 0u64;
    while off != 0 {
        pages += 1;
        if pages > u64::from(crate::scripthash::SH_PAGE_CHAIN_MAX) {
            return None;
        }
        let inside = off >= win_off && off - win_off + SH_PAGE_SIZE as u64 <= win_len as u64;
        if !inside {
            win_off = off;
            win_len = 0;
            while win_len < WALK_WINDOW {
                match pread_some(body, win_off + win_len as u64, &mut window[win_len..]) {
                    Ok(0) => break,
                    Ok(n) => win_len += n,
                    Err(_) => return None,
                }
            }
            if win_len < SH_PAGE_SIZE {
                return None;
            }
        }
        let at = (off - win_off) as usize;
        let page: &[u8; SH_PAGE_SIZE] = window[at..at + SH_PAGE_SIZE].try_into().ok()?;
        let ver = page[SH_PAGE_OFF_VER];
        if ver != SH_PAGE_DELTA_VER && ver != SH_PAGE_EXTENT_VER {
            return None;
        }
        creates += u64::from(sh_page_n_fks(page).ok()?);
        let next = sh_page_next(page).ok()?;
        if next == 0 && off != last_page {
            return None;
        }
        off = next;
    }
    (pages > 0).then_some((creates, pages))
}

/// Census of the scripthash index under `store` (the `store/` directory of
/// a datadir). `cold` is the store directory of `--datadir-cold`, where the
/// `input.*` files live when it is set. `progress` gets a line per shard,
/// per overflow file, and per GiB of `input.body`.
pub fn sh_census(
    store: &Path,
    cold: Option<&Path>,
    opts: ShCensusOpts,
    progress: &mut dyn FnMut(&str),
) -> Result<ShCensus, StoreError> {
    let mut c = Census {
        out: ShCensus {
            hist: vec![0; 33],
            ..ShCensus::default()
        },
        min_creates: opts.min_creates,
        walk_unstamped: opts.walk_unstamped,
        progress,
        started: Instant::now(),
    };
    main_heads(&mut c, store)?;
    overflow_heads(&mut c, store)?;
    if opts.walk_unstamped {
        let what = format!(
            "walked {} unstamped extents, {} pages",
            c.out.keys_extent_walked, c.out.walked_pages
        );
        c.note(&what);
    }
    c.out.files = sh_files(store)?;
    if opts.count_spends {
        c.out.spends = Some(count_spends(store, cold.unwrap_or(store), &mut c)?);
    }
    Ok(c.out)
}

/// A sequential reader of `[off, end)` of a file, in [`CENSUS_BUF`] reads.
struct Stream {
    file: File,
    path: PathBuf,
    buf: Vec<u8>,
    at: usize,
    len: usize,
    /// File offset of `buf[len]`.
    off: u64,
    end: u64,
}

impl Stream {
    fn open(path: PathBuf, off: u64, end: u64) -> Result<Option<Self>, StoreError> {
        let Some(file) = open_ro(&path)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            file,
            path,
            buf: vec![0u8; CENSUS_BUF],
            at: 0,
            len: 0,
            off,
            end,
        }))
    }

    /// File offset of the next unread byte.
    fn pos(&self) -> u64 {
        self.off - (self.len - self.at) as u64
    }

    /// The next `N` bytes, or `None` past `end` or the end of the file.
    fn next<const N: usize>(&mut self) -> Result<Option<[u8; N]>, StoreError> {
        if self.at + N > self.len {
            let keep = self.len - self.at;
            self.buf.copy_within(self.at..self.len, 0);
            let want = ((CENSUS_BUF - keep) as u64).min(self.end.saturating_sub(self.off)) as usize;
            let mut got = 0usize;
            while got < want {
                let n = pread_some(
                    &self.file,
                    self.off + got as u64,
                    &mut self.buf[keep + got..keep + want],
                )
                .map_err(|e| StoreError::io(&self.path, e))?;
                if n == 0 {
                    break;
                }
                got += n;
            }
            self.off += got as u64;
            self.at = 0;
            self.len = keep + got;
            if self.len < N {
                return Ok(None);
            }
        }
        let mut out = [0u8; N];
        out.copy_from_slice(&self.buf[self.at..self.at + N]);
        self.at += N;
        Ok(Some(out))
    }
}

/// Creates the spend scan covers: `class_a.synced` at the start, capped by
/// the logical `input.loc` rows.
fn spend_stamp(store: &Path, inputs: &Path) -> Result<(u64, u64), StoreError> {
    let synced = crate::tx_table::read_class_a_synced(store)?;
    let loc = inputs.join("input.loc");
    let rows = match open_ro(&loc)? {
        Some(f) => logical_len(&f, &loc)?.saturating_sub(FILE_HEADER_LEN as u64) / 2,
        None => 0,
    };
    Ok((synced.min(rows), rows))
}

/// `None` when Class A changed under the scan.
fn count_spends(
    store: &Path,
    inputs: &Path,
    c: &mut Census<'_>,
) -> Result<Option<SpendCensus>, StoreError> {
    let (stamp, loc_rows) = spend_stamp(store, inputs)?;
    let mut out = SpendCensus {
        stamp_creates: stamp,
        loc_rows,
        ..SpendCensus::default()
    };
    c.note(&format!("spends: stamp at {stamp} creates"));
    if stamp == 0 {
        return Ok(Some(out));
    }
    let header = FILE_HEADER_LEN as u64;
    let open = |dir: &Path, name: &str, end: u64| -> Result<Stream, StoreError> {
        Stream::open(dir.join(name), header, end)?
            .ok_or(StoreError::Corrupt("census: Class A file missing"))
    };
    let mut loc = open(inputs, "input.loc", header + stamp * 2)?;
    let mut cps = open(inputs, "input.off", u64::MAX)?;
    let mut body = open(inputs, "input.body", u64::MAX)?;
    let mut strong = open(store, "strong_tx.body", u64::MAX)?;
    let last_window = (stamp - 1) / INPUT_WINDOW * INPUT_WINDOW;
    let mut tail_rows = Vec::new();
    let mut bits = 0u8;
    let mut gib = 0u64;
    for i in 0..stamp {
        if i > 0 && i % INPUT_WINDOW == 0 {
            let Some(cp) = cps.next::<8>()? else {
                return Ok(None);
            };
            if u64::from_le_bytes(cp) != body.pos() {
                c.note(&format!("spends: input.off mismatch at create {i}"));
                return Ok(None);
            }
        }
        let Some(row) = loc.next::<2>()? else {
            return Ok(None);
        };
        if i >= last_window {
            tail_rows.extend_from_slice(&row);
        }
        if i % 8 == 0 {
            bits = strong.next::<1>()?.map_or(0, |b| b[0]);
        }
        let is_strong = bits >> (i % 8) & 1 == 1;
        let n_in = u16::from_le_bytes(row);
        if n_in == 0 {
            out.unstamped += 1;
            continue;
        }
        for _ in 0..n_in {
            let Some(edge) = body.next::<8>()? else {
                return Ok(None);
            };
            out.inputs += 1;
            if edge[..5].iter().any(|b| *b != 0) {
                out.spend_edges += 1;
                if is_strong {
                    out.strong_spend_edges += 1;
                }
            }
        }
        if body.pos() >> 30 > gib {
            gib = body.pos() >> 30;
            c.note(&format!(
                "spends: {gib} GiB of input.body, create {i} of {stamp}, edges {}",
                out.spend_edges
            ));
        }
    }
    c.note(&format!(
        "spends: {stamp} creates read, checking the last window"
    ));
    let mut again = vec![0u8; tail_rows.len()];
    let loc_path = inputs.join("input.loc");
    let same = open_ro(&loc_path)?.is_some_and(|f| {
        pread_ro(&f, header + last_window * 2, &mut again).unwrap_or(false) && again == tail_rows
    });
    if !same {
        c.note("spends: input.loc tail changed during the scan");
        return Ok(None);
    }
    c.note("spends: done");
    Ok(Some(out))
}

impl ShCensus {
    /// The report, one `name value` line each.
    pub fn lines(&self) -> Vec<String> {
        let mut out = Vec::new();
        let keys = self.keys_inline + self.keys_slab + self.keys_extent;
        out.push(format!("keys {keys}"));
        out.push(format!("keys_inline {}", self.keys_inline));
        out.push(format!("keys_slab {}", self.keys_slab));
        out.push(format!("keys_extent {}", self.keys_extent));
        out.push(format!(
            "keys_extent_unstamped {}",
            self.keys_extent_unstamped
        ));
        out.push(format!("keys_extent_walked {}", self.keys_extent_walked));
        out.push(format!("walked_pages {}", self.walked_pages));
        out.push(format!("creates {}", self.creates));
        out.push(format!("keys_above_min_creates {}", self.above));
        out.push(format!("unknown {}", self.unknown));
        out.push(format!("segments_vanished {}", self.vanished));
        out.push(format!("overflow_unstable {}", self.ovf_unstable));
        out.push(format!("unsealed_shards {}", self.unsealed_shards));
        for (i, n) in self.hist.iter().enumerate() {
            if *n > 0 {
                out.push(format!("creates_from_{} {n}", 1u64 << i));
            }
        }
        let total: u64 = self.files.iter().map(|(_, b)| b).sum();
        out.push(format!("scripthash_bytes {total}"));
        for (path, bytes) in &self.files {
            out.push(format!("file {path} {bytes}"));
        }
        match &self.spends {
            None => {}
            Some(None) => out.push("spends unknown (Class A rewritten during the scan)".to_owned()),
            Some(Some(s)) => {
                out.push(format!("spends_stamp_creates {}", s.stamp_creates));
                out.push(format!("spends_input_loc_rows {}", s.loc_rows));
                out.push(format!("spends_inputs {}", s.inputs));
                out.push(format!("spends_edges {}", s.spend_edges));
                out.push(format!("spends_edges_strong {}", s.strong_spend_edges));
                out.push(format!("spends_unstamped_creates {}", s.unstamped));
            }
        }
        out
    }
}

impl std::fmt::Display for ShCensus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for line in self.lines() {
            writeln!(f, "{line}")?;
        }
        Ok(())
    }
}
