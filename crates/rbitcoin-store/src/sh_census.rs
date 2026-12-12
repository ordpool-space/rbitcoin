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
//! With `large_key_spends` every key above `min_creates` gets the upper
//! bound of its spend postings: its create list is loaded and each input of
//! a strong transaction through the spend stamp whose parent is one of those
//! creates is counted (`edges`), and its spending transaction once (`txs`).
//! The bound is loose where a create transaction also pays other scripts;
//! the exact count needs every create's outputs, which this census does not
//! read. Lists load in groups of at most `group_creates` creates, one
//! `input.body` pass per group.
//!
//! Memory is fixed: at most [`CENSUS_BUF`] bytes per open stream (two for
//! a head scan, four for the spend scan), a 4 KiB page, the walk window of
//! 256 KiB, and, with `large_key_spends`, one group's table (8 bytes per
//! create) and fk bitmap, 33 histogram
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
    /// For every key above `min_creates`, the upper bound of its spend
    /// postings from `input.body` (see [`LargeKey`]).
    pub large_key_spends: bool,
    /// List every key above `min_creates` in [`ShCensus::large_keys`]
    /// without the spend scan of `large_key_spends`.
    pub list_large_keys: bool,
    /// Creates of large keys loaded per `input.body` pass, 8 bytes each.
    pub group_creates: u64,
    /// Leave no key uncounted. A main-shard head word that differs between
    /// two reads (a writer is changing it) is read again until it reads the
    /// same; one that reads the same but does not decode, or whose list
    /// does not read, is read again [`BROKEN_TRIES`] times and is then an
    /// error, as is a main shard whose `.val` is gone, shorter than its
    /// slots, or has no pack commit. In the overflow layers any of these
    /// reads the layers again until a pass reads every word the same. Off,
    /// they are counted (`unknown`, `vanished`, `unsealed_shards`,
    /// `ovf_unstable`) and the census goes on.
    pub strict: bool,
}

/// Reads of a main-shard head word that reads the same twice but does not
/// decode or whose list does not read, before a strict census
/// ([`ShCensusOpts::strict`]) reports the store corrupt.
pub const BROKEN_TRIES: u32 = 3;

/// What a census has done when it calls `pace`, counted from its start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShCensusRead {
    /// Bytes the head scan asked of the files: each chunk of head words
    /// twice, each extent's last page with its head word again, and every
    /// page of a walked extent once. Page cache hits included.
    pub read_bytes: u64,
    /// Bytes of head records passed, each once: the census position.
    pub head_bytes: u64,
}

/// Default of [`ShCensusOpts::group_creates`]: 64 Mi creates, 512 MiB.
pub const DEFAULT_GROUP_CREATES: u64 = 64 << 20;

/// Where a large key's create list lives.
#[derive(Clone, Debug, PartialEq, Eq)]
enum ListAt {
    Slab { body: PathBuf, class: u8, off: u64 },
    Extent { body: PathBuf, last_page: u64 },
}

/// A listed key's head word read again ([`LargeKey::now`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyNow {
    /// The word names a list of the key: where it is now.
    Listed(LargeKey),
    /// The word differed between two reads: a writer is changing it.
    Unstable,
    /// The file or the word is gone, the record holds another key, or the
    /// word names no slab or extent.
    Gone,
}

/// One key above `min_creates` and the upper bound of its spend postings.
///
/// `edges_upper` counts the inputs of strong transactions whose parent is
/// one of the key's create transactions; `spend_txs_upper` counts those
/// spending transactions once each. Both are upper bounds: the parent
/// output of such an input can pay another script. `None` when the key's
/// list could not be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LargeKey {
    pub creates: u32,
    pub edges_upper: Option<u64>,
    pub spend_txs_upper: Option<u64>,
    list: ListAt,
    /// The head file and byte offset of the key's head word.
    word: (PathBuf, u64),
    /// The record bytes in front of the word: the 16-byte key of an
    /// overflow ingest or segment slot, empty for an MPHF `.val` word.
    word_key: Vec<u8>,
}

impl LargeKey {
    /// Where the census found the key: its list and its head word, as
    /// `list=slab:<body>:<class>:<off>` or `list=extent:<body>:<last_page>`,
    /// then `word=<head file>@<offset>`. Paths are as the census opened them.
    pub fn describe(&self) -> String {
        let list = match &self.list {
            ListAt::Slab { body, class, off } => {
                format!("slab:{}:{class}:{off}", body.display())
            }
            ListAt::Extent { body, last_page } => {
                format!("extent:{}:{last_page}", body.display())
            }
        };
        format!("list={list} word={}@{}", self.word.0.display(), self.word.1)
    }

    /// The file and byte offset of the key's head word.
    pub fn word(&self) -> (&Path, u64) {
        (&self.word.0, self.word.1)
    }

    /// The 16-byte key in front of the word in an ingest or segment
    /// record; empty for a word of an MPHF `.val` (a main shard or the
    /// L1), which is found by its slot alone.
    pub fn word_key(&self) -> &[u8] {
        &self.word_key
    }

    /// The key where its head word names it now: the word at the census's
    /// position read twice and the same both times, behind the same record
    /// key, and its slab or extent in the same body file; an extent's last
    /// page is read between two reads of the word. A list that grew into
    /// another slab class or past a page since the census is found there,
    /// with the creates it holds now.
    /// `None` when the reads differ, the record key changed (a seal or a
    /// promotion moved the key to another layer), the word names no slab or
    /// extent, or the page does not read.
    pub fn current(&self) -> Option<LargeKey> {
        match self.now() {
            KeyNow::Listed(k) => Some(k),
            _ => None,
        }
    }

    /// Whether `self` and `other` name one list at one place: the same
    /// word value read at the same head word.
    pub fn same_list(&self, other: &LargeKey) -> bool {
        self.word == other.word && self.list == other.list
    }

    /// [`Self::current`], telling a word in flux from a word that holds no
    /// list of the key any more.
    pub fn now(&self) -> KeyNow {
        let body = match &self.list {
            ListAt::Slab { body, .. } | ListAt::Extent { body, .. } => body.clone(),
        };
        let Ok(f) = File::open(&self.word.0) else {
            return KeyNow::Gone;
        };
        let klen = self.word_key.len() as u64;
        let Some(start) = self.word.1.checked_sub(klen) else {
            return KeyNow::Gone;
        };
        let mut a = vec![0u8; self.word_key.len() + 8];
        let mut b = vec![0u8; a.len()];
        match (pread_ro(&f, start, &mut a), pread_ro(&f, start, &mut b)) {
            (Ok(true), Ok(true)) if a == b => {}
            (Ok(true), Ok(true)) => return KeyNow::Unstable,
            _ => return KeyNow::Gone,
        }
        if a[..self.word_key.len()] != self.word_key[..] {
            return KeyNow::Gone;
        }
        let word = word_at(&a, self.word_key.len());
        let Ok(value) = unpack8(word) else {
            return KeyNow::Gone;
        };
        let (creates, list) = match value {
            ShHeadValue::Slab { used, class, off } => {
                (u32::from(used), ListAt::Slab { body, class, off })
            }
            ShHeadValue::Extent { last_page } => {
                let Ok(bf) = File::open(&body) else {
                    return KeyNow::Gone;
                };
                let mut page = [0u8; SH_PAGE_SIZE];
                if !pread_ro(&bf, last_page, &mut page).unwrap_or(false) {
                    return KeyNow::Gone;
                }
                let mut again = [0u8; 8];
                if !pread_ro(&f, self.word.1, &mut again).unwrap_or(false)
                    || u64::from_le_bytes(again) != word
                {
                    return KeyNow::Unstable;
                }
                // An unstamped page counts none; the census's count stands.
                let n = match sh_page_extent_creates(&page) {
                    0 => self.creates,
                    n => n,
                };
                (n, ListAt::Extent { body, last_page })
            }
            _ => return KeyNow::Gone,
        };
        KeyNow::Listed(LargeKey {
            creates,
            edges_upper: self.edges_upper,
            spend_txs_upper: self.spend_txs_upper,
            list,
            word: self.word.clone(),
            word_key: self.word_key.clone(),
        })
    }

    /// The key's create fks, oldest first, read from its list as the census
    /// found it. `None` when the list does not read.
    pub fn create_fks(&self) -> Option<Vec<rbitcoin_primitives::Fk>> {
        load_list(&self.list)
    }

    /// The oldest fks of the key's list: the slab, or the first page of the
    /// extent. `None` when the list does not read.
    pub fn first_create_fks(&self) -> Option<Vec<rbitcoin_primitives::Fk>> {
        match &self.list {
            ListAt::Slab { .. } => load_list(&self.list),
            ListAt::Extent { body, last_page } => {
                let f = File::open(body).ok()?;
                let mut page = [0u8; SH_PAGE_SIZE];
                if !pread_ro(&f, *last_page, &mut page).ok()? {
                    return None;
                }
                let first = crate::scripthash_pages::sh_page_first_off(&page).ok()?;
                if first != *last_page && !pread_ro(&f, first, &mut page).ok()? {
                    return None;
                }
                let mut out = Vec::new();
                crate::scripthash_pages::sh_page_entries_into(&page, &mut out).ok()?;
                Some(out)
            }
        }
    }
}

/// The large-key spend scan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LargeSpends {
    /// Creates (spending transactions) covered, as in [`SpendCensus`].
    pub stamp_creates: u64,
    /// `input.body` passes, one per group of keys.
    pub groups: u64,
    /// `false` when Class A changed under a pass: no key has numbers then.
    pub complete: bool,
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
    /// Main-shard head words a strict census ([`ShCensusOpts::strict`])
    /// read again: once per read that differed from the one before it, or
    /// that read the same and did not decode or list.
    pub reread: u64,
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
    /// Keys above `min_creates`, by create count, with `large_key_spends`.
    pub large_keys: Vec<LargeKey>,
    pub large_spends: Option<LargeSpends>,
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

/// What one read of a head record gave.
#[derive(Clone, Copy, Debug)]
enum WordRead {
    /// Counted, listed when large, or empty.
    Counted,
    /// The word differed between two reads: a writer is changing it.
    Unstable,
    /// The word read the same, and it or its list does not read.
    Broken(&'static str),
}

/// A head record: its file, its offset, its length and the offset of the
/// word within it.
#[derive(Clone, Copy)]
struct Rec<'a> {
    path: &'a Path,
    file: &'a File,
    off: u64,
    stride: usize,
    word_off: usize,
}

/// Where a head word lives, so it can be read again after its page.
#[derive(Clone, Copy)]
struct WordAt<'a> {
    path: &'a Path,
    file: &'a File,
    off: u64,
    /// The record bytes in front of the word ([`LargeKey::current`]).
    key: &'a [u8],
}

struct Census<'a> {
    out: ShCensus,
    min_creates: u32,
    walk_unstamped: bool,
    collect_large: bool,
    strict: bool,
    /// Strict, in the main shards: read a record again until it settles.
    /// Strict in the overflow layers, `unstable` is set instead and the
    /// layers are read again.
    retry_records: bool,
    /// A strict overflow pass met a word that did not read the same twice,
    /// a file gone or short, or a list that did not read.
    unstable: bool,
    /// Body file of the head words being read.
    cur_body: PathBuf,
    progress: &'a mut dyn FnMut(&str),
    started: Instant,
    /// Bytes the head scan has read so far, for `pace`.
    read_bytes: u64,
    /// Bytes of head records passed so far, for `pace`.
    head_bytes: u64,
    /// Called after each chunk of head words; `false` stops the census.
    pace: &'a mut dyn FnMut(ShCensusRead) -> bool,
}

impl<'a> Census<'a> {
    fn new(
        opts: ShCensusOpts,
        progress: &'a mut dyn FnMut(&str),
        pace: &'a mut dyn FnMut(ShCensusRead) -> bool,
    ) -> Self {
        Census {
            out: ShCensus {
                hist: vec![0; 33],
                ..ShCensus::default()
            },
            min_creates: opts.min_creates,
            walk_unstamped: opts.walk_unstamped,
            collect_large: opts.large_key_spends || opts.list_large_keys,
            strict: opts.strict,
            retry_records: false,
            unstable: false,
            cur_body: PathBuf::new(),
            progress,
            started: Instant::now(),
            read_bytes: 0,
            head_bytes: 0,
            pace,
        }
    }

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

    fn note_large(&mut self, creates: u32, at: &WordAt<'_>, list: impl FnOnce(PathBuf) -> ListAt) {
        if self.collect_large && creates > self.min_creates {
            self.out.large_keys.push(LargeKey {
                creates,
                edges_upper: None,
                spend_txs_upper: None,
                list: list(self.cur_body.clone()),
                word: (at.path.to_path_buf(), at.off),
                word_key: at.key.to_vec(),
            });
        }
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
    fn value(&mut self, word: u64, at: WordAt<'_>, body: Option<&File>) -> WordRead {
        let Ok(val) = unpack8(word) else {
            return WordRead::Broken("sh-census: head word does not decode");
        };
        match val {
            ShHeadValue::Empty => {}
            ShHeadValue::Inline { used, .. } => {
                self.out.keys_inline += 1;
                self.count_key(u32::from(used));
            }
            ShHeadValue::Slab { used, class, off } => {
                self.out.keys_slab += 1;
                self.count_key(u32::from(used));
                self.note_large(u32::from(used), &at, |body| ListAt::Slab {
                    body,
                    class,
                    off,
                });
            }
            ShHeadValue::Extent { last_page } => {
                let mut page = [0u8; SH_PAGE_SIZE];
                let read = body.is_some_and(|f| pread_ro(f, last_page, &mut page).unwrap_or(false));
                self.read_bytes += SH_PAGE_SIZE as u64 + 8;
                let mut again = [0u8; 8];
                let same = pread_ro(at.file, at.off, &mut again).unwrap_or(false)
                    && u64::from_le_bytes(again) == word;
                if !same {
                    return WordRead::Unstable;
                }
                if !read
                    || page[crate::scripthash_pages::SH_PAGE_OFF_VER]
                        != crate::scripthash_pages::SH_PAGE_EXTENT_VER
                {
                    return WordRead::Broken("sh-census: extent's last page does not read");
                }
                let n = sh_page_extent_creates(&page);
                if n == 0 && self.walk_unstamped {
                    let walked = body.and_then(|f| walk_extent(f, last_page, &page));
                    let still = pread_ro(at.file, at.off, &mut again).unwrap_or(false)
                        && u64::from_le_bytes(again) == word;
                    match walked {
                        Some((creates, pages)) if still => {
                            self.read_bytes += pages * SH_PAGE_SIZE as u64;
                            self.out.keys_extent += 1;
                            self.out.keys_extent_walked += 1;
                            self.out.walked_pages += pages;
                            let creates = u32::try_from(creates).unwrap_or(u32::MAX);
                            self.count_key(creates);
                            self.note_large(creates, &at, |body| ListAt::Extent {
                                body,
                                last_page,
                            });
                            if self.out.keys_extent_walked.is_multiple_of(WALK_NOTE_EVERY) {
                                let what = format!(
                                    "walked {} unstamped extents, {} pages",
                                    self.out.keys_extent_walked, self.out.walked_pages
                                );
                                self.note(&what);
                            }
                        }
                        Some(_) => return WordRead::Unstable,
                        None if !still => return WordRead::Unstable,
                        None => {
                            return WordRead::Broken("sh-census: extent's page chain does not read")
                        }
                    }
                } else if n == 0 {
                    self.out.keys_extent_unstamped += 1;
                } else {
                    self.out.keys_extent += 1;
                    self.count_key(n);
                    self.note_large(n, &at, |body| ListAt::Extent { body, last_page });
                }
            }
        }
        WordRead::Counted
    }

    /// A record read twice as `a` and `b`, at `r`: its word counted, or how
    /// the read failed.
    fn read_record(&mut self, r: Rec<'_>, a: &[u8], b: &[u8], body: Option<&File>) -> WordRead {
        if a != b {
            return WordRead::Unstable;
        }
        if a.iter().all(|x| *x == 0) {
            return WordRead::Counted;
        }
        let at = WordAt {
            path: r.path,
            file: r.file,
            off: r.off + r.word_off as u64,
            key: &a[..r.word_off],
        };
        self.value(word_at(a, r.word_off), at, body)
    }

    /// A read of the census that did not count a word: `unknown` without
    /// [`ShCensusOpts::strict`]; strict, the overflow pass is marked
    /// unstable, or the error a main shard ends with.
    fn missed(&mut self, what: &'static str) -> Result<(), StoreError> {
        if !self.strict {
            self.out.unknown += 1;
            Ok(())
        } else if self.retry_records {
            Err(StoreError::Corrupt(what))
        } else {
            self.unstable = true;
            Ok(())
        }
    }

    /// A file of the census gone before it was opened: `vanished` without
    /// [`ShCensusOpts::strict`], else as [`Self::missed`].
    fn gone(&mut self) -> Result<(), StoreError> {
        if self.strict {
            self.missed("sh-census: main shard head file is gone")
        } else {
            self.out.vanished += 1;
            Ok(())
        }
    }

    fn pace_now(&mut self) -> bool {
        let read = ShCensusRead {
            read_bytes: self.read_bytes,
            head_bytes: self.head_bytes,
        };
        (self.pace)(read)
    }

    /// One record of a chunk, first read as `a` and `b`. A read that does
    /// not count its word is `unknown` without [`ShCensusOpts::strict`].
    /// Strict in the overflow layers it marks the pass unstable. Strict in
    /// a main shard the record is read again: until it reads the same
    /// twice, and at most [`BROKEN_TRIES`] times while it reads the same but
    /// is broken, which is then an error.
    fn record(
        &mut self,
        r: Rec<'_>,
        a: &[u8],
        b: &[u8],
        body: Option<&File>,
    ) -> Result<(), StoreError> {
        let mut outcome = self.read_record(r, a, b, body);
        let (mut broken, mut tries) = (0u32, 0u32);
        let len = r.stride;
        let (mut a2, mut b2) = (vec![0u8; len], vec![0u8; len]);
        loop {
            let what = match outcome {
                WordRead::Counted => return Ok(()),
                WordRead::Unstable => "sh-census: head word does not read the same twice",
                WordRead::Broken(what) => {
                    broken += 1;
                    what
                }
            };
            if !self.strict || !self.retry_records {
                return self.missed(what);
            }
            if broken >= BROKEN_TRIES {
                return Err(StoreError::Corrupt(what));
            }
            tries += 1;
            self.out.reread += 1;
            std::thread::sleep(OVF_BACKOFF * tries.min(5));
            if !self.pace_now() {
                return Err(StoreError::Cancelled("sh-census"));
            }
            let ok_a = pread_ro(r.file, r.off, &mut a2).map_err(|e| StoreError::io(r.path, e))?;
            let ok_b = pread_ro(r.file, r.off, &mut b2).map_err(|e| StoreError::io(r.path, e))?;
            self.read_bytes += 2 * len as u64;
            if !ok_a || !ok_b {
                return Err(StoreError::Corrupt(
                    "sh-census: head file shorter than its records",
                ));
            }
            outcome = self.read_record(r, &a2, &b2, body);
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
            self.read_bytes += 2 * len as u64;
            if !ok_a || !ok_b {
                return self.missed("sh-census: head file shorter than its records");
            }
            for r in 0..take as usize {
                let rec = r * stride;
                let at = Rec {
                    path,
                    file: f,
                    off: off + rec as u64,
                    stride,
                    word_off,
                };
                self.record(at, &a[rec..rec + stride], &b[rec..rec + stride], body)?;
            }
            i += take;
            self.head_bytes += len as u64;
            let read = ShCensusRead {
                read_bytes: self.read_bytes,
                head_bytes: self.head_bytes,
            };
            if !(self.pace)(read) {
                return Err(StoreError::Cancelled("sh-census"));
            }
        }
        Ok(())
    }

    /// An MPHF `.val`: one pack8 word per slot from offset 0.
    fn val_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            return self.gone();
        };
        let n = file_len(&f, path)? / 8;
        self.records(path, &f, (0, n), (8, 0), body)
    }

    /// [`Self::val_file`] from slot `start`, in runs of `cp.every_slots`
    /// slots. After each run, and once at the end of the shard, the large
    /// keys found since the last checkpoint go to `cp.at` with the slot to
    /// read next; `false` from it ends the census with `Cancelled`.
    fn val_file_checkpointed(
        &mut self,
        path: &Path,
        body: Option<&File>,
        shard: &str,
        start: u64,
        cp: &mut ShCensusCheckpoints<'_>,
    ) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            return self.gone();
        };
        let n = file_len(&f, path)? / 8;
        let every = cp.every_slots.max(1);
        let mut at = start.min(n);
        loop {
            let take = every.min(n - at);
            if take > 0 {
                self.records(path, &f, (at * 8, take), (8, 0), body)?;
            }
            at += take;
            let found = std::mem::take(&mut self.out.large_keys);
            let pos = ShCensusPos {
                shard: shard.to_owned(),
                slot: at,
            };
            if !(cp.at)(&pos, found)? {
                return Err(StoreError::Cancelled("sh-census"));
            }
            if at >= n {
                return Ok(());
            }
        }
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
            return self.gone();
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

/// The main shards of the create index in reading order: the shard's base
/// path (`scripthash.head/NN`), its body file, and its name.
fn main_shard_paths(store: &Path) -> Result<Vec<(PathBuf, PathBuf, String)>, StoreError> {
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
    Ok(shards)
}

fn sidecar(base: &Path, s: &str) -> PathBuf {
    let mut o = base.as_os_str().to_os_string();
    o.push(s);
    PathBuf::from(o)
}

fn main_heads(c: &mut Census<'_>, store: &Path) -> Result<(), StoreError> {
    main_heads_from(c, store, None)
}

/// [`main_heads`] from `cp.from` on, handing the large keys to `cp.at`
/// after each `cp.every_slots` slots and at the end of each shard.
fn main_heads_from(
    c: &mut Census<'_>,
    store: &Path,
    mut cp: Option<&mut ShCensusCheckpoints<'_>>,
) -> Result<(), StoreError> {
    let from = cp.as_ref().and_then(|cp| cp.from.clone());
    c.retry_records = true;
    let read = main_shards_read(c, store, from, &mut cp);
    c.retry_records = false;
    read
}

fn main_shards_read(
    c: &mut Census<'_>,
    store: &Path,
    from: Option<ShCensusPos>,
    cp: &mut Option<&mut ShCensusCheckpoints<'_>>,
) -> Result<(), StoreError> {
    for (base, body_path, nn) in main_shard_paths(store)? {
        if !sidecar(&base, ".val").is_file() {
            continue;
        }
        if !sidecar(&base, ".packed").is_file() {
            if c.strict {
                return Err(StoreError::Corrupt(
                    "sh-census: main shard without a pack commit",
                ));
            }
            c.out.unsealed_shards += 1;
            continue;
        }
        let start = match &from {
            Some(p) if nn < p.shard => continue,
            Some(p) if nn == p.shard => p.slot,
            _ => 0,
        };
        let f = open_ro(&body_path)?;
        c.cur_body = body_path.clone();
        let val = sidecar(&base, ".val");
        match cp.as_deref_mut() {
            None => c.val_file(&val, f.as_ref())?,
            Some(cp) => c.val_file_checkpointed(&val, f.as_ref(), &nn, start, cp)?,
        }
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
    c.cur_body = body_path.clone();
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if attempt > OVF_TRIES && !c.strict {
            break;
        }
        let saved = c.out.clone();
        c.unstable = false;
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
        if !c.unstable && ovf_settled(&before) && same_names(&ovf_listing(&dir)?, &before) {
            c.note("overflow");
            return Ok(());
        }
        c.out = saved;
        c.note(&format!(
            "overflow changed during pass {attempt}, rescanning"
        ));
        std::thread::sleep(OVF_BACKOFF * attempt.min(OVF_TRIES));
        if !c.pace_now() {
            return Err(StoreError::Cancelled("sh-census"));
        }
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
    walk_pages(body, last_page, last, None)
}

/// [`walk_extent`], also decoding every page's fks into `fks` when given.
fn walk_pages(
    body: &File,
    last_page: u64,
    last: &[u8; SH_PAGE_SIZE],
    mut fks: Option<&mut Vec<rbitcoin_primitives::Fk>>,
) -> Option<(u64, u64)> {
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
        if let Some(out) = fks.as_deref_mut() {
            crate::scripthash_pages::sh_page_entries_into(page, out).ok()?;
        }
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
    sh_census_paced(store, cold, opts, progress, &mut |_| true)
}

/// [`sh_census`] with `pace` called after each chunk of head words with what
/// the head scan has read so far. It may sleep to hold a read budget;
/// returning `false` ends the census with `Cancelled`.
pub fn sh_census_paced(
    store: &Path,
    cold: Option<&Path>,
    opts: ShCensusOpts,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(ShCensusRead) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut c = Census::new(opts, progress, pace);
    main_heads(&mut c, store)?;
    overflow_heads(&mut c, store)?;
    if opts.walk_unstamped {
        let what = format!(
            "walked {} unstamped extents, {} pages",
            c.out.keys_extent_walked, c.out.walked_pages
        );
        c.note(&what);
    }
    c.out.large_keys.sort_by_key(|k| k.creates);
    c.out.files = sh_files(store)?;
    if opts.count_spends {
        c.out.spends = Some(count_spends(store, cold.unwrap_or(store), &mut c)?);
    }
    if opts.large_key_spends {
        large_key_spends(
            store,
            cold.unwrap_or(store),
            &mut c,
            opts.group_creates.max(1),
        )?;
    }
    Ok(c.out)
}

/// A sealed main shard of the create index (`.val` and `.packed` present),
/// as the resumable census reads them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShCensusShard {
    /// `NN` below `scripthash.head`, or `0` for a single head.
    pub name: String,
    /// Bytes of the `.val` file: 8 per slot.
    pub val_bytes: u64,
    /// Modification time of the `.packed` mark in nanoseconds since the
    /// epoch, 0 when the filesystem gives none. A seal writes the mark
    /// once, so the same name with another time is another shard.
    pub packed_ns: u64,
}

/// The sealed main shards in reading order.
pub fn sh_census_main_shards(store: &Path) -> Result<Vec<ShCensusShard>, StoreError> {
    let mut out = Vec::new();
    for (base, _, name) in main_shard_paths(store)? {
        let val = sidecar(&base, ".val");
        let packed = sidecar(&base, ".packed");
        let (Ok(v), Ok(p)) = (std::fs::metadata(&val), std::fs::metadata(&packed)) else {
            continue;
        };
        let packed_ns = p
            .modified()
            .ok()
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
        out.push(ShCensusShard {
            name,
            val_bytes: v.len(),
            packed_ns,
        });
    }
    Ok(out)
}

/// Where a resumable census of the main shards stands: the shard and the
/// slot it reads next. A slot at the shard's end means the shard is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShCensusPos {
    pub shard: String,
    pub slot: u64,
}

/// Checkpoints of [`sh_census_main_resumable`].
pub struct ShCensusCheckpoints<'a> {
    /// Start here; `None` starts at the first shard.
    pub from: Option<ShCensusPos>,
    /// Slots read between two checkpoints.
    pub every_slots: u64,
    /// Gets the position and the keys above `min_creates` found since the
    /// last checkpoint. `false` ends the census with `Cancelled`.
    pub at: &'a mut ShCensusCheckpointFn<'a>,
}

/// The callback of [`ShCensusCheckpoints::at`].
pub type ShCensusCheckpointFn<'a> =
    dyn FnMut(&ShCensusPos, Vec<LargeKey>) -> Result<bool, StoreError> + 'a;

/// The main shards only, from `cp.from` on, with the large keys handed to
/// `cp.at` at each checkpoint instead of collected in the result. `pace`
/// as in [`sh_census_paced`]. Needs `list_large_keys`.
pub fn sh_census_main_resumable(
    store: &Path,
    opts: ShCensusOpts,
    cp: &mut ShCensusCheckpoints<'_>,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(ShCensusRead) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut c = Census::new(opts, progress, pace);
    main_heads_from(&mut c, store, Some(cp))?;
    Ok(c.out)
}

/// The overflow layers only (ingest, L0 segments, L1), as
/// [`sh_census_paced`] reads them after the main shards.
pub fn sh_census_overflow_paced(
    store: &Path,
    opts: ShCensusOpts,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(ShCensusRead) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut c = Census::new(opts, progress, pace);
    overflow_heads(&mut c, store)?;
    c.out.large_keys.sort_by_key(|k| k.creates);
    Ok(c.out)
}

/// Bytes of the overflow head files the census reads.
pub fn sh_census_overflow_bytes(store: &Path) -> Result<u64, StoreError> {
    let dir = ShFiles::CREATES.ovf_dir(store);
    let mut total = 0u64;
    for (name, _) in ovf_listing(&dir)? {
        if name.ends_with(".mphf") {
            continue;
        }
        if let Ok(m) = std::fs::metadata(dir.join(&name)) {
            total = total.saturating_add(m.len());
        }
    }
    Ok(total)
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
    scan_edges(store, inputs, c, (stamp, loc_rows), &mut |_, _, _| {})
}

/// One pass over the inputs of creates `1..=stamp`, in create order:
/// `edge(child_fk, strong, parent_fk)` for each input with a parent.
/// `None` when Class A changed under the pass.
fn scan_edges(
    store: &Path,
    inputs: &Path,
    c: &mut Census<'_>,
    (stamp, loc_rows): (u64, u64),
    edge: &mut dyn FnMut(u64, bool, u64),
) -> Result<Option<SpendCensus>, StoreError> {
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
            let Some(e) = body.next::<8>()? else {
                return Ok(None);
            };
            out.inputs += 1;
            let mut parent = [0u8; 8];
            parent[..5].copy_from_slice(&e[..5]);
            let parent = u64::from_le_bytes(parent);
            if parent != 0 {
                out.spend_edges += 1;
                if is_strong {
                    out.strong_spend_edges += 1;
                }
                edge(i + 1, is_strong, parent);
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

/// The create fks of a large key's list, or `None` when it does not read.
fn load_list(list: &ListAt) -> Option<Vec<rbitcoin_primitives::Fk>> {
    match list {
        ListAt::Slab { body, class, off } => {
            let f = File::open(body).ok()?;
            let mut buf = vec![0u8; crate::scripthash_layout::slab_bytes(*class) as usize];
            if !pread_ro(&f, *off, &mut buf).ok()? {
                return None;
            }
            let mut out = Vec::new();
            crate::scripthash_slabs::decode_slab_payload_into(&buf, &mut out).ok()?;
            Some(out)
        }
        ListAt::Extent { body, last_page } => {
            let f = File::open(body).ok()?;
            let mut last = [0u8; SH_PAGE_SIZE];
            if !pread_ro(&f, *last_page, &mut last).ok()? {
                return None;
            }
            let mut out = Vec::new();
            walk_pages(&f, *last_page, &last, Some(&mut out))?;
            Some(out)
        }
    }
}

/// Upper bounds of the spend postings of every key above `min_creates`.
///
/// Keys go in groups of at most `group_creates` creates (a larger key is a
/// group of its own), smallest first. A group's lists become one sorted
/// table of `fk << 16 | key`, 8 bytes per create, plus a bitmap over the
/// fks so an input whose parent is in no list costs one bit test. Each
/// group is one pass over `input.body` through the same stamp, taken once.
/// Memory: `8 × group_creates` bytes, `max fk / 8` bytes of bitmap, and
/// 24 bytes per key.
fn large_key_spends(
    store: &Path,
    inputs: &Path,
    c: &mut Census<'_>,
    group_creates: u64,
) -> Result<(), StoreError> {
    let stamp = spend_stamp(store, inputs)?;
    let mut scan = LargeSpends {
        stamp_creates: stamp.0,
        complete: true,
        ..LargeSpends::default()
    };
    let n = c.out.large_keys.len();
    let mut start = 0usize;
    while start < n {
        let mut end = start;
        let mut sum = 0u64;
        while end < n
            && end - start < usize::from(u16::MAX)
            && (end == start || sum + u64::from(c.out.large_keys[end].creates) <= group_creates)
        {
            sum += u64::from(c.out.large_keys[end].creates);
            end += 1;
        }
        let mut table: Vec<u64> = Vec::with_capacity(sum as usize);
        let mut readable = vec![false; end - start];
        for (j, k) in c.out.large_keys[start..end].iter().enumerate() {
            if let Some(fks) = load_list(&k.list) {
                readable[j] = true;
                table.extend(fks.iter().map(|fk| fk.0 << 16 | j as u64));
            }
        }
        table.sort_unstable();
        let max_fk = table.last().map_or(0, |e| e >> 16);
        let mut bits = vec![0u64; (max_fk / 64 + 1) as usize];
        for e in &table {
            let fk = e >> 16;
            bits[(fk / 64) as usize] |= 1 << (fk % 64);
        }
        let mut edges = vec![0u64; end - start];
        let mut txs = vec![0u64; end - start];
        let mut last_child = vec![0u64; end - start];
        c.note(&format!(
            "large keys {}..{} of {n}: {sum} creates loaded, scanning input.body",
            start + 1,
            end
        ));
        let mut on_edge = |child: u64, strong: bool, parent: u64| {
            if !strong || parent > max_fk || bits[(parent / 64) as usize] >> (parent % 64) & 1 == 0
            {
                return;
            }
            let from = table.partition_point(|e| e >> 16 < parent);
            for e in &table[from..] {
                if e >> 16 != parent {
                    break;
                }
                let j = (e & 0xffff) as usize;
                edges[j] += 1;
                if last_child[j] != child {
                    last_child[j] = child;
                    txs[j] += 1;
                }
            }
        };
        let done = scan_edges(store, inputs, c, stamp, &mut on_edge)?;
        scan.groups += 1;
        if done.is_none() {
            scan.complete = false;
            for k in &mut c.out.large_keys {
                k.edges_upper = None;
                k.spend_txs_upper = None;
            }
            break;
        }
        for (j, k) in c.out.large_keys[start..end].iter_mut().enumerate() {
            if readable[j] {
                k.edges_upper = Some(edges[j]);
                k.spend_txs_upper = Some(txs[j]);
            }
        }
        start = end;
    }
    c.out.large_spends = Some(scan);
    Ok(())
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
        self.large_lines(&mut out);
        out
    }

    /// The large-key lines, when the large-key scan ran.
    fn large_lines(&self, out: &mut Vec<String>) {
        if let Some(scan) = &self.large_spends {
            out.push(format!("large_keys {}", self.large_keys.len()));
            out.push(format!("large_spends_stamp_creates {}", scan.stamp_creates));
            out.push(format!("large_spends_groups {}", scan.groups));
            if !scan.complete {
                out.push("large_spends unknown (Class A rewritten during a pass)".to_owned());
                return;
            }
            let (mut edges, mut txs, mut unreadable) = (0u64, 0u64, 0u64);
            for k in &self.large_keys {
                match (k.edges_upper, k.spend_txs_upper) {
                    (Some(e), Some(t)) => {
                        edges += e;
                        txs += t;
                        out.push(format!("large_key {} {e} {t}", k.creates));
                    }
                    _ => {
                        unreadable += 1;
                        out.push(format!("large_key {} unknown unknown", k.creates));
                    }
                }
            }
            out.push(format!("large_spend_edges_upper {edges}"));
            out.push(format!("large_spend_txs_upper {txs}"));
            out.push(format!("large_keys_unreadable {unreadable}"));
        }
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
