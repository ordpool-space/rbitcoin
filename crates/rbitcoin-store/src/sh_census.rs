//! Read-only scan of the scripthash index of a store directory for keys
//! above a create threshold ([`LargeKey`]).
//!
//! It takes no lock and writes nothing. Every file is opened read-only and
//! read with positional reads, so it runs beside a node that keeps
//! writing. What that writer can do meanwhile, and what the census does
//! about it:
//!
//! - Head words are read twice, and an extent's last page between two
//!   reads of its head word. In a main shard a word that differs between
//!   the reads is read again until it reads the same; one that reads the
//!   same and does not decode, or whose list does not read, is read again
//!   [`BROKEN_TRIES`] times and is then an error, as is a main shard whose
//!   `.val` is gone, not the length of its slots, or has no pack commit.
//! - The overflow layers (ingest, L0 segments, L1) are read again when any
//!   word of theirs does not read, or when a file of theirs appears or
//!   goes during the pass: a key can then be missed or counted in two
//!   layers. A pass that starts between the two steps of a seal or a
//!   promotion is read again the same way (`ovf_settled`). A word that
//!   reads the same and is broken in [`BROKEN_TRIES`] passes after each
//!   other is an error, as in a main shard, and so is a file that stays
//!   without a header, its `.mphf` or its `.val`, or another length than
//!   its header counts.
//! - An extent page without a stamped count has its page chain walked. A
//!   chain that does not decode or does not end at the last page reads as
//!   a list that does not read.
//!
//! Memory is fixed: two buffers of [`CENSUS_BUF`] bytes, a page of the
//! index, the walk window of 256 KiB, and the list of large keys.

use crate::bdz::{HEADER_LEN3, MAGIC3};
use crate::error::StoreError;
use crate::file::FILE_HEADER_LEN;
use crate::io_handle::IoHandle;
use crate::scripthash::ShFiles;
use crate::scripthash_layout::{unpack8, ShHeadValue, SH_HEAD_SLOT_SIZE};
use crate::scripthash_mphf::{MixKey, MIX_FOOTER_LEN};
use crate::scripthash_pages::{sh_page_extent_creates, SH_PAGE_SIZE};
use std::collections::HashSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

/// Bytes read per positional read of a sequential scan.
pub const CENSUS_BUF: usize = 1 << 20;
/// Wait before the next read or pass, times its number (at most 5).
const OVF_BACKOFF: Duration = Duration::from_millis(200);
/// Passes over the same overflow files after which they count as settled
/// whatever their times say. A copied or restored store has times that never
/// show the order the files were written in, and the two steps of a seal or
/// a promotion are not this many passes apart. Should a writer still stand
/// between the two, both layers hold the same keys: their large lists are
/// listed once, and `keys` and `creates` count them twice.
const OVF_UNCHANGED_PASSES: u32 = 4;
/// Header of a sealed sorted segment (`SHSR`): magic, version, count at 6.
const SHSR_HEADER_LEN: u64 = 32;
const SHSR_MAGIC: &[u8; 4] = b"SHSR";
/// Bytes read at once while walking an extent's page chain. An extent's
/// pages are contiguous, so one read usually covers many of them.
const WALK_WINDOW: usize = 256 << 10;
/// Reads of a main-shard head word that reads the same twice but does not
/// decode or whose list does not read, before the census reports the store
/// corrupt. An overflow word has as many passes.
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

/// Where a large key's create list lives.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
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
    /// The word holds an empty or an inline list.
    Small,
    /// The file or the word is gone, the record holds another key, or the
    /// word names no slab or extent.
    Gone,
}

/// One key above `min_creates`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LargeKey {
    pub creates: u32,
    list: ListAt,
    /// The head file and byte offset of the key's head word.
    word: (PathBuf, u64),
    /// The record bytes in front of the word: the 16-byte key of an
    /// overflow ingest or segment slot, empty for an MPHF `.val` word.
    word_key: Vec<u8>,
}

impl LargeKey {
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
            ShHeadValue::Empty | ShHeadValue::Inline { .. } => return KeyNow::Small,
        };
        KeyNow::Listed(LargeKey {
            creates,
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

/// What a census read ([`sh_census_main_resumable`], [`sh_census_overflow_paced`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShCensus {
    /// Keys with a create.
    pub keys: u64,
    /// Sum of their create counts.
    pub creates: u64,
    /// Pages read by walks of extents without a stamped count.
    pub walked_pages: u64,
    /// Main-shard head words read again: once per read that differed from
    /// the one before it, or that read the same and did not decode or list.
    pub reread: u64,
    /// Keys above `min_creates` in the overflow layers, by create count.
    /// Those of the main shards go to [`ShCensusCheckpoints::at`].
    pub large_keys: Vec<LargeKey>,
}

/// One `pread`, the count it read.
fn pread_some(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    read_len(IoHandle::from_file(file).pread(off, buf))
}

/// Positional read of the whole buffer. `Ok(false)` when the file ends
/// first.
fn pread_ro(file: &File, off: u64, buf: &mut [u8]) -> std::io::Result<bool> {
    Ok(read_len(IoHandle::from_file(file).pread_full(off, buf))? == buf.len())
}

/// The bytes an [`IoHandle`] read returned, or its negated errno as an error.
fn read_len(rc: i32) -> std::io::Result<usize> {
    usize::try_from(rc).map_err(|_| std::io::Error::from_raw_os_error(-rc))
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

/// Sorted directory entries, or none when the directory is missing.
fn list_dir(dir: &Path) -> Result<Vec<PathBuf>, StoreError> {
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(StoreError::io(dir, e)),
    };
    sorted_entries(dir, rd.map(|e| e.map(|e| e.path())))
}

/// The entries of `dir`, sorted. One that cannot be read is an error: a
/// census without it would miss a shard or an overflow file.
#[doc(hidden)]
pub fn sorted_entries(
    dir: &Path,
    entries: impl Iterator<Item = std::io::Result<PathBuf>>,
) -> Result<Vec<PathBuf>, StoreError> {
    let mut out = entries
        .collect::<std::io::Result<Vec<_>>>()
        .map_err(|e| StoreError::io(dir, e))?;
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
    /// The caller ended the census during the walk of a page chain.
    Cancelled,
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

/// A broken overflow word the census watches from pass to pass.
struct BrokenWord {
    path: PathBuf,
    off: u64,
    record: Vec<u8>,
    what: &'static str,
    /// Passes after each other that read it so, the current one included
    /// once it has.
    passes: u32,
    in_this_pass: bool,
}

struct Census<'a> {
    out: ShCensus,
    min_creates: u32,
    /// In the main shards a record is read again until it settles. In the
    /// overflow layers `unstable` is set instead and the layers are read
    /// again.
    retry_records: bool,
    /// An overflow pass met a word that did not read the same twice,
    /// a file gone or short, or a list that did not read.
    unstable: bool,
    /// The first broken word an overflow pass met: one, so the memory stays
    /// fixed. When it reads again the next one is watched.
    broken: Option<BrokenWord>,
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
        min_creates: u32,
        progress: &'a mut dyn FnMut(&str),
        pace: &'a mut dyn FnMut(ShCensusRead) -> bool,
    ) -> Self {
        Census {
            out: ShCensus::default(),
            min_creates,
            retry_records: false,
            unstable: false,
            broken: None,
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
            "sh-census: {what} keys={} creates={} elapsed={:.0?}",
            self.out.keys,
            self.out.creates,
            self.started.elapsed(),
        );
        (self.progress)(&line);
    }

    fn note_large(&mut self, creates: u32, at: &WordAt<'_>, list: impl FnOnce(PathBuf) -> ListAt) {
        if creates > self.min_creates {
            self.out.large_keys.push(LargeKey {
                creates,
                list: list(self.cur_body.clone()),
                word: (at.path.to_path_buf(), at.off),
                word_key: at.key.to_vec(),
            });
        }
    }

    fn count_key(&mut self, creates: u32) {
        self.out.keys += 1;
        self.out.creates += u64::from(creates);
    }

    /// One head word, read the same twice. `body` holds its slab or extent.
    fn value(&mut self, word: u64, at: WordAt<'_>, body: Option<&File>) -> WordRead {
        let Ok(val) = unpack8(word) else {
            return WordRead::Broken("sh-census: head word does not decode");
        };
        match val {
            ShHeadValue::Empty => {}
            ShHeadValue::Inline { used, .. } => {
                self.count_key(u32::from(used));
            }
            ShHeadValue::Slab { used, class, off } => {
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
                let mut creates = sh_page_extent_creates(&page);
                if creates == 0 {
                    let mut stopped = false;
                    let walked = body.and_then(|f| {
                        walk_extent(f, last_page, &page, &mut |n| {
                            self.read_bytes += n;
                            stopped = !self.pace_now();
                            !stopped
                        })
                    });
                    if stopped {
                        return WordRead::Cancelled;
                    }
                    self.read_bytes += 8;
                    let still = pread_ro(at.file, at.off, &mut again).unwrap_or(false)
                        && u64::from_le_bytes(again) == word;
                    if !still {
                        return WordRead::Unstable;
                    }
                    let Some((n, pages)) = walked else {
                        return WordRead::Broken("sh-census: extent's page chain does not read");
                    };
                    self.out.walked_pages += pages;
                    creates = u32::try_from(n).unwrap_or(u32::MAX);
                }
                self.count_key(creates);
                self.note_large(creates, &at, |body| ListAt::Extent { body, last_page });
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

    /// A read of the census that did not count a word: the error a main
    /// shard ends with, or an overflow pass marked unstable.
    fn missed(&mut self, what: &'static str) -> Result<(), StoreError> {
        if self.retry_records {
            return Err(StoreError::Corrupt(what));
        }
        self.unstable = true;
        Ok(())
    }

    /// An overflow pass read `record` at `r` the same twice and it is
    /// broken.
    fn watch_broken(&mut self, r: Rec<'_>, record: &[u8], what: &'static str) {
        match &mut self.broken {
            Some(w) if w.path == r.path && w.off == r.off && w.record == record => {
                w.passes += 1;
                w.in_this_pass = true;
            }
            Some(_) => {}
            None => {
                self.broken = Some(BrokenWord {
                    path: r.path.to_path_buf(),
                    off: r.off,
                    record: record.to_vec(),
                    what,
                    passes: 1,
                    in_this_pass: true,
                });
            }
        }
    }

    /// A head file that is not whole, as `seen` of it shows: a broken word at
    /// its start.
    fn damaged(
        &mut self,
        path: &Path,
        file: &File,
        seen: &[u8],
        what: &'static str,
    ) -> Result<(), StoreError> {
        let at = Rec {
            path,
            file,
            off: 0,
            stride: seen.len(),
            word_off: 0,
        };
        self.watch_broken(at, seen, what);
        self.missed(what)
    }

    /// The end of an overflow pass: an error when the watched word was
    /// broken in [`BROKEN_TRIES`] passes after each other, and none is
    /// watched when this pass did not meet it.
    fn end_overflow_pass(&mut self) -> Result<(), StoreError> {
        self.broken = self.broken.take().filter(|w| w.in_this_pass);
        match &mut self.broken {
            Some(w) if w.passes >= BROKEN_TRIES => Err(StoreError::Corrupt(w.what)),
            Some(w) => {
                w.in_this_pass = false;
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn pace_now(&mut self) -> bool {
        let read = ShCensusRead {
            read_bytes: self.read_bytes,
            head_bytes: self.head_bytes,
        };
        (self.pace)(read)
    }

    /// One record of a chunk, first read as `a` and `b`. In the overflow
    /// layers a read that does not count its word marks the pass unstable,
    /// and a broken word is watched ([`Self::end_overflow_pass`]). In a main
    /// shard the record is read again: until it reads the same twice, and at
    /// most [`BROKEN_TRIES`] times while it reads the same but is broken,
    /// which is then an error.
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
        // Empty until a read is repeated: most records read once.
        let (mut a2, mut b2) = (Vec::new(), Vec::new());
        loop {
            let what = match outcome {
                WordRead::Counted => return Ok(()),
                WordRead::Cancelled => return Err(StoreError::Cancelled("sh-census")),
                WordRead::Unstable => "sh-census: head word does not read the same twice",
                WordRead::Broken(what) => {
                    broken += 1;
                    what
                }
            };
            if !self.retry_records {
                if broken > 0 {
                    self.watch_broken(r, a, what);
                }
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
            a2.resize(len, 0u8);
            b2.resize(len, 0u8);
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
    /// does not read goes through [`Self::record`]. An all-zero record is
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
            if !self.pace_now() {
                return Err(StoreError::Cancelled("sh-census"));
            }
        }
        Ok(())
    }

    /// An MPHF `.val`: one pack8 word per slot from offset 0.
    fn val_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            return self.missed("sh-census: head file is gone");
        };
        let Some(n) = self.val_slots(path, &f)? else {
            return Ok(());
        };
        self.records(path, &f, (0, n), (8, 0), body)
    }

    /// An overflow `.mphf` without its `.val` is a promotion between its two
    /// renames, or an L1 that lost its words: a pass that meets it is read
    /// again, and it is an error when it stays ([`Self::damaged`]).
    fn val_present(&mut self, mphf: &Path) -> Result<(), StoreError> {
        if mphf.with_extension("val").is_file() {
            return Ok(());
        }
        match open_ro(mphf)? {
            Some(f) => self.damaged(mphf, &f, &[], "sh-census: head file is gone"),
            None => self.missed("sh-census: head file is gone"),
        }
    }

    /// The slots of the `.val` at `path`, from the header of its `.mphf`.
    /// `None` when that is gone or the `.val` has another length
    /// ([`Self::damaged`]). The writer (`MphfHead::write_pack8`) names the
    /// `.mphf` before the `.val`, so a `.val` without one is not a head
    /// still being written.
    fn val_slots(&mut self, path: &Path, val: &File) -> Result<Option<u64>, StoreError> {
        let mphf = path.with_extension("mphf");
        let Some(f) = open_ro(&mphf)? else {
            self.damaged(path, val, &[], "sh-census: head file is gone")?;
            return Ok(None);
        };
        let mut head = [0u8; HEADER_LEN3 as usize];
        let whole = pread_ro(&f, 0, &mut head).map_err(|e| StoreError::io(&mphf, e))?;
        let slots = u64::from(u32::from_le_bytes([head[8], head[9], head[10], head[11]]));
        let len = file_len(val, path)?;
        if !whole || &head[..4] != MAGIC3 || len != slots * 8 {
            self.damaged(
                path,
                val,
                &len.to_le_bytes(),
                "sh-census: head file is not the length of its slots",
            )?;
            return Ok(None);
        }
        Ok(Some(slots))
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
            return self.missed("sh-census: head file is gone");
        };
        let Some(n) = self.val_slots(path, &f)? else {
            return Ok(());
        };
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

    /// The ingest OA: `(key16 ‖ pack8)` slots after the file header, a power
    /// of two of them. A keyed file ends in a `SHMX` footer as long as one
    /// slot, which is no slot. The file is written at its full length, with no
    /// room reserved behind it, so any other length is a damaged file. The
    /// footer is read: a file cut one slot past half its table has that length
    /// too, with a slot where the footer belongs.
    fn ingest_file(&mut self, path: &Path, body: Option<&File>) -> Result<(), StoreError> {
        let Some(f) = open_ro(path)? else {
            return Ok(());
        };
        let slot = SH_HEAD_SLOT_SIZE as u64;
        let len = file_len(&f, path)?.saturating_sub(FILE_HEADER_LEN as u64);
        let table = |bytes: u64| {
            let n = bytes / slot;
            (bytes.is_multiple_of(slot) && n >= 2 && n.is_power_of_two()).then_some(n)
        };
        let keyed = len.saturating_sub(MIX_FOOTER_LEN as u64);
        let n = match (table(len), table(keyed)) {
            (None, Some(n)) => {
                let mut footer = [0u8; MIX_FOOTER_LEN];
                let whole = pread_ro(&f, FILE_HEADER_LEN as u64 + keyed, &mut footer)
                    .map_err(|e| StoreError::io(path, e))?;
                (whole && MixKey::from_footer(&footer).is_ok()).then_some(n)
            }
            (n, _) => n,
        };
        let Some(n) = n else {
            return self.damaged(
                path,
                &f,
                &len.to_le_bytes(),
                "sh-census: ingest is not a whole slot table",
            );
        };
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
            return self.missed("sh-census: head file is gone");
        };
        let mut head = [0u8; SHSR_HEADER_LEN as usize];
        if !pread_ro(&f, 0, &mut head).map_err(|e| StoreError::io(path, e))?
            || &head[..4] != SHSR_MAGIC
        {
            return self.damaged(path, &f, &head, "sh-census: segment has no header");
        }
        let slot = SH_HEAD_SLOT_SIZE as u64;
        let avail = file_len(&f, path)?.saturating_sub(SHSR_HEADER_LEN) / slot;
        let n = word_at(&head, 6);
        if n > avail {
            return self.damaged(
                path,
                &f,
                &avail.to_le_bytes(),
                "sh-census: segment shorter than its record count",
            );
        }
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

/// The main shards of the create index in reading order: the shard's base
/// path (`scripthash.head/NN`), its body file, and its name.
fn main_shard_paths(store: &Path) -> Result<Vec<(PathBuf, PathBuf, String)>, StoreError> {
    let head = ShFiles::CREATES.head(store);
    let body = ShFiles::CREATES.body_dir(store);
    let mut shards: Vec<(PathBuf, PathBuf, String)> = Vec::new();
    if head.is_dir() {
        for p in list_dir(&head)? {
            let name = file_name(&p);
            let nn = name.strip_suffix(".val").or(name.strip_suffix(".packed"));
            // Sorted, so the two files of a shard are neighbors.
            if let Some(nn) = nn.filter(|nn| shards.last().is_none_or(|s| s.2 != *nn)) {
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
    for (base, ..) in &shards {
        if sidecar(base, ".packed").is_file() && !sidecar(base, ".val").is_file() {
            return Err(StoreError::Corrupt("sh-census: head file is gone"));
        }
    }
    Ok(shards)
}

fn sidecar(base: &Path, s: &str) -> PathBuf {
    let mut o = base.as_os_str().to_os_string();
    o.push(s);
    PathBuf::from(o)
}

/// The main shards from `cp.from` on, handing the large keys to `cp.at`
/// after each `cp.every_slots` slots and at the end of each shard.
fn main_heads_from(
    c: &mut Census<'_>,
    store: &Path,
    cp: &mut ShCensusCheckpoints<'_>,
) -> Result<(), StoreError> {
    let from = cp.from.clone();
    c.retry_records = true;
    for (base, body_path, nn) in main_shard_paths(store)? {
        let val = sidecar(&base, ".val");
        if !val.is_file() {
            continue;
        }
        if !sidecar(&base, ".packed").is_file() {
            return Err(StoreError::Corrupt(
                "sh-census: main shard without a pack commit",
            ));
        }
        let start = match &from {
            Some(p) if nn < p.shard => continue,
            Some(p) if nn == p.shard => p.slot,
            _ => 0,
        };
        let f = open_ro(&body_path)?;
        c.cur_body = body_path.clone();
        c.val_file_checkpointed(&val, f.as_ref(), &nn, start, cp)?;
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
    let mut last: Option<OvfListing> = None;
    let mut unchanged = 0u32;
    loop {
        attempt += 1;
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
            } else if name.ends_with(".mphf") {
                c.val_present(&p)?;
                continue;
            } else {
                continue;
            }
            c.note(&format!("overflow {name} pass {attempt}"));
        }
        c.end_overflow_pass()?;
        unchanged = match &last {
            Some(last) if same_names(last, &before) => unchanged + 1,
            _ => 1,
        };
        let settled = ovf_settled(&before) || unchanged >= OVF_UNCHANGED_PASSES;
        if !c.unstable && settled && same_names(&ovf_listing(&dir)?, &before) {
            let mut lists = HashSet::new();
            c.out.large_keys.retain(|k| lists.insert(k.list.clone()));
            c.note("overflow");
            return Ok(());
        }
        c.out = saved;
        last = Some(before);
        c.note(&format!(
            "overflow changed during pass {attempt}, rescanning"
        ));
        std::thread::sleep(OVF_BACKOFF * attempt.min(5));
        if !c.pace_now() {
            return Err(StoreError::Cancelled("sh-census"));
        }
    }
}

/// Creates and pages of the list whose last page is `last`, at
/// `last_page`: the `n_fks` of every page from the list's first page along
/// the `next` links. Entries are strictly increasing across pages, so the
/// sum is the create count. `None` when a page does not read or decode, the
/// chain exceeds [`crate::scripthash::SH_PAGE_CHAIN_MAX`] pages, or it ends
/// anywhere but at `last_page`: a writer moved the list under the walk.
/// `read` gets the bytes of each window read, and ends the walk with `false`.
fn walk_extent(
    body: &File,
    last_page: u64,
    last: &[u8; SH_PAGE_SIZE],
    read: &mut dyn FnMut(u64) -> bool,
) -> Option<(u64, u64)> {
    walk_pages(body, last_page, last, None, read)
}

/// [`walk_extent`], also decoding every page's fks into `fks` when given.
fn walk_pages(
    body: &File,
    last_page: u64,
    last: &[u8; SH_PAGE_SIZE],
    mut fks: Option<&mut Vec<rbitcoin_primitives::Fk>>,
    read: &mut dyn FnMut(u64) -> bool,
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
            if !read(win_len as u64) || win_len < SH_PAGE_SIZE {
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
/// `cp.at` at each checkpoint. `pace` is called after each chunk of head
/// words with what the scan has read so far. It may sleep to hold a read
/// budget; returning `false` ends the census with `Cancelled`.
pub fn sh_census_main_resumable(
    store: &Path,
    min_creates: u32,
    cp: &mut ShCensusCheckpoints<'_>,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(ShCensusRead) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut c = Census::new(min_creates, progress, pace);
    main_heads_from(&mut c, store, cp)?;
    Ok(c.out)
}

/// The overflow layers only (ingest, L0 segments, L1), read until one pass
/// reads every word. `pace` as in [`sh_census_main_resumable`].
pub fn sh_census_overflow_paced(
    store: &Path,
    min_creates: u32,
    progress: &mut dyn FnMut(&str),
    pace: &mut dyn FnMut(ShCensusRead) -> bool,
) -> Result<ShCensus, StoreError> {
    let mut c = Census::new(min_creates, progress, pace);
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
            walk_pages(&f, *last_page, &last, Some(&mut out), &mut |_| true)?;
            Some(out)
        }
    }
}
