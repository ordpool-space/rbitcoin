//! Kept unspent outputs of scripts above `--max-sh-creates`
//! (`--sh-unspent`), so Esplora `/utxo` answers them at a cost bounded by
//! their unspent outputs and the blocks since, not by their history.
//!
//! Each tracked script has two files ([`ShUnspentSet`]), each with every
//! unspent output of the script as of one best-chain block, its anchor:
//! [`SH_UNSPENT_ANCHOR_DEPTH`] and [`SH_UNSPENT_DEEP_ANCHOR_DEPTH`] blocks
//! below the scripthash view ([`ShUnspentDepth`]). A read starts from the
//! shallow set and adds the blocks above it; a reorg that takes its block
//! out leaves the deep one to start from. One background thread seeds
//! every tracked script and moves the sets forward. The directory is
//! bounded by [`SH_UNSPENT_MAX_KEYS`] files and by
//! `--sh-unspent-max-bytes`; a new file evicts the least recently read
//! ones.

use super::*;
use crate::scripthash::ScriptHashUtxo;
use crate::scripthash::ShJoinNeed;
use crate::sh_spend_backfill::{ShSpendBackfillThrottle, ShSpendPacer, SH_SPEND_SLOTS_WAIT};
use crate::sh_spend_index::{sh_spend_history_key, sh_spend_live_key};
use crate::sh_totals::{pace_reads, FoldSide, SeedQueue};
use bitcoin::hashes::{sha256, Hash};
use rbitcoin_store::error::ShSpendRefusal;
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

/// Directory of the kept sets, next to the scripthash head. One file per
/// script, named by its scripthash in hex.
pub const SH_UNSPENT_DIR: &str = "scripthash.unspent";
const SH_UNSPENT_MAGIC: &[u8; 8] = b"SHUNSP01";
/// Header: magic, anchor height, anchor hash, too-many flag, coin count.
const SH_UNSPENT_HEAD_LEN: usize = 8 + 4 + 32 + 1 + 4;
/// Coin: create fk, vout, height, value, txid.
const SH_UNSPENT_RECORD_LEN: usize = 8 + 4 + 4 + 8 + 32;
/// Trailer: SHA-256 of everything before it.
const SH_UNSPENT_SUM_LEN: usize = 32;
/// Set files the node keeps: two per tracked script, a guard on the file
/// count while `--sh-unspent-max-bytes` binds.
pub const SH_UNSPENT_MAX_KEYS: usize = 65536;
/// Default `--sh-unspent-max-bytes`: the most the kept sets take on disk.
pub const DEFAULT_SH_UNSPENT_MAX_BYTES: u64 = 2 << 30;
/// Scripts waiting for the background seed, counting the one being
/// seeded: every tracked script fits.
pub const SH_UNSPENT_SEED_QUEUE: usize = 65536;
/// The shallow set is anchored this many blocks below the scripthash view,
/// so a reorg up to that depth leaves its block on the best chain.
pub const SH_UNSPENT_ANCHOR_DEPTH: u32 = 6;
/// The deep set is anchored this many blocks below the scripthash view,
/// for a reorg deeper than [`SH_UNSPENT_ANCHOR_DEPTH`].
pub const SH_UNSPENT_DEEP_ANCHOR_DEPTH: u32 = 144;
/// The background seed moves a set forward once its anchor is more than
/// this many blocks below its depth; a read adds the blocks in between.
pub const SH_UNSPENT_REFRESH_LAG: u32 = 144;

#[cfg(debug_assertions)]
thread_local! {
    static FOLD_MOST_COINS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The most coins a kept-set fold on this thread held at once since the
/// last call, which resets it.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_sh_unspent_fold_most_coins() -> usize {
    FOLD_MOST_COINS.with(|c| c.replace(0))
}

#[cfg(debug_assertions)]
thread_local! {
    static SET_DECODES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Kept-set files decoded whole on this thread since the last call, which
/// resets it.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_sh_unspent_set_decodes() -> u64 {
    SET_DECODES.with(|c| c.replace(0))
}

#[cfg(debug_assertions)]
thread_local! {
    static FOLDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Kept-set folds begun on this thread since the last call, which resets
/// it.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_sh_unspent_folds() -> u64 {
    FOLDS.with(|c| c.replace(0))
}

fn note_fold() {
    #[cfg(debug_assertions)]
    FOLDS.with(|c| c.set(c.get() + 1));
}

fn note_set_decode() {
    #[cfg(debug_assertions)]
    SET_DECODES.with(|c| c.set(c.get() + 1));
}

fn note_fold_coins(n: usize) {
    #[cfg(debug_assertions)]
    FOLD_MOST_COINS.with(|c| c.set(c.get().max(n)));
    #[cfg(not(debug_assertions))]
    let _ = n;
}
/// Fks per list read of a fold.
const SH_UNSPENT_WINDOW: usize = 4096;
/// A set over `--utxos-limit` at its anchor is seeded again once its
/// anchor is this many blocks behind its depth, as spends may have brought
/// it under.
pub const SH_UNSPENT_TOO_MANY_RECHECK: u32 = 144;

/// The unspent outputs of one script as of its anchor block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShUnspentSet {
    /// Height and hash of the block the set is as of.
    pub anchor: (u32, [u8; 32]),
    /// The script held more than `--utxos-limit` unspent outputs at the
    /// anchor. `coins` is then the limit and one of them, which a read
    /// checks against the blocks since: while more than the limit of them
    /// and the outputs paid since are unspent, so is the script's set.
    pub too_many: bool,
    /// In create fk, then vout order.
    pub coins: Vec<ScriptHashUtxo>,
}

impl ShUnspentSet {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(
            SH_UNSPENT_HEAD_LEN + self.coins.len() * SH_UNSPENT_RECORD_LEN + SH_UNSPENT_SUM_LEN,
        );
        buf.extend_from_slice(SH_UNSPENT_MAGIC);
        buf.extend_from_slice(&self.anchor.0.to_le_bytes());
        buf.extend_from_slice(&self.anchor.1);
        buf.push(u8::from(self.too_many));
        buf.extend_from_slice(&(self.coins.len() as u32).to_le_bytes());
        for c in &self.coins {
            buf.extend_from_slice(&c.create_tx_fk.0.to_le_bytes());
            buf.extend_from_slice(&c.tx_pos.to_le_bytes());
            buf.extend_from_slice(&(c.height as u32).to_le_bytes());
            buf.extend_from_slice(&c.value.to_le_bytes());
            buf.extend_from_slice(&c.tx_hash);
        }
        let sum = sha256::Hash::hash(&buf).to_byte_array();
        buf.extend_from_slice(&sum);
        buf
    }

    /// `None` for anything [`Self::encode`] did not write whole.
    pub fn decode(buf: &[u8]) -> Option<Self> {
        let (body, sum) = buf.split_at_checked(buf.len().checked_sub(SH_UNSPENT_SUM_LEN)?)?;
        if sha256::Hash::hash(body).to_byte_array() != sum {
            return None;
        }
        let head = body.get(..SH_UNSPENT_HEAD_LEN)?;
        if &head[..8] != SH_UNSPENT_MAGIC {
            return None;
        }
        let word = |b: &[u8], at: usize| -> Option<[u8; 8]> { b.get(at..at + 8)?.try_into().ok() };
        let half = |b: &[u8], at: usize| -> Option<[u8; 4]> { b.get(at..at + 4)?.try_into().ok() };
        let height = u32::from_le_bytes(half(head, 8)?);
        let hash: [u8; 32] = head.get(12..44)?.try_into().ok()?;
        let too_many = match head[44] {
            0 => false,
            1 => true,
            _ => return None,
        };
        let n = u32::from_le_bytes(half(head, 45)?) as usize;
        let records = &body[SH_UNSPENT_HEAD_LEN..];
        if records.len() != n.checked_mul(SH_UNSPENT_RECORD_LEN)? {
            return None;
        }
        let mut coins = Vec::with_capacity(n);
        for r in records.as_chunks::<SH_UNSPENT_RECORD_LEN>().0 {
            coins.push(ScriptHashUtxo {
                create_tx_fk: Fk(u64::from_le_bytes(word(r, 0)?)),
                tx_pos: u32::from_le_bytes(half(r, 8)?),
                height: i64::from(u32::from_le_bytes(half(r, 12)?)),
                value: i64::from_le_bytes(word(r, 16)?),
                tx_hash: r.get(24..56)?.try_into().ok()?,
            });
        }
        Some(Self {
            anchor: (height, hash),
            too_many,
            coins,
        })
    }
}

/// Which of a script's two kept sets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ShUnspentDepth {
    /// Anchored [`SH_UNSPENT_ANCHOR_DEPTH`] blocks below the view: where a
    /// read starts.
    Shallow,
    /// Anchored [`SH_UNSPENT_DEEP_ANCHOR_DEPTH`] blocks below the view:
    /// where a read starts when a reorg took out the shallow set's block.
    Deep,
}

impl ShUnspentDepth {
    /// Both, in the order a read tries them.
    pub const ALL: [Self; 2] = [Self::Shallow, Self::Deep];

    /// Blocks below the scripthash view the set is anchored at.
    pub fn blocks(self) -> u32 {
        match self {
            Self::Shallow => SH_UNSPENT_ANCHOR_DEPTH,
            Self::Deep => SH_UNSPENT_DEEP_ANCHOR_DEPTH,
        }
    }

    fn suffix(self) -> &'static str {
        match self {
            Self::Shallow => "",
            Self::Deep => ".deep",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Shallow => "shallow",
            Self::Deep => "deep",
        }
    }
}

/// How far the kept sets cover the tracked scripts: the readiness signal
/// of `--sh-unspent`. A read of a script without a set is refused as
/// seeding, so `seeded == tracked` is the point from which no read is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShUnspentProgress {
    /// Tracked scripts with both sets kept.
    pub seeded: u64,
    /// Scripts the spend index tracks.
    pub tracked: u64,
    /// Bytes the kept sets take on disk.
    pub bytes: u64,
}

/// A kept set: its script and depth.
type SetKey = ([u8; 32], ShUnspentDepth);

/// What the kept-set directory holds: each file's size, anchor and when it
/// was last read, and the scripts whose set alone is larger than the byte
/// cap.
#[derive(Default)]
struct ShUnspentKept {
    files: HashMap<SetKey, KeptFile>,
    bytes: u64,
    tick: u64,
    unkeepable: HashSet<[u8; 32]>,
    /// Scripts whose marker a read found unable to answer: their next seed
    /// folds a marker anchored below its target anew, however fresh.
    refold: HashSet<[u8; 32]>,
}

#[derive(Clone, Copy)]
struct KeptFile {
    bytes: u64,
    last_read: u64,
    anchor: u32,
    too_many: bool,
    coins: u64,
}

/// A kept set a read can start from without the script's whole history:
/// a marker holding the limit and one coin, or a set of at most the limit.
/// A marker of other coins (none, or kept under another limit) and a set
/// above the limit are folded anew by the seed.
fn kept_set_answers(too_many: bool, coins: u64, limit: u32) -> bool {
    if too_many {
        coins == u64::from(limit) + 1
    } else {
        coins <= u64::from(limit)
    }
}

/// The kept unspent sets (`--sh-unspent`) and the scripts queued for the
/// background seed.
pub struct ShUnspent {
    enabled: AtomicBool,
    max_bytes: AtomicU64,
    max_keys: AtomicUsize,
    kept: Mutex<ShUnspentKept>,
    pub(crate) seeds: SeedQueue<SH_UNSPENT_SEED_QUEUE>,
}

impl Default for ShUnspent {
    fn default() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            max_bytes: AtomicU64::new(DEFAULT_SH_UNSPENT_MAX_BYTES),
            max_keys: AtomicUsize::new(SH_UNSPENT_MAX_KEYS),
            kept: Mutex::default(),
            seeds: SeedQueue::default(),
        }
    }
}

impl ShUnspent {
    fn kept(&self) -> std::sync::MutexGuard<'_, ShUnspentKept> {
        self.kept.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The most set files kept: [`SH_UNSPENT_MAX_KEYS`].
    pub fn max_keys(&self) -> usize {
        self.max_keys.load(AtomicOrdering::SeqCst)
    }

    /// Lower the count cap, so a test reaches it with a few sets.
    #[doc(hidden)]
    pub fn set_max_keys(&self, n: usize) {
        self.max_keys.store(n, AtomicOrdering::SeqCst);
    }

    /// Queue `sh` for the background seed ([`SeedQueue::queue`]): `false`
    /// when the queue is full; a script already queued stays where it is.
    pub fn queue_seed(&self, sh: &[u8; 32]) -> bool {
        self.seeds.queue(sh)
    }

    /// Queue `sh` for the background seed ahead of every queued script
    /// ([`SeedQueue::queue_first`]), for a read that waits for it.
    pub fn queue_seed_first(&self, sh: &[u8; 32]) -> bool {
        self.seeds.queue_first(sh)
    }

    /// Scripts queued for the seed, counting the one being seeded.
    pub fn seeds_pending(&self) -> usize {
        self.seeds.pending()
    }

    /// Wait up to `timeout` for a queued script. `true` when one is
    /// queued.
    pub fn wait_for_seed(&self, timeout: std::time::Duration) -> bool {
        self.seeds.wait(timeout)
    }

    /// Set files kept, and the bytes they take.
    pub fn usage(&self) -> (usize, u64) {
        let k = self.kept();
        (k.files.len(), k.bytes)
    }

    /// The set of `sh` alone is larger than `--sh-unspent-max-bytes`.
    pub fn unkeepable(&self, sh: &[u8; 32]) -> bool {
        self.kept().unkeepable.contains(sh)
    }
}

fn sh_hex(sh: &[u8; 32]) -> String {
    rbitcoin_primitives::hex_encode(sh)
}

impl Query {
    /// Turn the kept sets on or off. On, the directory is listed: each
    /// file's header is read, its file counts against the caps in name
    /// order, and whatever is over them, or is not a set, is removed. A
    /// file's coins are read and checked only when a read needs them.
    pub fn set_sh_unspent(&self, on: bool, max_bytes: u64) {
        self.sh_unspent
            .max_bytes
            .store(max_bytes, AtomicOrdering::SeqCst);
        let was = self.sh_unspent.enabled.swap(on, AtomicOrdering::SeqCst);
        if on && !was {
            self.list_sh_unspent();
            self.list_sh_rows();
        }
    }

    /// Kept sets are served and seeded: `--sh-unspent` with the spend
    /// index, which the delta since an anchor reads.
    pub fn sh_unspent_enabled(&self) -> bool {
        self.sh_unspent.enabled.load(AtomicOrdering::SeqCst) && self.sh_spend_index_enabled()
    }

    fn sh_unspent_dir(&self) -> std::path::PathBuf {
        self.store.path().join(SH_UNSPENT_DIR)
    }

    fn sh_unspent_path(&self, sh: &[u8; 32], depth: ShUnspentDepth) -> std::path::PathBuf {
        self.sh_unspent_dir()
            .join(format!("{}{}", sh_hex(sh), depth.suffix()))
    }

    fn list_sh_unspent(&self) {
        let mut found: Vec<(SetKey, u64, ShUnspentHead)> = Vec::new();
        if let Ok(dir) = std::fs::read_dir(self.sh_unspent_dir()) {
            for entry in dir.flatten() {
                let name = entry.file_name();
                let key = name.to_str().and_then(|n| {
                    let (hex, depth) = match n.strip_suffix(ShUnspentDepth::Deep.suffix()) {
                        Some(hex) => (hex, ShUnspentDepth::Deep),
                        None => (n, ShUnspentDepth::Shallow),
                    };
                    rbitcoin_primitives::parse_hash32_hex(hex)
                        .ok()
                        .map(|sh| (sh, depth))
                });
                let len = entry.metadata().map(|m| m.len()).ok();
                let head = sh_unspent_read_head(&entry.path());
                match (key, len, head) {
                    (Some(key), Some(len), Some(head)) => found.push((key, len, head)),
                    _ => {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
        found.sort_unstable_by_key(|f| f.0);
        let mut k = self.sh_unspent.kept();
        *k = ShUnspentKept::default();
        let max = self.sh_unspent.max_bytes.load(AtomicOrdering::SeqCst);
        let max_keys = self.sh_unspent.max_keys();
        for ((sh, depth), len, head) in found {
            if k.files.len() >= max_keys || k.bytes.saturating_add(len) > max {
                let _ = std::fs::remove_file(self.sh_unspent_path(&sh, depth));
                continue;
            }
            k.tick += 1;
            let last_read = k.tick;
            k.files.insert(
                (sh, depth),
                KeptFile {
                    bytes: len,
                    last_read,
                    anchor: head.anchor.0,
                    too_many: head.too_many,
                    coins: head.coins,
                },
            );
            k.bytes += len;
        }
    }

    /// The kept set of `sh` at `depth`, marked as read. `None` without one;
    /// a file that does not decode is removed and is `None`.
    pub fn sh_unspent_load(
        &self,
        sh: &[u8; 32],
        depth: ShUnspentDepth,
    ) -> Result<Option<ShUnspentSet>, QueryError> {
        match self.sh_unspent_load_within(sh, depth, u64::MAX)? {
            None => Ok(None),
            Some(Ok(set)) => Ok(Some(set)),
            Some(Err(_)) => Err(StoreError::Corrupt(
                "invariant: SH unspent set above u64::MAX",
            )),
        }
    }

    /// [`Self::sh_unspent_load`], with a set of more than `max_coins` coins
    /// (and at most `--utxos-limit`, a marker's limit and one) not read:
    /// `Err` with its anchor and its count. A file of more coins than that
    /// loads as a marker without coins.
    fn sh_unspent_load_within(
        &self,
        sh: &[u8; 32],
        depth: ShUnspentDepth,
        max_coins: u64,
    ) -> Result<Option<ShUnspentLoad>, QueryError> {
        {
            let mut k = self.sh_unspent.kept();
            k.tick += 1;
            let tick = k.tick;
            match k.files.get_mut(&(*sh, depth)) {
                Some(f) => f.last_read = tick,
                None => return Ok(None),
            }
        }
        let path = self.sh_unspent_path(sh, depth);
        let mut file = match std::fs::File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.forget_sh_unspent(sh, depth);
                return Ok(None);
            }
            Err(e) => return Err(StoreError::io(&path, e)),
        };
        let len = file.metadata().map_err(|e| StoreError::io(&path, e))?.len();
        let mut buf = vec![0u8; SH_UNSPENT_HEAD_LEN];
        let head = match std::io::Read::read_exact(&mut file, &mut buf) {
            Ok(()) => ShUnspentHead::parse(&buf).filter(|h| h.file_len() == len),
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
            Err(e) => return Err(StoreError::io(&path, e)),
        };
        let limit = u64::from(self.utxos_limit());
        let set = match head {
            // Over the limit at its anchor, kept under a higher limit: a
            // marker without its coins, which are not read.
            Some(h) if h.coins > limit + u64::from(h.too_many) => {
                return Ok(Some(Ok(ShUnspentSet {
                    anchor: h.anchor,
                    too_many: true,
                    coins: Vec::new(),
                })));
            }
            Some(h) if h.coins > max_coins => {
                return Ok(Some(Err((h.anchor, h.coins))));
            }
            Some(_) => {
                std::io::Read::read_to_end(&mut file, &mut buf)
                    .map_err(|e| StoreError::io(&path, e))?;
                note_set_decode();
                ShUnspentSet::decode(&buf)
            }
            None => None,
        };
        match set {
            Some(set) => Ok(Some(Ok(set))),
            None => {
                rbitcoin_log::warn!("sh-unspent: {} does not decode, dropped", path.display());
                let _ = std::fs::remove_file(&path);
                self.forget_sh_unspent(sh, depth);
                Ok(None)
            }
        }
    }

    /// Remove both kept sets of `sh`.
    pub fn drop_sh_unspent(&self, sh: &[u8; 32]) {
        for depth in ShUnspentDepth::ALL {
            let _ = std::fs::remove_file(self.sh_unspent_path(sh, depth));
            self.forget_sh_unspent(sh, depth);
        }
    }

    fn forget_sh_unspent(&self, sh: &[u8; 32], depth: ShUnspentDepth) {
        let mut k = self.sh_unspent.kept();
        if let Some(f) = k.files.remove(&(*sh, depth)) {
            k.bytes -= f.bytes;
        }
    }

    /// Write `set` as the kept set of `sh` at `depth`, first removing the
    /// least recently read other sets until it fits both caps. A set
    /// larger than the byte cap alone is not kept: both sets of `sh` are
    /// removed and `sh` is noted as unkeepable.
    pub fn keep_sh_unspent(
        &self,
        sh: &[u8; 32],
        depth: ShUnspentDepth,
        set: &ShUnspentSet,
    ) -> Result<(), QueryError> {
        let bytes = set.encode();
        let len = bytes.len() as u64;
        let max = self.sh_unspent.max_bytes.load(AtomicOrdering::SeqCst);
        let max_keys = self.sh_unspent.max_keys();
        if len > max {
            self.drop_sh_unspent(sh);
            self.sh_unspent.kept().unkeepable.insert(*sh);
            rbitcoin_log::warn!(
                "sh-unspent: scripthash={} set of {} bytes is above --sh-unspent-max-bytes {}, not kept",
                sh_hex(sh),
                len,
                max
            );
            return Ok(());
        }
        let key = (*sh, depth);
        let evict = {
            let mut k = self.sh_unspent.kept();
            k.unkeepable.remove(sh);
            let mut bytes_after = k.bytes - k.files.get(&key).map_or(0, |f| f.bytes) + len;
            let mut count_after = k.files.len() + usize::from(!k.files.contains_key(&key));
            let mut others: Vec<(SetKey, KeptFile)> = k
                .files
                .iter()
                .filter(|(other, _)| **other != key)
                .map(|(other, f)| (*other, *f))
                .collect();
            others.sort_unstable_by_key(|(_, f)| f.last_read);
            let mut evict = Vec::new();
            for (other, f) in others {
                if bytes_after <= max && count_after <= max_keys {
                    break;
                }
                bytes_after -= f.bytes;
                count_after -= 1;
                evict.push(other);
            }
            evict
        };
        for (other, d) in &evict {
            let _ = std::fs::remove_file(self.sh_unspent_path(other, *d));
            self.forget_sh_unspent(other, *d);
        }
        let dir = self.sh_unspent_dir();
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        rbitcoin_store::file::write_synced_tmp_rename(&self.sh_unspent_path(sh, depth), &bytes)?;
        let mut k = self.sh_unspent.kept();
        k.tick += 1;
        let last_read = k.tick;
        if let Some(old) = k.files.insert(
            key,
            KeptFile {
                bytes: len,
                last_read,
                anchor: set.anchor.0,
                too_many: set.too_many,
                coins: set.coins.len() as u64,
            },
        ) {
            k.bytes -= old.bytes;
        }
        k.bytes += len;
        Ok(())
    }

    /// The readiness of the kept sets; `None` without `--sh-unspent`. A
    /// tracked script the seed found electrs does not index has no sets and
    /// counts as neither seeded nor tracked.
    pub fn sh_unspent_progress(&self) -> Option<ShUnspentProgress> {
        if !self.sh_unspent_enabled() {
            return None;
        }
        let keys = self.sh_spend.snapshot()?;
        let k = self.sh_unspent.kept();
        let tracked: Vec<&[u8; 32]> = keys
            .keys
            .keys()
            .filter(|sh| !self.sh_seed_skip_known(sh))
            .collect();
        let seeded = tracked
            .iter()
            .filter(|sh| {
                ShUnspentDepth::ALL
                    .iter()
                    .all(|d| k.files.contains_key(&(***sh, *d)))
            })
            .count() as u64;
        Some(ShUnspentProgress {
            seeded,
            tracked: tracked.len() as u64,
            bytes: k.bytes,
        })
    }

    /// Queue for the background seed every tracked script with a complete
    /// history that lacks a set, keeps a marker a read cannot start from
    /// (no coins, or other than `--utxos-limit` and one) or a set above
    /// the limit, or whose set's anchor fell more than
    /// [`SH_UNSPENT_REFRESH_LAG`] blocks behind its depth (a too-many
    /// marker: [`SH_UNSPENT_TOO_MANY_RECHECK`] blocks), in scripthash
    /// order; not a script the seed found electrs does not index. The
    /// number newly queued; the queue takes at
    /// most [`SH_UNSPENT_SEED_QUEUE`].
    pub fn sh_unspent_queue_stale(&self) -> usize {
        if !self.sh_unspent_enabled() {
            return 0;
        }
        let view = match self.pin_sh_chain_view() {
            Ok(Some(view)) => view,
            Ok(None) => return 0,
            Err(e) => {
                rbitcoin_log::warn!("sh-unspent: queue stale sets ({e})");
                return 0;
            }
        };
        let Some(keys) = self.sh_spend.snapshot() else {
            return 0;
        };
        let h = view.height.0;
        let limit = self.utxos_limit();
        let mut stale: Vec<[u8; 32]> = {
            let k = self.sh_unspent.kept();
            keys.keys
                .keys()
                .filter(|sh| {
                    keys.history_done.contains(*sh)
                        && !k.unkeepable.contains(*sh)
                        && !self.sh_seed_skip_known(sh)
                })
                .filter(|sh| {
                    ShUnspentDepth::ALL
                        .iter()
                        .any(|d| match k.files.get(&(**sh, *d)) {
                            None => true,
                            Some(f) if !kept_set_answers(f.too_many, f.coins, limit) => true,
                            Some(f) if f.too_many => {
                                h >= f
                                    .anchor
                                    .saturating_add(d.blocks())
                                    .saturating_add(SH_UNSPENT_TOO_MANY_RECHECK)
                            }
                            Some(f) => {
                                h > f
                                    .anchor
                                    .saturating_add(d.blocks())
                                    .saturating_add(SH_UNSPENT_REFRESH_LAG)
                            }
                        })
                })
                .copied()
                .collect()
        };
        stale.sort_unstable();
        let before = self.sh_unspent.seeds_pending();
        for sh in &stale {
            if !self.sh_unspent.queue_seed(sh) {
                break;
            }
        }
        self.sh_unspent.seeds_pending().saturating_sub(before)
    }
}

impl Query {
    /// The background seed's wait: with its queue empty, first queue the
    /// stale sets ([`Self::sh_unspent_queue_stale`]), so every tracked
    /// script is seeded without a read asking for it; then wait up to
    /// `timeout` for a queued script. `true` when one is queued.
    pub fn sh_unspent_wait(&self, timeout: std::time::Duration) -> bool {
        if self.sh_unspent.seeds_pending() == 0 {
            self.sh_unspent_queue_stale();
        }
        self.sh_unspent.wait_for_seed(timeout)
    }
}

/// A kept set, or the anchor and coin count of one not read
/// ([`Query::sh_unspent_load_within`]).
type ShUnspentLoad = Result<ShUnspentSet, ((u32, [u8; 32]), u64)>;

/// The header of a set file: what it says before its checksum is checked.
struct ShUnspentHead {
    anchor: (u32, [u8; 32]),
    too_many: bool,
    coins: u64,
}

impl ShUnspentHead {
    fn parse(head: &[u8]) -> Option<Self> {
        let head = head.get(..SH_UNSPENT_HEAD_LEN)?;
        if &head[..8] != SH_UNSPENT_MAGIC {
            return None;
        }
        let too_many = match head[44] {
            0 => false,
            1 => true,
            _ => return None,
        };
        Some(Self {
            anchor: (
                u32::from_le_bytes(head[8..12].try_into().ok()?),
                head[12..44].try_into().ok()?,
            ),
            too_many,
            coins: u64::from(u32::from_le_bytes(head[45..49].try_into().ok()?)),
        })
    }

    /// The length of the file [`ShUnspentSet::encode`] writes for it.
    fn file_len(&self) -> u64 {
        (SH_UNSPENT_HEAD_LEN + SH_UNSPENT_SUM_LEN) as u64
            + self.coins * SH_UNSPENT_RECORD_LEN as u64
    }
}

/// The header of the set file at `path`; `None` when it does not start
/// with one.
fn sh_unspent_read_head(path: &std::path::Path) -> Option<ShUnspentHead> {
    use std::io::Read;
    let mut head = [0u8; SH_UNSPENT_HEAD_LEN];
    std::fs::File::open(path).ok()?.read_exact(&mut head).ok()?;
    ShUnspentHead::parse(&head)
}

/// A script's creates and spending transactions, read in fk order, folded
/// into its unspent outputs.
pub struct ShUnspentFolded {
    /// In create fk, then vout order. With `too_many`, the coins it held
    /// when it stopped, every one unspent at its height.
    pub coins: Vec<ScriptHashUtxo>,
    /// Creates and spenders folded.
    pub entries: u64,
    /// More than `--utxos-limit` coins are unspent at the fold's height;
    /// the fold stopped there.
    pub too_many: bool,
    /// The set grew past the fold's ceiling, at most `--utxos-limit`; the
    /// fold stopped there. `coins` is empty then.
    pub over_ceiling: bool,
}

/// The coins of a fold, by create fk and vout.
#[doc(hidden)]
pub struct ShUnspentCoins(BTreeMap<(u64, u32), ScriptHashUtxo>);

impl ShUnspentCoins {
    /// Built by inserting one coin at a time, so beside `base` it holds
    /// only its tree ([`sh_unspent_coins_bytes_bound`]): `collect` into a
    /// `BTreeMap` first copies the coins into a list and sorts it.
    pub fn from_base(base: Vec<ScriptHashUtxo>) -> Self {
        let mut coins = Self(BTreeMap::new());
        for c in base {
            coins.insert(c);
        }
        coins
    }

    pub fn insert(&mut self, c: ScriptHashUtxo) {
        self.0.insert((c.create_tx_fk.0, c.tx_pos), c);
    }

    pub fn remove(&mut self, create_fk: u64, vout: u32) {
        self.0.remove(&(create_fk, vout));
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// In create fk, then vout order.
    pub fn into_list(self) -> Vec<ScriptHashUtxo> {
        self.0.into_values().collect()
    }
}

/// The most bytes [`ShUnspentCoins`] of at most `entries` coins holds.
/// std's `BTreeMap` (`library/alloc/src/collections/btree/node.rs`) has
/// `B = 6`: a node holds at most `2B - 1 = 11` entries, and every node
/// but the root at least `B - 1 = 5`, after every insert and every remove.
/// A leaf holds its parent pointer, its index in the parent and its length
/// (two `u16`) beside its keys and values; an internal node holds `2B`
/// child pointers beside a leaf. `entries` coins take at most
/// `entries / 5 + 1` nodes, each at most an internal node.
pub fn sh_unspent_coins_bytes_bound(entries: usize) -> usize {
    const CAPACITY: usize = 11;
    const MIN_LEN: usize = 5;
    use std::mem::{align_of, size_of};
    if entries == 0 {
        return 0;
    }
    type Key = (u64, u32);
    let align = align_of::<Key>()
        .max(align_of::<ScriptHashUtxo>())
        .max(align_of::<usize>());
    let leaf = (size_of::<usize>()
        + 2 * size_of::<u16>()
        + CAPACITY * (size_of::<Key>() + size_of::<ScriptHashUtxo>()))
    .next_multiple_of(align);
    let internal = leaf + (CAPACITY + 1) * size_of::<usize>();
    (entries / MIN_LEN + 1).saturating_mul(internal)
}

/// The most bytes a kept set of `rows` coins holds while it loads: its
/// file beside its decoded coins.
pub fn sh_unspent_load_bytes_bound(rows: usize) -> usize {
    (SH_UNSPENT_HEAD_LEN + SH_UNSPENT_SUM_LEN)
        .saturating_add(rows.saturating_mul(SH_UNSPENT_RECORD_LEN))
        .saturating_add(rows.saturating_mul(std::mem::size_of::<ScriptHashUtxo>()))
}

/// The most bytes a kept-set read of a script whose set, fold and answer
/// hold at most `rows` coins holds for them at once: the load
/// ([`sh_unspent_load_bytes_bound`]), or the fold's tree of `rows + 1`
/// coins (it stops one past its ceiling) beside the decoded set it is
/// built from or beside the answer taken from it, the answer the larger.
pub fn sh_unspent_read_bytes_bound(rows: usize) -> usize {
    let tree = sh_unspent_coins_bytes_bound(rows.saturating_add(1));
    let answer = rows
        .saturating_add(1)
        .saturating_mul(std::mem::size_of::<ScriptHashUtxo>());
    sh_unspent_load_bytes_bound(rows).max(tree.saturating_add(answer))
}

impl Query {
    /// The unspent outputs of `sh` as of height `at`: `base`, the set at the
    /// block below fk `lo`, with the transactions from `lo` (and below
    /// `hi`, when given) applied. Fks ascend with height on the best chain,
    /// so a create below `lo` that is unspent at `at` was unspent at that
    /// block and is in `base`. First the spending transactions take out
    /// the coins of `base` they spend; then each create adds only the
    /// outputs that are still unspent at `at`. So every coin the fold holds
    /// is in the answer, the set only grows while the creates are read, and
    /// it holds more than `--utxos-limit` coins only when the script has
    /// more unspent outputs at `at`: the fold then stops with `too_many`
    /// and those coins, at most the limit and one beyond `base`. How many
    /// the script held at any earlier point does not count. Each list read
    /// is a window of [`SH_UNSPENT_WINDOW`]; after it `step` runs, and a
    /// `false` from it ends the fold with `None`.
    ///
    /// Needs a complete spend history and a view near the spend index
    /// ([`Self::sh_spend_fold_gap`]). A view a disconnect took out
    /// meanwhile is [`StoreError::Stale`], as is `at` at or above a block
    /// whose spend slots are not written yet.
    #[allow(clippy::too_many_arguments)]
    fn sh_unspent_fold(
        &self,
        sh: &[u8; 32],
        base: Vec<ScriptHashUtxo>,
        lo: u64,
        hi: Option<u64>,
        at: u32,
        view: &ChainView,
        ceiling: usize,
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<Option<ShUnspentFolded>, QueryError> {
        self.spend_slots_written(at)?;
        note_fold();
        let gap = self.sh_spend_fold_gap(sh, view)?;
        let genesis = self.genesis_coinbase_fk()?;
        let limit = self.utxos_limit() as usize;
        let stop = limit.min(ceiling);
        let mut coins = ShUnspentCoins::from_base(base);
        let mut entries = 0u64;
        if !coins.is_empty() {
            let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
            let mut spends = FoldSide::from(lo);
            while !spends.done {
                let fks = self.sh_spend_window(sh, &keys, &gap, spends.lo, SH_UNSPENT_WINDOW)?;
                spends.take_below(fks, SH_UNSPENT_WINDOW, hi);
                if !step()? {
                    return Ok(None);
                }
                while let Some(s) = spends.pending.pop_front() {
                    entries += 1;
                    if self.confirmed_strong_in(Fk(s), view)? {
                        for (parent, vout) in self.tx_prevouts_for_fk(Fk(s))? {
                            coins.remove(parent.0, vout);
                        }
                    }
                }
            }
        }
        let mut creates = FoldSide::from(lo);
        loop {
            note_fold_coins(coins.len());
            if coins.len() > limit {
                return Ok(Some(ShUnspentFolded {
                    coins: coins.into_list(),
                    entries,
                    too_many: true,
                    over_ceiling: false,
                }));
            }
            if coins.len() > ceiling {
                return Ok(Some(ShUnspentFolded {
                    coins: Vec::new(),
                    entries,
                    too_many: false,
                    over_ceiling: true,
                }));
            }
            if creates.pending.is_empty() {
                if creates.done {
                    break;
                }
                let fks = self.stable_sh_create_fks_from(sh, creates.lo, SH_UNSPENT_WINDOW)?;
                creates.take_below(fks, SH_UNSPENT_WINDOW, hi);
                if !step()? {
                    return Ok(None);
                }
                continue;
            }
            let run: Vec<Fk> = creates.pending.drain(..).map(Fk).collect();
            entries += run.len() as u64;
            self.fold_unspent_creates(sh, &run, genesis, at, view, stop, &mut coins)?;
        }
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        Ok(Some(ShUnspentFolded {
            coins: coins.into_list(),
            entries,
            too_many: false,
            over_ceiling: false,
        }))
    }

    /// Add the coins of `sh` that the creates in `run` confirmed-strong at
    /// `view` pay and that no transaction confirmed at or below `at` spends
    /// (the genesis coinbase's never: it is unspendable). Each decode
    /// wave's outputs are looked up in the spent slots of their creates.
    /// Stops adding once `coins` holds more than `stop`: the fold then ends
    /// with `too_many` or `over_ceiling`, so it never holds more than
    /// `stop` + 1 coins.
    #[allow(clippy::too_many_arguments)]
    fn fold_unspent_creates(
        &self,
        sh: &[u8; 32],
        run: &[Fk],
        genesis: Option<Fk>,
        at: u32,
        view: &ChainView,
        stop: usize,
        coins: &mut ShUnspentCoins,
    ) -> Result<(), QueryError> {
        let mut wave = Vec::with_capacity(run.len());
        for &fk in run {
            if Some(fk) != genesis && self.confirmed_strong_in(fk, view)? {
                wave.push(fk);
            }
        }
        if wave.is_empty() {
            return Ok(());
        }
        let txids = self.store.txids_get_many(&wave)?;
        if txids.len() != wave.len() {
            return Err(StoreError::Corrupt(
                "invariant: SH unspent identity batch length",
            ));
        }
        let mut by_fk = HashMap::with_capacity(wave.len());
        for (fk, txid) in wave.iter().zip(txids) {
            let Some(txid) = txid else {
                return Err(StoreError::Corrupt(
                    "invariant: SH create missing txid.body",
                ));
            };
            by_fk.insert(fk.0, txid);
        }
        // Each decode wave's outputs are added before the next is decoded,
        // so the fold holds one wave of outputs beside its coins, not every
        // output of the run.
        self.for_each_expanded_wave(
            sh,
            &wave,
            ShJoinNeed::BALANCE,
            |_| Ok(()),
            |outs| {
                let mut items: Vec<(Fk, Vec<u32>)> = Vec::new();
                for out in outs.iter().filter(|o| !o.unspendable) {
                    match items.last_mut() {
                        Some((fk, vouts)) if *fk == out.create_tx_fk => vouts.push(out.vout),
                        _ => items.push((out.create_tx_fk, vec![out.vout])),
                    }
                }
                let unspent = self.unspent_create_vouts_batch_at(&items, Some(at))?;
                let unspent: std::collections::HashSet<(u64, u32)> = items
                    .iter()
                    .zip(unspent)
                    .flat_map(|((fk, _), vouts)| vouts.into_iter().map(move |v| (fk.0, v)))
                    .collect();
                for out in outs {
                    if coins.len() > stop {
                        break;
                    }
                    if !unspent.contains(&(out.create_tx_fk.0, out.vout)) {
                        continue;
                    }
                    let Some(&tx_hash) = by_fk.get(&out.create_tx_fk.0) else {
                        return Err(StoreError::Corrupt("invariant: SH create identity miss"));
                    };
                    coins.insert(ScriptHashUtxo {
                        tx_hash,
                        tx_pos: out.vout,
                        height: i64::from(out.create_height),
                        value: out.value,
                        create_tx_fk: out.create_tx_fk,
                    });
                }
                Ok(())
            },
        )
    }

    /// Seed or move forward the kept sets of the oldest queued script
    /// ([`ShUnspent::queue_seed`]). `None` with an empty queue. The script
    /// leaves the queue whatever the outcome, but the queue waits, with a
    /// sleep of `SH_SPEND_SLOTS_WAIT`, while spend slots at or below the
    /// shallow anchor are unwritten.
    pub fn sh_unspent_seed_next(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<[u8; 32]>, QueryError> {
        let anchor = self
            .sh_visible_through_height()
            .map(|h| h.saturating_sub(ShUnspentDepth::Shallow.blocks()));
        if anchor.is_some_and(|h| self.spend_slots_written(h).is_err()) {
            pacer.sleep(SH_SPEND_SLOTS_WAIT);
            return Ok(None);
        }
        let Some(sh) = self.sh_unspent.seeds.take() else {
            return Ok(None);
        };
        let res = self.sh_unspent_seed(&sh, throttle, pacer);
        self.sh_unspent.seeds.done(&sh);
        res.map(|()| Some(sh))
    }

    /// Keep the row checkpoints of `sh` ([`Self::sh_rows_advance`]), then
    /// both its sets: the deep one first, then the shallow one, which
    /// starts from the deep one when its own set cannot be moved forward.
    /// Paced to the read budget after every list read; a cancelled seed
    /// keeps nothing more. A script electrs does not index
    /// ([`Self::sh_seed_skips`]) is not folded, and whatever is kept for it
    /// is removed.
    fn sh_unspent_seed(
        &self,
        sh: &[u8; 32],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<(), QueryError> {
        if !self.sh_unspent_enabled() || self.sh_spend.history_complete(sh) != Some(true) {
            return Ok(());
        }
        if self.sh_seed_skips(sh)? {
            self.drop_sh_unspent(sh);
            self.drop_sh_rows(sh);
            return Ok(());
        }
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(());
        };
        let start = pacer.io();
        let mut step = || {
            pace_reads(start, throttle, pacer);
            Ok(!pacer.cancelled())
        };
        if !self.sh_rows_advance(sh, &view, &mut step)? {
            return Ok(());
        }
        let Some(deep) =
            self.sh_unspent_advance(sh, ShUnspentDepth::Deep, &view, None, &mut step)?
        else {
            return Ok(());
        };
        if self
            .sh_unspent_advance(sh, ShUnspentDepth::Shallow, &view, Some(deep), &mut step)?
            .is_some()
        {
            self.sh_unspent.kept().refold.remove(sh);
        }
        Ok(())
    }

    /// Keep the set of `sh` at `depth` as of that many blocks below `view`
    /// and return it; `None` when `step` stopped the fold. A too-many
    /// marker less than [`SH_UNSPENT_TOO_MANY_RECHECK`] blocks behind its
    /// depth, with more coins than `--utxos-limit`, is kept as it is,
    /// unless a read asked for the script anew and the target is above it.
    /// Otherwise the fold
    /// starts from the first of the set at `depth` and `fallback` whose
    /// block is on the best chain at or below the target, and from the
    /// whole history without one.
    fn sh_unspent_advance(
        &self,
        sh: &[u8; 32],
        depth: ShUnspentDepth,
        view: &ChainView,
        fallback: Option<ShUnspentSet>,
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<Option<ShUnspentSet>, QueryError> {
        let target = view.height.0.saturating_sub(depth.blocks());
        let Some((_, rec)) = self.header_at_height(Height(target))? else {
            return Err(StoreError::Stale("chain view moved"));
        };
        let own = self.sh_unspent_load(sh, depth)?;
        if let Some(set) = &own {
            let asked = set.anchor.0 < target && self.sh_unspent.kept().refold.contains(sh);
            let fresh_marker = set.too_many
                && set.coins.len() > self.utxos_limit() as usize
                && view.height.0
                    < set
                        .anchor
                        .0
                        .saturating_add(depth.blocks())
                        .saturating_add(SH_UNSPENT_TOO_MANY_RECHECK)
                && !asked;
            if fresh_marker && self.sh_unspent_anchor_live(set.anchor)? {
                return Ok(own);
            }
        }
        let mut base = None;
        for set in [own, fallback].into_iter().flatten() {
            if !set.too_many && set.anchor.0 <= target && self.sh_unspent_anchor_live(set.anchor)? {
                base = Some(set);
                break;
            }
        }
        let (coins, lo) = match base {
            Some(set) if set.anchor.0 == target => (set.coins, None),
            Some(set) => (set.coins, Some(self.first_fk_above(set.anchor.0)?)),
            None => (Vec::new(), Some(0)),
        };
        let folded = match lo {
            None => ShUnspentFolded {
                coins,
                entries: 0,
                too_many: false,
                over_ceiling: false,
            },
            Some(lo) => {
                let hi = if target < view.height.0 {
                    Some(self.first_fk_above(target)?)
                } else {
                    None
                };
                let Some(folded) =
                    self.sh_unspent_fold(sh, coins, lo, hi, target, view, usize::MAX, step)?
                else {
                    return Ok(None);
                };
                rbitcoin_log::info!(
                    "sh-unspent: kept scripthash={} depth={} anchor={target} coins={} too_many={} from={lo} entries={}",
                    sh_hex(sh),
                    depth.name(),
                    folded.coins.len(),
                    folded.too_many,
                    folded.entries
                );
                folded
            }
        };
        let set = ShUnspentSet {
            anchor: (target, rec.hash),
            too_many: folded.too_many,
            coins: folded.coins,
        };
        self.keep_sh_unspent(sh, depth, &set)?;
        Ok(Some(set))
    }

    /// The first fk of the block above `height` on the best chain.
    fn first_fk_above(&self, height: u32) -> Result<u64, QueryError> {
        self.height_first_fk(height.saturating_add(1))?
            .ok_or(StoreError::Stale("chain view moved"))
    }

    /// `anchor`'s block is at its height on the best chain.
    fn sh_unspent_anchor_live(&self, (height, hash): (u32, [u8; 32])) -> Result<bool, QueryError> {
        Ok(matches!(self.header_at_height(Height(height))?, Some((_, rec)) if rec.hash == hash))
    }
}

impl Query {
    /// Confirmed unspent outputs of `sh` at `view` from its kept sets, for
    /// a script above `--max-sh-creates` on a thread that holds
    /// [`crate::sh_spend_reader::ShSpendReaderAllowed`]. In listunspent
    /// order.
    ///
    /// The read starts from the shallow set, or from the deep one when a
    /// reorg took the shallow set's block out of the best chain or `view`
    /// is below it, and folds in the creates and spending transactions
    /// above that set's block. A too-many marker starts the read from its
    /// coins: while more than `--utxos-limit` of them and of the outputs
    /// paid since are unspent at `view`, the read is too many. A read that
    /// would need the whole history (neither set's block on the best chain
    /// at or below `view`, a marker without its coins, or one whose coins
    /// no longer prove the script over the limit) never folds it where the
    /// seed keeps a set for `view` (`view` at or above the deep set's
    /// target): the script is queued first, its markers are folded anew,
    /// and the read is seeding. Below that it folds the whole history. A
    /// fold that reads more than a
    /// reader page's budget (which queues the script too), the whole
    /// history, and a set larger than `--heavy-sh-creates` outputs hold
    /// the heavy turn (a read without it is refused, marked so that its
    /// [`crate::scripthash::heavy_turn_job`] runs again holding it, the
    /// answer's JSON included).
    ///
    /// `None` leaves the read to the join: `--sh-unspent` off, a thread
    /// without the reader, or a script at or below the cap. Refusals: a
    /// spend history that is not complete is
    /// [`ShSpendRefusal::Building`]; a script without either set, or one
    /// whose read would need its whole history where the seed keeps a set
    /// for `view`, which is queued first, is
    /// [`StoreError::ShTotalsSeeding`]; a set larger than
    /// the byte cap is [`ShSpendRefusal::PageBudget`]; more than
    /// `--utxos-limit` outputs unspent at `view` is
    /// [`StoreError::TooManyUtxos`], however many the script held before.
    pub fn sh_unspent_listunspent(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError> {
        match self.sh_unspent_listunspent_within(sh, view, usize::MAX)? {
            None => Ok(None),
            Some(Ok(list)) => Ok(Some(list)),
            Some(Err(_)) => Err(StoreError::Corrupt(
                "invariant: SH unspent read past usize::MAX",
            )),
        }
    }

    /// [`Self::sh_unspent_listunspent`] holding at most `ceiling` coins
    /// (beside the one past it that stops the fold), within
    /// [`sh_unspent_read_bytes_bound`] of `ceiling`. A read that would hold
    /// more is `Err` with the rows a read needs room for: the set's count
    /// when it is the answer, else `--utxos-limit`, as the fold may hold
    /// any count up to it before the answer.
    pub fn sh_unspent_listunspent_within(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
        ceiling: usize,
    ) -> Result<Option<Result<Vec<ScriptHashUtxo>, usize>>, QueryError> {
        if !self.sh_unspent_enabled() || !crate::sh_spend_reader::sh_spend_reader_allowed() {
            return Ok(None);
        }
        if !self.sh_creates_over_cap(self.scripthash_create_count(sh)?) {
            return Ok(None);
        }
        if self.sh_spend.history_complete(sh) != Some(true) {
            return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::Building));
        }
        if self.sh_unspent.unkeepable(sh) {
            return Err(StoreError::ShSpendUnavailable(ShSpendRefusal::PageBudget));
        }
        let limit = self.utxos_limit();
        let base = match self.sh_unspent_base_within(sh, view, ceiling, limit)? {
            Ok(base) => base,
            Err(need) => return Ok(Some(Err(need))),
        };
        let (coins, lo, marker) = self.sh_unspent_read_start(sh, base, view, limit)?;
        if coins.len() > self.heavy_sh_creates() as usize {
            self.require_heavy_turn()?;
        }
        let mut coins = match lo {
            None => {
                if !view.still_live(self)? {
                    return Err(StoreError::Stale("chain view moved"));
                }
                coins
            }
            Some(lo) => {
                match self.sh_unspent_read_fold(sh, coins, lo, marker, view, ceiling, limit)? {
                    Ok(coins) => coins,
                    Err(need) => return Ok(Some(Err(need))),
                }
            }
        };
        crate::scripthash::sort_listunspent(&mut coins);
        Ok(Some(Ok(coins)))
    }

    /// Where [`Self::sh_unspent_listunspent_within`] folds from `base`:
    /// its coins, the first fk above its block (`None` when its block is
    /// `view`), and whether it is a too-many marker. A marker at `view`
    /// with more than `limit` coins is too many. No set, or a marker
    /// without more than `limit` coins, is the whole history
    /// ([`Self::sh_unspent_whole_history`]).
    fn sh_unspent_read_start(
        &self,
        sh: &[u8; 32],
        base: Option<ShUnspentSet>,
        view: &ChainView,
        limit: u32,
    ) -> Result<(Vec<ScriptHashUtxo>, Option<u64>, bool), QueryError> {
        match base {
            Some(set) if set.too_many && set.coins.len() > limit as usize => {
                if set.anchor.0 == view.height.0 {
                    return Err(sh_unspent_too_many(limit));
                }
                let lo = self.first_fk_above(set.anchor.0)?;
                Ok((set.coins, Some(lo), true))
            }
            Some(set) if !set.too_many && set.anchor.0 == view.height.0 => {
                Ok((set.coins, None, false))
            }
            Some(set) if !set.too_many => {
                let lo = self.first_fk_above(set.anchor.0)?;
                Ok((set.coins, Some(lo), false))
            }
            _ => {
                self.sh_unspent_whole_history(sh, view)?;
                Ok((Vec::new(), Some(0), false))
            }
        }
    }

    /// A read of `sh` at `view` that only the whole history answers. Where
    /// the seed keeps a set the read can start from (`view` at or above
    /// the deep set's target), the script is queued ahead of the others,
    /// its markers are folded anew however fresh, and the read is
    /// [`StoreError::ShTotalsSeeding`] without folding anything. Below that
    /// (an `asof` older than both sets) the script is queued and the read
    /// needs the heavy turn, under which it folds the whole history.
    fn sh_unspent_whole_history(&self, sh: &[u8; 32], view: &ChainView) -> Result<(), QueryError> {
        let seeded_for_view = self
            .sh_visible_through_height()
            .is_some_and(|h| view.height.0.saturating_add(SH_UNSPENT_DEEP_ANCHOR_DEPTH) >= h);
        if seeded_for_view {
            self.sh_unspent.kept().refold.insert(*sh);
            self.sh_unspent.queue_seed_first(sh);
            return Err(StoreError::ShTotalsSeeding);
        }
        self.sh_unspent.queue_seed(sh);
        self.require_heavy_turn()
    }

    /// [`Self::sh_unspent_fold_within`] from `coins` at fk `lo`. From a
    /// marker (`marker`) whose coins no longer prove the script over the
    /// limit, which says nothing of the rest of its set, the whole history
    /// instead ([`Self::sh_unspent_whole_history`]).
    #[allow(clippy::too_many_arguments)]
    fn sh_unspent_read_fold(
        &self,
        sh: &[u8; 32],
        coins: Vec<ScriptHashUtxo>,
        lo: u64,
        marker: bool,
        view: &ChainView,
        ceiling: usize,
        limit: u32,
    ) -> Result<Result<Vec<ScriptHashUtxo>, usize>, QueryError> {
        let folded = self.sh_unspent_fold_within(sh, coins, lo, view, ceiling, limit)?;
        if !marker || folded.is_err() {
            return Ok(folded);
        }
        self.sh_unspent_whole_history(sh, view)?;
        self.sh_unspent_fold_within(sh, Vec::new(), 0, view, ceiling, limit)
    }

    /// The kept set [`Self::sh_unspent_listunspent_within`] starts from:
    /// the first of [`ShUnspentDepth::ALL`] whose block is on the best
    /// chain at or below `view`, or `None` when no kept set's block is.
    /// `Err` is the rows a read needs room for when that set is larger
    /// than `ceiling`: its count when it is the answer (its block is
    /// `view`), else the larger of its count (a marker holds `limit` and
    /// one) and `limit`. A script without either set is queued for
    /// the seed ahead of the others and refused with
    /// [`StoreError::ShTotalsSeeding`].
    fn sh_unspent_base_within(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
        ceiling: usize,
        limit: u32,
    ) -> Result<Result<Option<ShUnspentSet>, usize>, QueryError> {
        let mut kept = false;
        for depth in ShUnspentDepth::ALL {
            let Some(set) = self.sh_unspent_load_within(sh, depth, ceiling as u64)? else {
                continue;
            };
            kept = true;
            match set {
                Ok(set) => {
                    if set.anchor.0 <= view.height.0 && self.sh_unspent_anchor_live(set.anchor)? {
                        return Ok(Ok(Some(set)));
                    }
                }
                Err((anchor, coins)) => {
                    if anchor.0 <= view.height.0 && self.sh_unspent_anchor_live(anchor)? {
                        let coins = usize::try_from(coins).unwrap_or(usize::MAX);
                        let need = if anchor.0 == view.height.0 {
                            coins
                        } else {
                            coins.max(limit as usize)
                        };
                        return Ok(Err(need));
                    }
                }
            }
        }
        if !kept {
            self.sh_unspent.queue_seed_first(sh);
            return Err(StoreError::ShTotalsSeeding);
        }
        Ok(Ok(None))
    }

    /// `coins` with the creates and spending transactions of `sh` from fk
    /// `lo` up to `view` folded in, for
    /// [`Self::sh_unspent_listunspent_within`]. Without the heavy turn the
    /// fold reads at most a reader page's budget; past it the script is
    /// queued for the seed and the read needs the heavy turn. `Err` is
    /// `limit`, the rows a read needs room for when the fold holds more
    /// than `ceiling` coins.
    fn sh_unspent_fold_within(
        &self,
        sh: &[u8; 32],
        coins: Vec<ScriptHashUtxo>,
        lo: u64,
        view: &ChainView,
        ceiling: usize,
        limit: u32,
    ) -> Result<Result<Vec<ScriptHashUtxo>, usize>, QueryError> {
        let budget = crate::sh_spend_reader::ShSpendReadBudget {
            start: rbitcoin_store::read_count::now(),
            limit: if self.heavy_turn_held() {
                u64::MAX
            } else {
                crate::sh_spend_reader::sh_spend_reader_page_limit(self.max_sh_creates())
            },
        };
        let folded = match self.sh_unspent_fold(
            sh,
            coins,
            lo,
            None,
            view.height.0,
            view,
            ceiling,
            &mut || budget.check().map(|()| true),
        ) {
            Ok(Some(folded)) => folded,
            Ok(None) => {
                return Err(StoreError::Corrupt("invariant: SH unspent read stopped"));
            }
            Err(StoreError::ShSpendUnavailable(ShSpendRefusal::PageBudget)) => {
                self.sh_unspent.queue_seed(sh);
                self.require_heavy_turn()?;
                return Err(StoreError::Corrupt(
                    "invariant: SH unspent budget with the heavy turn held",
                ));
            }
            Err(e) => return Err(e),
        };
        if folded.too_many {
            return Err(sh_unspent_too_many(limit));
        }
        if folded.over_ceiling {
            return Ok(Err(limit as usize));
        }
        Ok(Ok(folded.coins))
    }
}

/// The refusal of a script with more than `limit` unspent outputs.
fn sh_unspent_too_many(limit: u32) -> StoreError {
    StoreError::TooManyUtxos {
        utxos: (limit as usize).saturating_add(1),
        limit,
    }
}
