//! Kept unspent outputs of scripts above `--max-sh-creates`
//! (`--sh-unspent`), so Esplora `/utxo` answers them at a cost bounded by
//! their unspent outputs and the blocks since, not by their history.
//!
//! One file per script ([`ShUnspentSet`]) holds every unspent output of
//! the script as of one best-chain block, its anchor, at most
//! `--utxos-limit` of them. The directory is bounded by
//! [`SH_UNSPENT_MAX_KEYS`] files and by `--sh-unspent-max-bytes`; a new
//! file evicts the least recently read ones. A file whose anchor left the
//! best chain, or whose checksum fails, is dropped and seeded again.

use super::*;
use crate::scripthash::ScriptHashUtxo;
use crate::scripthash::ShJoinNeed;
use crate::sh_spend_backfill::{ShSpendBackfillThrottle, ShSpendPacer};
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
/// Scripts the node keeps a set for.
pub const SH_UNSPENT_MAX_KEYS: usize = 4096;
/// Default `--sh-unspent-max-bytes`: the most the kept sets take on disk.
pub const DEFAULT_SH_UNSPENT_MAX_BYTES: u64 = 2 << 30;
/// Scripts waiting for the background seed, counting the one being
/// seeded, as for kept totals.
pub const SH_UNSPENT_SEED_QUEUE: usize = 64;
/// A kept set is anchored this many blocks below the scripthash view, so a
/// reorg up to that depth leaves its block on the best chain.
pub const SH_UNSPENT_ANCHOR_DEPTH: u32 = 6;
/// Fks per list read of a fold.
const SH_UNSPENT_WINDOW: usize = 4096;
/// A set that grew past `--utxos-limit` is seeded again once the view is
/// this many blocks above its anchor, as spends may have brought it under.
pub const SH_UNSPENT_TOO_MANY_RECHECK: u32 = 144;

/// The unspent outputs of one script as of its anchor block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShUnspentSet {
    /// Height and hash of the block the set is as of.
    pub anchor: (u32, [u8; 32]),
    /// The set grew past `--utxos-limit` while it was folded, as electrs
    /// refuses when its set exceeds the limit at any point. `coins` is
    /// empty then.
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

/// What the kept-set directory holds: the files' sizes and when each was
/// last read, and the scripts whose set alone is larger than the byte cap.
#[derive(Default)]
struct ShUnspentKept {
    files: HashMap<[u8; 32], KeptFile>,
    bytes: u64,
    tick: u64,
    unkeepable: HashSet<[u8; 32]>,
}

#[derive(Clone, Copy)]
struct KeptFile {
    bytes: u64,
    last_read: u64,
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

    /// The most scripts kept: [`SH_UNSPENT_MAX_KEYS`].
    pub fn max_keys(&self) -> usize {
        self.max_keys.load(AtomicOrdering::SeqCst)
    }

    /// Lower the count cap, so a test reaches it with a few sets.
    #[doc(hidden)]
    pub fn set_max_keys(&self, n: usize) {
        self.max_keys.store(n, AtomicOrdering::SeqCst);
    }

    /// Queue `sh` for the background seed. `false` when the queue is full
    /// or already holds it.
    pub fn queue_seed(&self, sh: &[u8; 32]) -> bool {
        self.seeds.queue(sh)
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

    /// Scripts with a kept set, and the bytes their files take.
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
    /// Turn the kept sets on or off. On, the directory is listed: its files
    /// count against the caps, oldest name first, and whatever is over them
    /// is removed. Files are read and checked only when a read needs them.
    pub fn set_sh_unspent(&self, on: bool, max_bytes: u64) {
        self.sh_unspent
            .max_bytes
            .store(max_bytes, AtomicOrdering::SeqCst);
        let was = self.sh_unspent.enabled.swap(on, AtomicOrdering::SeqCst);
        if on && !was {
            self.list_sh_unspent();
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

    fn sh_unspent_path(&self, sh: &[u8; 32]) -> std::path::PathBuf {
        self.sh_unspent_dir().join(sh_hex(sh))
    }

    fn list_sh_unspent(&self) {
        let mut found: Vec<([u8; 32], u64)> = Vec::new();
        if let Ok(dir) = std::fs::read_dir(self.sh_unspent_dir()) {
            for entry in dir.flatten() {
                let name = entry.file_name();
                let key = name
                    .to_str()
                    .and_then(|n| rbitcoin_primitives::parse_hash32_hex(n).ok());
                let len = entry.metadata().map(|m| m.len()).ok();
                match (key, len) {
                    (Some(key), Some(len)) if entry.path().is_file() => found.push((key, len)),
                    _ => {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
        found.sort_unstable();
        let mut k = self.sh_unspent.kept();
        *k = ShUnspentKept::default();
        let max = self.sh_unspent.max_bytes.load(AtomicOrdering::SeqCst);
        let max_keys = self.sh_unspent.max_keys();
        for (key, len) in found {
            if k.files.len() >= max_keys || k.bytes.saturating_add(len) > max {
                let _ = std::fs::remove_file(self.sh_unspent_path(&key));
                continue;
            }
            k.tick += 1;
            let last_read = k.tick;
            k.files.insert(
                key,
                KeptFile {
                    bytes: len,
                    last_read,
                },
            );
            k.bytes += len;
        }
    }

    /// The kept set of `sh`, marked as read. `None` without one; a file
    /// that does not decode is removed and is `None`.
    pub fn sh_unspent_load(&self, sh: &[u8; 32]) -> Result<Option<ShUnspentSet>, QueryError> {
        {
            let mut k = self.sh_unspent.kept();
            k.tick += 1;
            let tick = k.tick;
            match k.files.get_mut(sh) {
                Some(f) => f.last_read = tick,
                None => return Ok(None),
            }
        }
        let path = self.sh_unspent_path(sh);
        let buf = match std::fs::read(&path) {
            Ok(buf) => buf,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                self.forget_sh_unspent(sh);
                return Ok(None);
            }
            Err(e) => return Err(StoreError::io(&path, e)),
        };
        match ShUnspentSet::decode(&buf) {
            Some(set) => Ok(Some(set)),
            None => {
                rbitcoin_log::warn!("sh-unspent: {} does not decode, dropped", path.display());
                self.drop_sh_unspent(sh);
                Ok(None)
            }
        }
    }

    /// Remove the kept set of `sh`.
    pub fn drop_sh_unspent(&self, sh: &[u8; 32]) {
        let _ = std::fs::remove_file(self.sh_unspent_path(sh));
        self.forget_sh_unspent(sh);
    }

    fn forget_sh_unspent(&self, sh: &[u8; 32]) {
        let mut k = self.sh_unspent.kept();
        if let Some(f) = k.files.remove(sh) {
            k.bytes -= f.bytes;
        }
    }

    /// Write `set` as the kept set of `sh`, first removing the least
    /// recently read other sets until it fits both caps. A set larger than
    /// the byte cap alone is not kept, and `sh` is noted as unkeepable.
    pub fn keep_sh_unspent(&self, sh: &[u8; 32], set: &ShUnspentSet) -> Result<(), QueryError> {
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
        let evict = {
            let mut k = self.sh_unspent.kept();
            k.unkeepable.remove(sh);
            let mut bytes_after = k.bytes - k.files.get(sh).map_or(0, |f| f.bytes) + len;
            let mut count_after = k.files.len() + usize::from(!k.files.contains_key(sh));
            let mut others: Vec<([u8; 32], KeptFile)> = k
                .files
                .iter()
                .filter(|(key, _)| *key != sh)
                .map(|(key, f)| (*key, *f))
                .collect();
            others.sort_unstable_by_key(|(_, f)| f.last_read);
            let mut evict = Vec::new();
            for (key, f) in others {
                if bytes_after <= max && count_after <= max_keys {
                    break;
                }
                bytes_after -= f.bytes;
                count_after -= 1;
                evict.push(key);
            }
            evict
        };
        for key in &evict {
            self.drop_sh_unspent(key);
        }
        let dir = self.sh_unspent_dir();
        std::fs::create_dir_all(&dir).map_err(|e| StoreError::io(&dir, e))?;
        rbitcoin_store::file::write_synced_tmp_rename(&self.sh_unspent_path(sh), &bytes)?;
        let mut k = self.sh_unspent.kept();
        k.tick += 1;
        let last_read = k.tick;
        if let Some(old) = k.files.insert(
            *sh,
            KeptFile {
                bytes: len,
                last_read,
            },
        ) {
            k.bytes -= old.bytes;
        }
        k.bytes += len;
        Ok(())
    }
}

/// A script's creates and spending transactions, read in fk order, folded
/// into its unspent outputs.
pub struct ShUnspentFolded {
    /// In create fk, then vout order. Empty when `too_many`.
    pub coins: Vec<ScriptHashUtxo>,
    /// Creates and spenders folded.
    pub entries: u64,
    /// The set grew past `--utxos-limit`; the fold stopped there.
    pub too_many: bool,
}

impl Query {
    /// The unspent outputs of `sh` at `view`: `base`, the set at the block
    /// below fk `lo`, with the creates and spending transactions from `lo`
    /// (and below `hi`, when given) applied in fk order. Fks ascend with
    /// height on the best chain, so a create below `lo` that is unspent at
    /// `view` was unspent at that block and is in `base`. Each list read
    /// is a window of [`SH_UNSPENT_WINDOW`]; after it `step` runs, and a
    /// `false` from it ends the fold with `None`. Stops with `too_many`
    /// once the set holds more than `--utxos-limit` outputs.
    ///
    /// Needs a complete spend history and a view near the spend index
    /// ([`Self::sh_spend_fold_gap`]). A view a disconnect took out
    /// meanwhile is [`StoreError::Stale`].
    #[allow(clippy::too_many_arguments)]
    fn sh_unspent_fold(
        &self,
        sh: &[u8; 32],
        base: Vec<ScriptHashUtxo>,
        lo: u64,
        hi: Option<u64>,
        view: &ChainView,
        step: &mut dyn FnMut() -> Result<bool, QueryError>,
    ) -> Result<Option<ShUnspentFolded>, QueryError> {
        let gap = self.sh_spend_fold_gap(sh, view)?;
        let genesis = self.genesis_coinbase_fk()?;
        let keys = (sh_spend_history_key(sh), sh_spend_live_key(sh));
        let limit = self.utxos_limit() as usize;
        let mut coins: BTreeMap<(u64, u32), ScriptHashUtxo> = base
            .into_iter()
            .map(|c| ((c.create_tx_fk.0, c.tx_pos), c))
            .collect();
        let (mut creates, mut spends) = (FoldSide::from(lo), FoldSide::from(lo));
        let mut entries = 0u64;
        loop {
            if coins.len() > limit {
                return Ok(Some(ShUnspentFolded {
                    coins: Vec::new(),
                    entries,
                    too_many: true,
                }));
            }
            if creates.pending.is_empty() && !creates.done {
                let fks = self.stable_sh_create_fks_from(sh, creates.lo, SH_UNSPENT_WINDOW)?;
                creates.take_below(fks, SH_UNSPENT_WINDOW, hi);
                if !step()? {
                    return Ok(None);
                }
                continue;
            }
            if spends.pending.is_empty() && !spends.done {
                let fks = self.sh_spend_window(&keys, &gap, spends.lo, SH_UNSPENT_WINDOW)?;
                spends.take_below(fks, SH_UNSPENT_WINDOW, hi);
                if !step()? {
                    return Ok(None);
                }
                continue;
            }
            let next_spend = spends.pending.front().copied();
            match creates.pending.front() {
                Some(&c) if next_spend.is_none_or(|s| c <= s) => {
                    let mut run = Vec::new();
                    while let Some(&c) = creates.pending.front() {
                        if next_spend.is_some_and(|s| c > s) {
                            break;
                        }
                        run.push(Fk(c));
                        creates.pending.pop_front();
                    }
                    entries += run.len() as u64;
                    self.fold_unspent_creates(sh, &run, genesis, view, &mut coins)?;
                }
                _ => {
                    let Some(s) = spends.pending.pop_front() else {
                        break;
                    };
                    entries += 1;
                    if self.confirmed_strong_in(Fk(s), view)? {
                        for (parent, vout) in self.tx_prevouts_for_fk(Fk(s))? {
                            coins.remove(&(parent.0, vout));
                        }
                    }
                }
            }
        }
        if !view.still_live(self)? {
            return Err(StoreError::Stale("chain view moved"));
        }
        Ok(Some(ShUnspentFolded {
            coins: coins.into_values().collect(),
            entries,
            too_many: false,
        }))
    }

    /// Add the coins of `sh` that the creates in `run` confirmed-strong at
    /// `view` pay (the genesis coinbase's never: it is unspendable).
    fn fold_unspent_creates(
        &self,
        sh: &[u8; 32],
        run: &[Fk],
        genesis: Option<Fk>,
        view: &ChainView,
        coins: &mut BTreeMap<(u64, u32), ScriptHashUtxo>,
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
        for out in self.expand_create_fks_waved_uncounted(sh, &wave, ShJoinNeed::BALANCE)? {
            if out.unspendable {
                continue;
            }
            let Some(&tx_hash) = by_fk.get(&out.create_tx_fk.0) else {
                return Err(StoreError::Corrupt("invariant: SH create identity miss"));
            };
            coins.insert(
                (out.create_tx_fk.0, out.vout),
                ScriptHashUtxo {
                    tx_hash,
                    tx_pos: out.vout,
                    height: i64::from(out.create_height),
                    value: out.value,
                    create_tx_fk: out.create_tx_fk,
                },
            );
        }
        Ok(())
    }

    /// Seed or move forward the kept set of the oldest queued script
    /// ([`ShUnspent::queue_seed`]). `None` with an empty queue. The script
    /// leaves the queue whatever the outcome.
    pub fn sh_unspent_seed_next(
        &self,
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<Option<[u8; 32]>, QueryError> {
        let Some(sh) = self.sh_unspent.seeds.take() else {
            return Ok(None);
        };
        let res = self.sh_unspent_seed(&sh, throttle, pacer);
        self.sh_unspent.seeds.done(&sh);
        res.map(|()| Some(sh))
    }

    /// Keep the set of `sh` as of [`SH_UNSPENT_ANCHOR_DEPTH`] blocks below
    /// the pinned scripthash view, so a reorg that deep leaves it on the
    /// best chain. A kept set on the best chain below that block is moved
    /// forward by the creates and spenders above it; without one, the fold
    /// reads the script's whole history. Paced to the read budget after
    /// every list read; nothing kept when the pacer is cancelled.
    fn sh_unspent_seed(
        &self,
        sh: &[u8; 32],
        throttle: ShSpendBackfillThrottle,
        pacer: &mut dyn ShSpendPacer,
    ) -> Result<(), QueryError> {
        if !self.sh_unspent_enabled() || self.sh_spend.history_complete(sh) != Some(true) {
            return Ok(());
        }
        let Some(view) = self.pin_sh_chain_view()? else {
            return Ok(());
        };
        let target = view.height.0.saturating_sub(SH_UNSPENT_ANCHOR_DEPTH);
        let Some((_, rec)) = self.header_at_height(Height(target))? else {
            return Err(StoreError::Stale("chain view moved"));
        };
        let hi = if target < view.height.0 {
            Some(self.first_fk_above(target)?)
        } else {
            None
        };
        let (base, lo) = match self.sh_unspent_load(sh)? {
            Some(set)
                if !set.too_many
                    && set.anchor.0 <= target
                    && self.sh_unspent_anchor_live(set.anchor)? =>
            {
                if set.anchor.0 == target {
                    return Ok(());
                }
                (set.coins, self.first_fk_above(set.anchor.0)?)
            }
            _ => (Vec::new(), 0),
        };
        let start = pacer.io();
        let folded = self.sh_unspent_fold(sh, base, lo, hi, &view, &mut || {
            pace_reads(start, throttle, pacer);
            Ok(!pacer.cancelled())
        })?;
        let Some(folded) = folded else {
            return Ok(());
        };
        let coins = folded.coins.len();
        self.keep_sh_unspent(
            sh,
            &ShUnspentSet {
                anchor: (target, rec.hash),
                too_many: folded.too_many,
                coins: folded.coins,
            },
        )?;
        rbitcoin_log::info!(
            "sh-unspent: kept scripthash={} anchor={target} coins={coins} too_many={} from={lo} entries={}",
            sh_hex(sh),
            folded.too_many,
            folded.entries
        );
        Ok(())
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
    /// Confirmed unspent outputs of `sh` at `view` from its kept set, for a
    /// script above `--max-sh-creates` on a thread that holds
    /// [`crate::sh_spend_reader::ShSpendReaderAllowed`]: the set at its
    /// anchor with the creates and spending transactions above the anchor
    /// applied in fk order, within the page budget of a
    /// reader page. In listunspent order.
    ///
    /// `None` leaves the read to the join: `--sh-unspent` off, a script at
    /// or below the cap, a thread without the reader, or a view below the
    /// anchor. Refusals: a spend history that is not complete is
    /// [`ShSpendRefusal::Building`]; a script without a set, whose anchor
    /// left the best chain, or whose blocks above the anchor read more than
    /// the budget is queued for the background seed and is
    /// [`StoreError::ShTotalsSeeding`]; a set larger than the byte cap is
    /// [`ShSpendRefusal::PageBudget`]; a set that grew past
    /// `--utxos-limit` is [`StoreError::TooManyUtxos`].
    pub fn sh_unspent_listunspent(
        &self,
        sh: &[u8; 32],
        view: &ChainView,
    ) -> Result<Option<Vec<ScriptHashUtxo>>, QueryError> {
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
        let Some(set) = self.sh_unspent_load(sh)? else {
            return self.sh_unspent_seeding(sh);
        };
        if set.anchor.0 > view.height.0 {
            return Ok(None);
        }
        if !self.sh_unspent_anchor_live(set.anchor)? {
            self.drop_sh_unspent(sh);
            return self.sh_unspent_seeding(sh);
        }
        let limit = self.utxos_limit();
        let too_many = StoreError::TooManyUtxos {
            utxos: (limit as usize).saturating_add(1),
            limit,
        };
        if set.too_many {
            if view.height.0 >= set.anchor.0.saturating_add(SH_UNSPENT_TOO_MANY_RECHECK) {
                self.sh_unspent.queue_seed(sh);
            }
            return Err(too_many);
        }
        let anchor = set.anchor.0;
        let folded = if anchor == view.height.0 {
            if !view.still_live(self)? {
                return Err(StoreError::Stale("chain view moved"));
            }
            ShUnspentFolded {
                coins: set.coins,
                entries: 0,
                too_many: false,
            }
        } else {
            let budget = crate::sh_spend_reader::ShSpendReadBudget {
                start: rbitcoin_store::read_count::now(),
                limit: crate::sh_spend_reader::sh_spend_reader_page_limit(self.max_sh_creates()),
            };
            let lo = self.first_fk_above(anchor)?;
            match self.sh_unspent_fold(sh, set.coins, lo, None, view, &mut || {
                budget.check().map(|()| true)
            }) {
                Ok(Some(folded)) => folded,
                Ok(None) => return Err(StoreError::Corrupt("invariant: SH unspent read stopped")),
                Err(StoreError::ShSpendUnavailable(ShSpendRefusal::PageBudget)) => {
                    return self.sh_unspent_seeding(sh);
                }
                Err(e) => return Err(e),
            }
        };
        if folded.too_many {
            return Err(too_many);
        }
        let mut coins = folded.coins;
        crate::scripthash::sort_listunspent(&mut coins);
        Ok(Some(coins))
    }

    /// Queue `sh` for the background seed and refuse the read with the
    /// seeding text, as kept totals do.
    fn sh_unspent_seeding<T>(&self, sh: &[u8; 32]) -> Result<T, QueryError> {
        self.sh_unspent.queue_seed(sh);
        Err(StoreError::ShTotalsSeeding)
    }
}
