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
use crate::sh_totals::SeedQueue;
use bitcoin::hashes::{sha256, Hash};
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
