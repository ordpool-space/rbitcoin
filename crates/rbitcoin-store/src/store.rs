use crate::chain::{
    flush_class_c_appended, flush_class_c_tables, ConfirmedTable, HeaderTxsTable, StrongTxTable,
};
use crate::error::StoreError;
use crate::file::tmp_sidecar_path;
use crate::hashhead::{HeadOpenOpts, HeadScale};
use crate::header_table::{HeaderRecord, HeaderTable};
use crate::height_fence::{FenceRun, HeightFence, MtpRing};
use crate::point_table::{self, PointRecord};
use crate::replace::move_file;
use crate::scripthash::ScriptHashTable;
use crate::spender_table::SpenderTable;
use crate::store_secret::{secret_path, SECRET_FILE};
use crate::tx_table::{InputRecord, OutputRecord, TxRecord, TxTable};
use crate::tx_table::{SpendCommitted, SpendRowsSynced};
use crate::txid_body::{chunk_ranges, READ_FKS};
use rbitcoin_primitives::{
    schema_file_openable, DisjointBits, Fk, Height, SCHEMA_VERSION, STORE_MAGIC,
};
use std::path::{Path, PathBuf};

/// Drop strong bits whose create is not on the best chain at or below `limit`.
///
/// `fks` that are already false stay false. The true ones are walked in fk
/// order against the fence, which is sorted by `first_fk`.
fn keep_confirmed(runs: &[FenceRun], fks: &[Fk], limit: u32, bits: &mut [bool]) {
    let mut order: Vec<usize> = (0..fks.len())
        .filter(|&i| bits.get(i) == Some(&true))
        .collect();
    order.sort_unstable_by_key(|&i| fks[i].0);
    // Runs are sorted by first_fk and disjoint, so their ends are monotone
    // too. Find the first run once; the loop then advances that cursor, so a
    // chunk with one spender does not walk from genesis and a full chunk
    // does not binary-search the fence per fk.
    let mut ri = order.first().map_or(0, |&i| {
        runs.partition_point(|run| run.first_fk.saturating_add(u64::from(run.count)) <= fks[i].0)
    });
    for i in order {
        let id = fks[i].0;
        while ri < runs.len() && runs[ri].first_fk.saturating_add(u64::from(runs[ri].count)) <= id {
            ri += 1;
        }
        let on = runs
            .get(ri)
            .is_some_and(|run| run.contains(id) && run.height <= limit);
        bits[i] = on;
    }
}

fn defer_multi(group: &[(bool, Fk)]) -> bool {
    group
        .iter()
        .any(|&(multi, field)| multi && !field.is_null())
}

fn sole_fks_live(slots: &[Vec<(bool, Fk)>]) -> Vec<Fk> {
    let mut fks = Vec::new();
    for group in slots {
        if defer_multi(group) {
            continue;
        }
        push_sole_fks(&mut fks, group);
    }
    fks
}

fn push_sole_fks(fks: &mut Vec<Fk>, group: &[(bool, Fk)]) {
    for &(multi, field) in group {
        if multi || field.is_null() {
            continue;
        }
        fks.push(field);
    }
}

struct SoleCursor<'a> {
    at: &'a mut usize,
    strong: &'a [bool],
    tip: Option<u32>,
}

fn sole_vouts(
    store: &Store,
    create: Fk,
    group: &[(bool, Fk)],
    at: &mut usize,
    strong: &[bool],
    tip: Option<u32>,
) -> Result<Option<Vec<u32>>, StoreError> {
    if defer_multi(group) {
        return Ok(None);
    }
    let mut vouts = Vec::new();
    let mut cur = SoleCursor { at, strong, tip };
    for (vout, &slot) in group.iter().enumerate() {
        push_unspent(store, create, vout, slot, &mut cur, &mut vouts)?;
    }
    Ok(Some(vouts))
}

fn push_unspent(
    store: &Store,
    create: Fk,
    vout: usize,
    slot: (bool, Fk),
    cur: &mut SoleCursor<'_>,
    vouts: &mut Vec<u32>,
) -> Result<(), StoreError> {
    let vout = u32::try_from(vout)
        .map_err(|_| StoreError::Corrupt("invariant: vout overflow in txout span"))?;
    if !store.slot_spent(create, vout, slot, cur.at, cur.strong, cur.tip)? {
        vouts.push(vout);
    }
    Ok(())
}

fn live_rows(
    store: &Store,
    first: u64,
    slots: &[Vec<(bool, Fk)>],
    at: &mut usize,
    strong: &[bool],
    tip: Option<u32>,
) -> Result<Vec<Vec<u32>>, StoreError> {
    let mut out = Vec::with_capacity(slots.len());
    for (ci, group) in slots.iter().enumerate() {
        out.push(live_row(
            store,
            Fk(first + ci as u64),
            group,
            at,
            strong,
            tip,
        )?);
    }
    Ok(out)
}

/// Unspent vouts of one create, including a multi-spender output.
///
/// A multi slot is resolved here. That can read `spent.ovf`, so the scan
/// calls this only after its ring is down. [`sole_vouts`] leaves that create
/// for this path instead.
fn live_row(
    store: &Store,
    create: Fk,
    group: &[(bool, Fk)],
    at: &mut usize,
    strong: &[bool],
    tip: Option<u32>,
) -> Result<Vec<u32>, StoreError> {
    let mut vouts = Vec::new();
    let mut cur = SoleCursor { at, strong, tip };
    for (vout, &slot) in group.iter().enumerate() {
        push_unspent(store, create, vout, slot, &mut cur, &mut vouts)?;
    }
    Ok(vouts)
}

/// Sidecar in the hot `{datadir}/store`. Present when the append-only files live
/// under `{datadir-cold}/store`. Presence-only (the path comes from the operator).
pub const SEQSIGWIT_RELOC_NAME: &str = "seqsigwit.reloc";

/// Index directories that live next to seqsigwit when the store is split.
#[doc(hidden)]
pub const COLD_INDEX_DIRS: &[&str] = &[
    "blockfilter.idx",
    "blockfilter.body",
    "sp_tweaks.idx",
    "sp_tweaks.body",
];

/// Where a store’s files live, plus open-time head geometry.
///
/// `dir` is `{datadir}/store`. When `cold_dir` is set and distinct, the
/// append-only IBD files live there: `seqsigwit.*`, `txstat.*`, `input.*`,
/// and (once enabled) `blockfilter.*` and `sp_tweaks.*`. The pin set stays
/// in `dir`.
///
/// [`Self::single`] / `Self::with_cold` are **Mainnet** scale (production).
/// Tests use [`Self::tiny`]. Scale is not read from `RBITCOIN_HEAD_SCALE`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreLayout {
    pub dir: PathBuf,
    pub cold_dir: Option<PathBuf>,
    pub head_scale: HeadScale,
    pub tx_head_rebuild_seal_bits: Option<u32>,
    pub tx_head_rebuild_workers: Option<usize>,
}

impl StoreLayout {
    pub fn single(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            cold_dir: None,
            head_scale: HeadScale::Mainnet,
            tx_head_rebuild_seal_bits: None,
            tx_head_rebuild_workers: None,
        }
    }

    pub fn tiny(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            cold_dir: None,
            head_scale: HeadScale::Tiny,
            tx_head_rebuild_seal_bits: None,
            tx_head_rebuild_workers: None,
        }
    }

    pub fn with_cold_dir(mut self, cold_dir: impl Into<PathBuf>) -> Self {
        self.cold_dir = Some(cold_dir.into());
        self
    }

    pub fn with_rebuild_seal_bits(mut self, bits: u32) -> Self {
        self.tx_head_rebuild_seal_bits = Some(bits);
        self
    }

    pub fn with_rebuild_workers(mut self, n: usize) -> Self {
        self.tx_head_rebuild_workers = Some(n);
        self
    }

    /// Header hash-head slot target (honors `RBITCOIN_HEAD_SLOTS_HEADER`).
    pub fn header_slots(&self) -> u64 {
        crate::hashhead::initial_slots_for(self.head_scale)
    }

    /// SH main shard count for this scale (1 Tiny, 64 Mainnet).
    pub fn sh_shard_count(&self) -> usize {
        self.head_scale.sh_main_shards()
    }

    /// `tx.head` bits for this scale.
    pub fn tx_head_bits(&self) -> u32 {
        crate::address_head::bits_for_scale(self.head_scale)
    }

    pub fn open_opts(&self) -> HeadOpenOpts {
        HeadOpenOpts {
            scale: self.head_scale,
            rebuild_seal_bits: self.tx_head_rebuild_seal_bits,
            rebuild_workers: self.tx_head_rebuild_workers,
        }
    }

    /// True when seqsigwit is configured on a different directory than the hot store.
    pub fn is_split(&self) -> bool {
        self.cold_dir.as_ref().is_some_and(|c| c != &self.dir)
    }

    pub fn seqsigwit_dir(&self) -> &Path {
        self.cold_dir
            .as_deref()
            .filter(|c| *c != self.dir)
            .unwrap_or(&self.dir)
    }
}

#[doc(hidden)]
pub fn rename_legacy_pairs(dir: &Path, pairs: &[(&str, &str)]) -> Result<(), StoreError> {
    if !dir.exists() {
        return Ok(());
    }
    for (old, new) in pairs {
        let from = dir.join(old);
        let to = dir.join(new);
        if !from.exists() {
            continue;
        }
        if to.exists() {
            return Err(StoreError::Layout(format!(
                "{} and {} both exist; keep only {}",
                from.display(),
                to.display(),
                new
            )));
        }
        // If a power cut brings the old name back, the next open renames again.
        move_file(&from, &to)
            .map_err(|e| StoreError::io(&from, e))?
            .dir_unsynced();
    }
    Ok(())
}

pub fn rename_legacy_input_files(dir: &Path) -> Result<(), StoreError> {
    rename_legacy_pairs(
        dir,
        &[
            ("inputs.loc", "input.loc"),
            ("inputs.off", "input.off"),
            ("inputs.body", "input.body"),
        ],
    )
}

pub fn rename_legacy_inwit_files(dir: &Path) -> Result<(), StoreError> {
    rename_legacy_pairs(
        dir,
        &[
            ("inwit.body", "seqsigwit.body"),
            ("inwit.loc", "seqsigwit.loc"),
            ("inwit.off", "seqsigwit.off"),
            ("inwit.loc.ovf", "seqsigwit.loc.ovf"),
            ("inwit.idx", "seqsigwit.idx"),
            ("inwit.reloc", "seqsigwit.reloc"),
            ("inwit.prune", "seqsigwit.prune"),
            ("inwit.window", "seqsigwit.window"),
        ],
    )
}

#[doc(hidden)]
pub fn refuse_cold_index_dirs(hot: &Path, cold: &Path) -> Result<(), StoreError> {
    for name in COLD_INDEX_DIRS {
        let on_hot = hot.join(name);
        let on_cold = cold.join(name);
        if !on_hot.is_dir() {
            continue;
        }
        if on_cold.exists() {
            return Err(StoreError::Layout(format!(
                "{name} exists in both {} and {}; keep it only under the cold store",
                hot.display(),
                cold.display()
            )));
        }
        return Err(StoreError::Layout(format!(
            "{name} is still in {}; move it next to seqsigwit under {}",
            hot.display(),
            cold.display()
        )));
    }
    Ok(())
}

#[doc(hidden)]
pub fn seqsigwit_files_present(dir: &Path) -> bool {
    [
        "seqsigwit.body",
        "seqsigwit.loc",
        "seqsigwit.idx",
        "inwit.body",
        "inwit.loc",
        "inwit.idx",
    ]
    .iter()
    .any(|name| dir.join(name).exists())
}

#[doc(hidden)]
pub fn seqsigwit_reloc_path(hot: &Path) -> PathBuf {
    hot.join(SEQSIGWIT_RELOC_NAME)
}

/// Decide the seqsigwit VarTable directory. Split stores refuse leftovers in hot
/// and dual copies; a reloc marker without `--datadir-cold` is a layout error
/// (not `Corrupt`).
#[doc(hidden)]
pub fn resolve_seqsigwit_dir(layout: &StoreLayout) -> Result<PathBuf, StoreError> {
    rename_legacy_inwit_files(&layout.dir)?;
    rename_legacy_input_files(&layout.dir)?;
    if !layout.is_split() {
        if seqsigwit_reloc_path(&layout.dir).exists() {
            return Err(StoreError::Layout(format!(
                "seqsigwit is on a cold datadir ({SEQSIGWIT_RELOC_NAME} present); pass --datadir-cold"
            )));
        }
        return Ok(layout.dir.clone());
    }
    let cold = layout.seqsigwit_dir();
    let hot_has = seqsigwit_files_present(&layout.dir);
    // With witness files in both, the cold ones may be another datadir's.
    if !hot_has {
        rename_legacy_inwit_files(cold)?;
        rename_legacy_input_files(cold)?;
    }
    if !cold.exists() {
        std::fs::create_dir_all(cold).map_err(|e| StoreError::io(cold, e))?;
    } else if !cold.is_dir() {
        return Err(StoreError::NotDirectory(cold.to_path_buf()));
    }
    let cold_has = seqsigwit_files_present(cold);
    match (hot_has, cold_has) {
        (true, true) => Err(StoreError::Layout(format!(
            "seqsigwit.body exists in both {} and {}; keep it only under the cold store",
            layout.dir.display(),
            cold.display()
        ))),
        (true, false) => Err(StoreError::Layout(format!(
            "seqsigwit is still in {}; move seqsigwit.body and seqsigwit.loc to {} \
             (copy+remove if cross-device)",
            layout.dir.display(),
            cold.display()
        ))),
        (false, _) => Ok(cold.to_path_buf()),
    }
}

/// How long `getblockchaininfo` `size_on_disk` reuses a directory walk.
pub const DATADIR_BYTES_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// Return the cached byte sum when `now` is still inside `ttl` of the sample.
/// Otherwise call `walk` and return that sum stamped at `now`.
#[doc(hidden)]
pub fn cached_dir_bytes(
    cached: Option<(std::time::Instant, u64)>,
    now: std::time::Instant,
    ttl: std::time::Duration,
    walk: impl FnOnce() -> u64,
) -> (std::time::Instant, u64) {
    if let Some((at, n)) = cached {
        if now.saturating_duration_since(at) < ttl {
            return (at, n);
        }
    }
    (now, walk())
}

/// Install `(at, n)` when `at` is not older than the stored sample.
/// A walk that started earlier must not hide a total sampled later.
#[doc(hidden)]
pub fn publish_dir_bytes(
    slot: &mut Option<(std::time::Instant, u64)>,
    at: std::time::Instant,
    n: u64,
) -> u64 {
    if let Some((prev_at, prev_n)) = *slot {
        if prev_at > at {
            return prev_n;
        }
    }
    *slot = Some((at, n));
    n
}

/// Like [`publish_dir_bytes`], discarding the sample if the cache generation
/// moved while the directory walk was in flight.
#[doc(hidden)]
pub fn publish_dir_bytes_for_gen(
    slot: &mut Option<(std::time::Instant, u64)>,
    sampled_gen: u64,
    current_gen: u64,
    at: std::time::Instant,
    n: u64,
) -> u64 {
    if sampled_gen != current_gen {
        return n;
    }
    publish_dir_bytes(slot, at, n)
}

#[doc(hidden)]
pub fn dir_file_bytes(root: &Path) -> u64 {
    fn walk(p: &Path, acc: &mut u64) {
        let Ok(rd) = std::fs::read_dir(p) else {
            return;
        };
        for ent in rd.flatten() {
            let path = ent.path();
            let Ok(meta) = ent.metadata() else {
                continue;
            };
            if meta.is_dir() {
                walk(&path, acc);
            } else if meta.is_file() {
                *acc = acc.saturating_add(meta.len());
            }
        }
    }
    let mut n = 0;
    walk(root, &mut n);
    n
}

#[doc(hidden)]
pub fn write_seqsigwit_reloc(hot: &Path) -> Result<(), StoreError> {
    let p = seqsigwit_reloc_path(hot);
    if p.exists() {
        return Ok(());
    }
    std::fs::write(&p, b"seqsigwit\n").map_err(|e| StoreError::io(&p, e))
}

/// Top-level store handle for a datadir `store/` directory.
pub struct Store {
    pub path: PathBuf,
    /// `{datadir-cold}/store` when append-only files are split; `None` = they live in [`Self::path`].
    pub cold_path: Option<PathBuf>,
    pub head_scale: HeadScale,
    pub headers: HeaderTable,
    pub txs: TxTable,
    /// Multi-spender overflow (`spent.ovf`). Sole spends live on create outputs.
    pub spenders: SpenderTable,
    pub scripthash: ScriptHashTable,
    pub confirmed: ConfirmedTable,
    pub strong_tx: StrongTxTable,
    /// Class A: header_fk → tx list (archive before tip confirm).
    /// Confirmed heights resolve txs via `confirmed[h]` → this list.
    pub header_txs: HeaderTxsTable,
    /// Resident create-height fence (confirmed[] + header_txs). No `tx_height.body`.
    pub height_fence: std::sync::RwLock<HeightFence>,
    /// [`Self::get_fk_by_txid_tip_height`] calls. Debug builds only.
    #[cfg(debug_assertions)]
    pub tip_txid_lookups: std::sync::atomic::AtomicU64,
    /// BIP113 window at the fence tip (extend O(1); pop rebuilds).
    pub mtp_ring: std::sync::RwLock<MtpRing>,
    /// Latest confirm height plus one. Zero means no snapshot yet.
    pub spend_snapshot: std::sync::atomic::AtomicU64,
    /// Serializes spend-marker publishes so a checkpoint cannot overwrite a clamp.
    pub spend_marker: std::sync::Mutex<()>,
    /// First height of a confirm write whose spend annotate has not finished,
    /// plus one. Zero means none.
    pub spend_annotate_from: std::sync::atomic::AtomicU64,
    /// Disconnects since process start. A checkpoint publishes only when this
    /// word is unchanged across its `sync_data` window.
    pub spend_reorg_gen: std::sync::atomic::AtomicU64,
    /// [`Self::spend_reorg_gen`] at the last spend delta freeze: a freeze
    /// that sees it move filters its notes by spender.
    spend_freeze_reorg_gen: std::sync::atomic::AtomicU64,
    /// Even while confirmed spentness is stable. Odd while a confirm annotate
    /// or a disconnect is publishing a change.
    pub utxo_view: crate::sync::atomic::AtomicU64,
    /// One publisher at a time. Overlapping holds would make the stamp look even.
    utxo_publish: std::sync::Mutex<()>,
    /// Confirm readers wait here while a `--datadir-hdd` write holds the spindle.
    /// Flag off never locks, so [`Self::spindle_wait`] returns immediately.
    pub spindle: Spindle,
    /// Last `size_on_disk` walk. Reused for [`DATADIR_BYTES_TTL`].
    pub datadir_bytes_cache: std::sync::Mutex<Option<(std::time::Instant, u64)>>,
    /// Incremented on cache invalidation so an overlapping walk started
    /// before prealloc trim cannot republish a pre-trim size.
    datadir_bytes_gen: std::sync::atomic::AtomicU64,
}

/// `--datadir-hdd` write burst. The holder sets the flag; a reader waits.
pub struct Spindle {
    held: std::sync::Mutex<bool>,
    cv: std::sync::Condvar,
}

impl Spindle {
    fn new() -> Self {
        Self {
            held: std::sync::Mutex::new(false),
            cv: std::sync::Condvar::new(),
        }
    }
}

/// Held across one rotating-media write burst. Drop releases [`Store::spindle_wait`].
pub struct SpindleHold<'a> {
    spindle: Option<&'a Spindle>,
}

impl Drop for SpindleHold<'_> {
    fn drop(&mut self) {
        let Some(spindle) = self.spindle.take() else {
            return;
        };
        let mut held = spindle.held.lock().unwrap_or_else(|p| p.into_inner());
        *held = false;
        drop(held);
        spindle.cv.notify_all();
    }
}

/// Holds [`Store::utxo_view`] odd until drop.
pub struct UtxoViewGuard<'a> {
    pub view: &'a crate::sync::atomic::AtomicU64,
    _exclusive: std::sync::MutexGuard<'a, ()>,
}

fn hold_view<'a>(
    publish: &'a std::sync::Mutex<()>,
    view: &'a crate::sync::atomic::AtomicU64,
) -> UtxoViewGuard<'a> {
    use crate::sync::atomic::Ordering;
    let exclusive = publish.lock().unwrap_or_else(|e| e.into_inner());
    let prev = view.fetch_add(1, Ordering::AcqRel);
    debug_assert_eq!(
        prev & 1,
        0,
        "utxo view guards must not overlap; the counter would look stable"
    );
    UtxoViewGuard {
        view,
        _exclusive: exclusive,
    }
}

impl Drop for UtxoViewGuard<'_> {
    fn drop(&mut self) {
        use crate::sync::atomic::Ordering;
        self.view.fetch_add(1, Ordering::Release);
    }
}

/// How txid → Class A fk picks among rows with the same txid.
///
/// Head probe is newest-first. A later **unconnected** row (rejected block)
/// must not hide an older **connected** instance (height fence hit).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TxidResolveMode {
    /// Connected instance only (fence height Some). Else `None`.
    /// Confirm stamp, structural spends, mempool "confirmed?", annotate.
    TipOnly,
    /// Connected if any, else newest unconnected Class A row (RPC / reconstruct).
    TipThenAny,
}

/// Compact `items` to the in-order live vouts from [`Store::unspent_create_vouts`].
pub fn keep_unspent_vout_subsequence<T>(
    items: &mut Vec<T>,
    live: &[u32],
    vout: impl Fn(&T) -> u32,
) {
    if live.len() == items.len() {
        return;
    }
    let mut i = 0;
    items.retain(|item| {
        if i < live.len() && live[i] == vout(item) {
            i += 1;
            true
        } else {
            false
        }
    });
}

/// Note `height` on the pending word. The next spend freeze reads it.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn note_pending_at_next_spend_freeze(height: u32) {
    SPEND_FREEZE_PENDING.with(|c| c.set(Some(height)));
}

#[cfg(debug_assertions)]
fn take_spend_freeze_pending() -> Option<u32> {
    SPEND_FREEZE_PENDING.with(|c| c.replace(None))
}

fn pending_height(word: &std::sync::atomic::AtomicU64) -> Option<u32> {
    use std::sync::atomic::Ordering;
    match word.load(Ordering::Acquire) & 0xffff_ffff {
        0 => None,
        h => Some(h.saturating_sub(1) as u32),
    }
}

fn note_annotate_pending(word: &std::sync::atomic::AtomicU64, height: u32) -> u64 {
    use std::sync::atomic::Ordering;
    let v = u64::from(height) + 1;
    if v > u64::from(u32::MAX) {
        return word.load(Ordering::Acquire);
    }
    word.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
        let cur_h = cur & 0xffff_ffff;
        let new_h = if cur_h == 0 { v } else { cur_h.min(v) };
        let mut gen = (cur >> 32).wrapping_add(1);
        if gen == 0 {
            gen = 1;
        }
        let next = DisjointBits::place_above(new_h, gen, 32);
        (next != cur).then_some(next)
    })
    .map_or(0, |prev| {
        let cur_h = prev & 0xffff_ffff;
        let new_h = if cur_h == 0 { v } else { cur_h.min(v) };
        let mut gen = (prev >> 32).wrapping_add(1);
        if gen == 0 {
            gen = 1;
        }
        let next = DisjointBits::place_above(new_h, gen, 32);
        if next == prev {
            prev
        } else {
            next
        }
    })
}

#[cfg(debug_assertions)]
std::thread_local! {
    static SPEND_FREEZE_PENDING: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

impl Store {
    pub fn create(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::create_layout(StoreLayout::single(path.into()))
    }

    pub fn create_tiny(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::create_layout(StoreLayout::tiny(path.into()))
    }

    pub fn create_layout(layout: StoreLayout) -> Result<Self, StoreError> {
        let head = crate::address_head::default_layout(layout.head_scale);
        Self::create_layout_with_head(layout, head)
    }

    pub fn create_layout_with_head(
        layout: StoreLayout,
        head: crate::address_head::HeadLayout,
    ) -> Result<Self, StoreError> {
        Self::create_layout_with_head_and_spend_policy(
            layout,
            head,
            crate::spend_delta::Policy::DEFAULT,
        )
    }

    pub(crate) fn create_layout_with_head_and_spend_policy(
        layout: StoreLayout,
        head: crate::address_head::HeadLayout,
        spend_policy: crate::spend_delta::Policy,
    ) -> Result<Self, StoreError> {
        // SH open-address shards open many FDs; raise soft nofile before create.
        crate::file::ensure_nofile_budget();
        let path = layout.dir.clone();
        if path.exists() {
            if !path.is_dir() {
                return Err(StoreError::NotDirectory(path));
            }
        } else {
            std::fs::create_dir_all(&path).map_err(|e| StoreError::io(&path, e))?;
        }
        crate::cold_owner::claim_for_creation(&layout)?;
        let seqsigwit_dir = resolve_seqsigwit_dir(&layout)?;
        let opts = layout.open_opts();
        let txs = TxTable::create_with_head_layout_seqsigwit_and_spend_policy(
            &path,
            &seqsigwit_dir,
            head,
            opts,
            spend_policy,
        )?;
        if layout.is_split() {
            write_seqsigwit_reloc(&path)?;
        }
        let cold_path = layout.is_split().then_some(seqsigwit_dir);
        let store = Self {
            headers: HeaderTable::create_with_scale(&path, layout.head_scale)?,
            txs,
            spenders: SpenderTable::create(&path)?,
            scripthash: ScriptHashTable::create_with_scale(&path, layout.head_scale)?,
            confirmed: ConfirmedTable::create(&path)?,
            strong_tx: StrongTxTable::create_with_scale(&path, layout.head_scale)?,
            header_txs: HeaderTxsTable::create(&path)?,
            height_fence: std::sync::RwLock::new(HeightFence::empty()),
            mtp_ring: std::sync::RwLock::new(MtpRing::empty()),
            #[cfg(debug_assertions)]
            tip_txid_lookups: std::sync::atomic::AtomicU64::new(0),
            spend_snapshot: std::sync::atomic::AtomicU64::new(0),
            spend_annotate_from: std::sync::atomic::AtomicU64::new(0),
            spend_reorg_gen: std::sync::atomic::AtomicU64::new(0),
            spend_freeze_reorg_gen: std::sync::atomic::AtomicU64::new(0),
            utxo_view: crate::sync::atomic::AtomicU64::new(0),
            utxo_publish: std::sync::Mutex::new(()),
            spend_marker: std::sync::Mutex::new(()),
            spindle: Spindle::new(),
            datadir_bytes_cache: std::sync::Mutex::new(None),
            datadir_bytes_gen: std::sync::atomic::AtomicU64::new(0),
            path: path.clone(),
            cold_path,
            head_scale: layout.head_scale,
        };
        // Commit point. A kill before this rename-less write leaves no meta.
        write_meta(&path)?;
        Ok(store)
    }

    pub fn open(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_layout(StoreLayout::single(path.into()))
    }

    pub fn open_tiny(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_layout(StoreLayout::tiny(path.into()))
    }

    pub fn open_layout(layout: StoreLayout) -> Result<Self, StoreError> {
        crate::file::ensure_nofile_budget();
        let path = layout.dir.clone();
        if !path.is_dir() {
            return Err(StoreError::NotDirectory(path));
        }
        let meta_ver = check_meta(&path)?;
        crate::cold_owner::check_or_adopt(&layout)?;
        restore_open_marks(&layout)?;
        open_layout_refuse_old(&path, meta_ver)?;
        open_layout_rewrite_spend_delta(&path, meta_ver)?;
        drop_unread_store_leftovers(&path);
        let (scripthash, header_txs) =
            open_or_create_scripthash_header_txs(&path, layout.head_scale)?;
        let confirmed = ConfirmedTable::open(&path)?;
        let hole_cut = crate::integrity::cut_or_refuse_confirmed_hole(&path, &confirmed)?;
        let height_fence = HeightFence::from_confirmed(&confirmed, &header_txs)?;
        drop_leftover_tx_height(&path);
        crate::scripthash::unlink_scripthash_run_leftovers(&path)?;
        open_layout_rewrite_before_spend_delta(&path, meta_ver)?;
        let seqsigwit_dir = resolve_seqsigwit_dir(&layout)?;
        if layout.is_split() {
            refuse_cold_index_dirs(&path, &seqsigwit_dir)?;
        }
        let committed = committed_create_count(&header_txs)?;
        let txs = TxTable::open_seqsigwit(
            &path,
            &seqsigwit_dir,
            layout.open_opts(),
            Some(crate::tx_table::OpenedFromStore {
                committed,
                schema: meta_ver,
            }),
        )?;
        finish_spend_delta_adoption(&path, meta_ver, &confirmed, hole_cut)?;
        if layout.is_split() {
            write_seqsigwit_reloc(&path)?;
        }
        let cold_path = layout.is_split().then_some(seqsigwit_dir);
        let store = Self {
            headers: HeaderTable::open_with_scale(&path, layout.head_scale)?,
            txs,
            spenders: SpenderTable::open(&path)?,
            scripthash,
            confirmed,
            strong_tx: StrongTxTable::open_with_scale(&path, layout.head_scale)?,
            header_txs,
            height_fence: std::sync::RwLock::new(height_fence),
            mtp_ring: std::sync::RwLock::new(MtpRing::empty()),
            #[cfg(debug_assertions)]
            tip_txid_lookups: std::sync::atomic::AtomicU64::new(0),
            spend_snapshot: std::sync::atomic::AtomicU64::new(0),
            spend_annotate_from: std::sync::atomic::AtomicU64::new(0),
            spend_reorg_gen: std::sync::atomic::AtomicU64::new(0),
            spend_freeze_reorg_gen: std::sync::atomic::AtomicU64::new(0),
            utxo_view: crate::sync::atomic::AtomicU64::new(0),
            utxo_publish: std::sync::Mutex::new(()),
            spend_marker: std::sync::Mutex::new(()),
            spindle: Spindle::new(),
            datadir_bytes_cache: std::sync::Mutex::new(None),
            datadir_bytes_gen: std::sync::atomic::AtomicU64::new(0),
            path,
            cold_path,
            head_scale: layout.head_scale,
        };
        store.drop_confirmed_past_creates()?;
        store.rebuild_mtp_ring()?;
        Ok(store)
    }

    pub fn open_or_create(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_or_create_layout(StoreLayout::single(path.into()))
    }

    pub fn open_or_create_tiny(path: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_or_create_layout(StoreLayout::tiny(path.into()))
    }

    pub fn head_scale(&self) -> HeadScale {
        self.head_scale
    }

    pub fn open_or_create_layout(layout: StoreLayout) -> Result<Self, StoreError> {
        let dir = layout.dir.clone();
        // Before an incomplete creation is cleared: that clears the cold dir.
        crate::cold_owner::refuse_another_owner(&layout)?;
        if !dir.join("meta").exists() {
            if creation_has_chain(&layout) || has_guard_mark(&layout.dir)? {
                return Err(StoreError::Corrupt("store meta missing"));
            }
            if incomplete_creation_files(&layout)? {
                clear_incomplete_creation(&layout, "no meta")?;
            }
            return Self::create_layout(layout);
        }
        match Self::open_layout(layout.clone()) {
            Ok(store) => Ok(store),
            Err(err)
                if !creation_has_chain(&layout) && replaces_incomplete_first_creation(&err) =>
            {
                if has_guard_mark(&layout.dir)? {
                    return Err(err);
                }
                clear_incomplete_creation(&layout, &err.to_string())?;
                Self::create_layout(layout)
            }
            Err(err) => Err(err),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Cold store directory when the append-only files are split
    /// (`{datadir-cold}/store`).
    pub fn cold_path(&self) -> Option<&Path> {
        self.cold_path.as_deref()
    }

    /// Where IBD append-only files live. The cold store when split, otherwise
    /// [`Self::path`].
    pub fn cold_files_dir(&self) -> &Path {
        self.cold_path.as_deref().unwrap_or(&self.path)
    }

    /// Sum of regular file lengths under the hot store and, when split, the
    /// cold store. Used by `getblockchaininfo.size_on_disk`. A second call
    /// within [`DATADIR_BYTES_TTL`] returns the previous sum.
    pub fn datadir_bytes(&self) -> u64 {
        use std::sync::atomic::Ordering;
        let now = std::time::Instant::now();
        let (cached, gen) = {
            let slot = self
                .datadir_bytes_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (*slot, self.datadir_bytes_gen.load(Ordering::Acquire))
        };
        let (at, n) = cached_dir_bytes(cached, now, DATADIR_BYTES_TTL, || {
            let mut n = dir_file_bytes(&self.path);
            if let Some(cold) = &self.cold_path {
                n = n.saturating_add(dir_file_bytes(cold));
            }
            n
        });
        let mut slot = self
            .datadir_bytes_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        publish_dir_bytes_for_gen(
            &mut slot,
            gen,
            self.datadir_bytes_gen.load(Ordering::Acquire),
            at,
            n,
        )
    }

    /// Clear [`Self::datadir_bytes_cache`] and advance its generation so any
    /// overlapping directory walk started earlier will not repopulate it.
    pub fn invalidate_datadir_bytes_cache(&self) {
        let mut slot = self
            .datadir_bytes_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.datadir_bytes_gen
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        *slot = None;
    }

    pub fn tip_height(&self) -> Option<Height> {
        self.confirmed.tip_height()
    }

    #[doc(hidden)]
    pub fn fence(&self) -> std::sync::RwLockReadGuard<'_, HeightFence> {
        self.height_fence.read().unwrap_or_else(|e| e.into_inner())
    }

    #[doc(hidden)]
    pub fn fence_write(&self) -> std::sync::RwLockWriteGuard<'_, HeightFence> {
        self.height_fence.write().unwrap_or_else(|e| e.into_inner())
    }

    #[doc(hidden)]
    pub fn mtp_write(&self) -> std::sync::RwLockWriteGuard<'_, MtpRing> {
        self.mtp_ring.write().unwrap_or_else(|e| e.into_inner())
    }

    /// BIP113 times for `height` when it is the fence tip and the ring is warm.
    pub fn mtp_times_at(&self, height: Height) -> Option<(u8, [u32; 11])> {
        self.mtp_ring
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .window_at(height.0)
    }

    #[doc(hidden)]
    pub fn mtp_push(&self, height: u32, time: u32) {
        let pushed = self.mtp_write().try_push(height, time);
        if pushed {
            return;
        }
        let _ = self.rebuild_mtp_ring();
        let _ = self.mtp_write().try_push(height, time);
    }

    #[doc(hidden)]
    pub fn rebuild_mtp_ring(&self) -> Result<(), StoreError> {
        let Some(tip) = self.confirmed.tip_height() else {
            self.mtp_write().clear();
            return Ok(());
        };
        let start = tip.0.saturating_sub(10);
        let mut times = Vec::with_capacity((tip.0 - start + 1) as usize);
        for h in start..=tip.0 {
            let Some(fk) = self.confirmed.get(Height(h))? else {
                self.mtp_write().clear();
                return Ok(());
            };
            let rec = match self.headers.get(fk) {
                Ok(r) => r,
                Err(_) => {
                    self.mtp_write().clear();
                    return Ok(());
                }
            };
            times.push(rec.timestamp);
        }
        self.mtp_write().set_window(tip.0, &times);
        Ok(())
    }

    /// First fk whose `tx.head` row may sit in slot pages a power loss left
    /// with holes ([`crate::segmented_head::SegmentedTxHead::unsynced_first_fk`]).
    /// It never falls, so a value read before a head read bounds every
    /// segment that read probed.
    pub fn head_unsynced_first_fk(&self) -> u64 {
        self.txs.head_unsynced_first_fk()
    }

    /// Txids of `sorted` that `txid.body` holds at a connected fk at or
    /// above `from_fk` ([`Self::head_unsynced_first_fk`], read before the
    /// head read that missed them), each with that fk. After a power loss the head can miss a
    /// connected create there while its synced count still covers it; open
    /// does not see that. `stop` is polled before each chunk: a stopped scan
    /// is `Cancelled`, never a result.
    ///
    /// IO: a sequential `txid.body` read from `from_fk` to the last create:
    /// the open tail, plus the previous segment while its seal is in flight
    /// (up to about 54 M txids, 1.7 GiB, on mainnet). RAM: one 2 MiB chunk at
    /// a time. Only a reject path pays this.
    pub fn connected_in_unsynced_head(
        &self,
        from_fk: u64,
        sorted: &[[u8; 32]],
        stop: impl Fn() -> bool,
    ) -> Result<Vec<([u8; 32], Fk)>, StoreError> {
        debug_assert!(sorted.is_sorted(), "binary_search needs a sorted slice");
        let fence = self.height_fence_snapshot();
        let last = self.txs.count();
        let mut out = Vec::new();
        for (cur, end) in chunk_ranges(from_fk.max(1), last, READ_FKS) {
            if stop() {
                return Err(StoreError::Cancelled("tx.head unsynced scan"));
            }
            for (fk, txid) in (cur..=end).zip(self.txs.body_txid_range(cur, end)?) {
                if sorted.binary_search(&txid).is_ok() && fence.height_of(Fk(fk)).is_some() {
                    out.push((txid, Fk(fk)));
                }
            }
        }
        Ok(out)
    }

    /// Highest create_fk in a connected fence run (`0` if empty).
    pub fn fence_max_connected_fk(&self) -> u64 {
        self.fence().max_connected_fk()
    }

    /// Lowest connected height with any create_fk strictly greater than `floor`.
    pub fn fence_min_height_above_fk(&self, floor: u64) -> Option<u32> {
        self.fence().min_height_above_fk(floor)
    }

    /// Clone of the RAM fence (leftover TipOnly / in-flight prune with drain).
    pub fn height_fence_snapshot(&self) -> crate::height_fence::HeightFence {
        self.fence().clone()
    }

    /// Run count only (sizes tick — no Vec clone).
    pub fn height_fence_run_count(&self) -> usize {
        self.fence().len()
    }

    /// Highest height whose Class A run is on the RAM fence (`None` if empty).
    ///
    /// Max height on the fence. In-flight prune requires this span **and**
    /// drain-fk (`Query::head_drain_fk`).
    pub fn fence_tip_height(&self) -> Option<u32> {
        self.fence().max_height()
    }

    /// Connected create height from the RAM fence (`None` = unconnected / hole).
    pub fn tx_height_get(&self, tx_fk: Fk) -> Result<Option<u32>, StoreError> {
        if tx_fk.is_null() {
            return Err(StoreError::InvalidFk);
        }
        Ok(self.fence().height_of(tx_fk))
    }

    /// The row the chain holds for the tx an input of a block at
    /// `spend_height` names by `fk`: `fk` itself, or the row of the same txid
    /// when the block that creates it was stored again after the input was.
    /// Rows above `spend_height` do not count. `None` when no row is left.
    pub fn connected_row(&self, fk: Fk, spend_height: u32) -> Result<Option<Fk>, StoreError> {
        if self.tx_height_get(fk)?.is_some_and(|h| h <= spend_height) {
            return Ok(Some(fk));
        }
        let txid = self.txs.body_txid(fk)?;
        let row = self.get_fk_by_txid_tip_height_at(&txid, Some(spend_height))?;
        Ok(row.map(|(fk, _)| fk))
    }

    /// Rebuild the fence from `confirmed[]` + `header_txs` (open / tests).
    pub fn rebuild_height_fence(&self) -> Result<(), StoreError> {
        let f = HeightFence::from_confirmed(&self.confirmed, &self.header_txs)?;
        *self.fence_write() = f;
        self.rebuild_mtp_ring()
    }

    /// Append this height’s Class A run to the live fence.
    ///
    /// Confirm calls this **before** `confirmed.set_many` so a missing range
    /// cannot leave tip ahead of `height_of`. Missing or empty `header_txs` is
    /// **Corrupt** — a silent `Ok` leaves `height_of` None for that block’s
    /// creates and TipOnly leftover misses (restart rebuild from disk then heals).
    pub fn height_fence_extend(&self, height: Height, header_fk: Fk) -> Result<(), StoreError> {
        let Some((first, n)) = self.header_txs.get_range(header_fk)? else {
            return Err(StoreError::Corrupt(
                "height fence: header_txs range missing",
            ));
        };
        if n == 0 {
            return Err(StoreError::Corrupt("height fence: header_txs range empty"));
        }
        if first.is_null() {
            return Err(StoreError::Corrupt("height fence: header_txs range empty"));
        }
        let time = self.headers.get(header_fk).ok().map(|r| r.timestamp);
        self.fence_write().extend(height.0, first, n);
        match time {
            Some(t) => self.mtp_push(height.0, t),
            None => self.mtp_write().clear(),
        }
        Ok(())
    }

    /// After tip shrink: drop the disconnected height’s run.
    pub fn height_fence_pop_tip(&self, height: Height) {
        // Bump before the run leaves. A scan that samples the generation
        // must see a disconnect even if it catches the fence mid-pop.
        self.spend_reorg_gen
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.fence_write().pop_height(height.0);
        let _ = self.rebuild_mtp_ring();
    }

    /// Header write gate: unique by full hash; reject false `prev_fk` edges.
    /// See [`HeaderTable::ensure`].
    pub fn put_header(&self, rec: &HeaderRecord) -> Result<Fk, StoreError> {
        self.headers.ensure(rec)
    }

    /// Batch [`Self::put_header`] (one body write + chunked `header.head` insert),
    /// each parent named by hash. See [`HeaderTable::ensure_chain`].
    pub fn put_headers(
        &self,
        recs: &[HeaderRecord],
        prevs: &[[u8; 32]],
    ) -> Result<Vec<Fk>, StoreError> {
        self.headers.ensure_chain(recs, prevs)
    }

    pub fn get_header(&self, fk: Fk) -> Result<HeaderRecord, StoreError> {
        self.headers.get(fk)
    }

    pub fn get_header_by_hash(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(Fk, HeaderRecord)>, StoreError> {
        self.headers.get_by_hash(hash)
    }

    /// Total Class A header rows (confirmed + unconfirmed archive path).
    pub fn header_count(&self) -> u64 {
        self.headers.count()
    }

    /// Headers that currently have a Class A body association.
    pub fn archived_block_count(&self) -> Result<u64, StoreError> {
        self.header_txs.count_bodies()
    }

    /// Flush header + body-association tables only (cheaper than full store flush).
    ///
    /// Used by the IBD archive writer so Class A survives unclean restarts without
    /// fsyncing every mega-batch of txs/ins/outs.
    ///
    pub fn flush_header_archive(&self) -> Result<(), StoreError> {
        // A durable body association must name durable creates.
        let creates = self.txs.sync_class_a_data()?;
        let headers = self.headers.flush()?;
        let _write = self.header_txs.write_guard();
        flush_class_c_appended(
            &creates,
            &headers,
            &[&self.header_txs.first, &self.header_txs.count],
        )?;
        Ok(())
    }

    /// Store header ranges that name appended creates.
    ///
    /// Class A first: an fd-only pair is durable when its put returns, so
    /// the creates it names are synced before it. A RAM-tier pair reaches
    /// disk only at a barrier, which syncs Class A first itself.
    pub fn put_header_ranges(
        &self,
        write: &crate::array_table::ClassCWrite,
        items: &[(Fk, Fk, u32)],
    ) -> Result<(), StoreError> {
        if !items.is_empty() && self.header_txs.fd_pair() {
            self.txs.sync_class_a_data()?;
        }
        self.header_txs.put_ranges_batch(write, items)
    }

    /// Meta by fk: the same packed decode as [`Self::get_tx_meta_and_outputs`]
    /// with the outs dropped, so a reader that needs both takes the latter once.
    pub fn get_tx(&self, fk: Fk) -> Result<TxRecord, StoreError> {
        self.txs.get(fk)
    }

    /// Full Class A body by fk: zip `txout` + `seqsigwit`.
    pub fn get_tx_full(
        &self,
        fk: Fk,
    ) -> Result<(TxRecord, Vec<InputRecord>, Vec<OutputRecord>), StoreError> {
        self.txs.get_full(fk)
    }

    /// Contiguous `first..=last` Class A bodies: one txout span + one seqsigwit span.
    pub fn get_tx_full_span(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<crate::tx_table::PackedTx>, StoreError> {
        self.txs.get_full_span(first, last)
    }

    /// Unspent outputs of creates `first..=last` at `tip`, one create at a time.
    ///
    /// Each create is visited once its txout and txid bytes are in hand, then
    /// those bytes are dropped. `tip` `None` counts no spender. This does not
    /// read `seqsigwit.body`.
    pub fn for_each_live_create_at<F>(
        &self,
        first: u64,
        last: u64,
        tip: Option<u32>,
        visit: F,
    ) -> Result<(), StoreError>
    where
        F: FnMut(crate::tx_table::SpanCreate) -> Result<(), StoreError>,
    {
        crate::txoutset_scan::run(self, first, last, tip, None, visit)
    }

    /// Like [`Self::for_each_live_create_at`], stopping with
    /// [`StoreError::Cancelled`] when `cancel` is set. The HTTP scan uses
    /// this so a disconnected client stops holding its store permit.
    #[doc(hidden)]
    pub fn for_each_live_create_at_cancellable<F>(
        &self,
        first: u64,
        last: u64,
        tip: Option<u32>,
        cancel: &std::sync::atomic::AtomicBool,
        visit: F,
    ) -> Result<(), StoreError>
    where
        F: FnMut(crate::tx_table::SpanCreate) -> Result<(), StoreError>,
    {
        crate::txoutset_scan::run(self, first, last, tip, Some(cancel), visit)
    }

    pub(crate) fn live_vouts_at(
        &self,
        first: u64,
        slots: &[Vec<(bool, Fk)>],
        tip: Option<u32>,
    ) -> Result<Vec<Vec<u32>>, StoreError> {
        let strong = self.sole_strong_at(slots, tip)?;
        let mut at = 0usize;
        let out = live_rows(self, first, slots, &mut at, &strong, tip)?;
        if at != strong.len() {
            return Err(StoreError::Corrupt("sole spender count"));
        }
        Ok(out)
    }

    /// One strong-bit sample for every create that is not deferred.
    ///
    /// `None` means the create has a multi-spender output. Resolving that
    /// can read `spent.ovf`, so the caller does it outside the scan session.
    /// Sole spenders on a deferred create are not part of this sample.
    pub(crate) fn live_vouts_sole_at(
        &self,
        first: u64,
        slots: &[Vec<(bool, Fk)>],
        tip: Option<u32>,
    ) -> Result<Vec<Option<Vec<u32>>>, StoreError> {
        let strong = self.strong_confirmed(&sole_fks_live(slots), tip)?;
        let mut at = 0usize;
        let mut out = Vec::with_capacity(slots.len());
        for (ci, group) in slots.iter().enumerate() {
            out.push(sole_vouts(
                self,
                Fk(first + ci as u64),
                group,
                &mut at,
                &strong,
                tip,
            )?);
        }
        if at != strong.len() {
            return Err(StoreError::Corrupt("sole spender count"));
        }
        Ok(out)
    }

    fn sole_strong_at(
        &self,
        slots: &[Vec<(bool, Fk)>],
        tip: Option<u32>,
    ) -> Result<Vec<bool>, StoreError> {
        let mut fks = Vec::new();
        for group in slots {
            for &(multi, field) in group {
                if multi || field.is_null() {
                    continue;
                }
                fks.push(field);
            }
        }
        self.strong_confirmed(&fks, tip)
    }

    fn strong_confirmed(&self, fks: &[Fk], tip: Option<u32>) -> Result<Vec<bool>, StoreError> {
        let Some(limit) = tip else {
            return Ok(vec![false; fks.len()]);
        };
        let mut bits = self.strong_tx.strong_bits(fks)?;
        // Snapshot the runs and release the read guard before the sort and
        // walk. They are CPU work, and a reorg must not wait on them; a
        // reorg during the chunk is caught by the scan's generation check.
        let runs = {
            let fence = self.fence();
            std::sync::Arc::clone(&fence.runs)
        };
        keep_confirmed(&runs, fks, limit, &mut bits);
        Ok(bits)
    }

    fn slot_spent(
        &self,
        create: Fk,
        vout: u32,
        slot: (bool, Fk),
        at: &mut usize,
        strong: &[bool],
        tip: Option<u32>,
    ) -> Result<bool, StoreError> {
        let (multi, field) = slot;
        if field.is_null() {
            return Ok(false);
        }
        if multi {
            return self.has_confirmed_strong_spender_create_at(create, vout, None, tip);
        }
        let spent = *strong
            .get(*at)
            .ok_or(StoreError::Corrupt("sole spender count"))?;
        *at += 1;
        Ok(spent)
    }

    /// Meta + every output of one create (no input materialization).
    pub fn get_tx_meta_and_outputs(
        &self,
        fk: Fk,
    ) -> Result<(TxRecord, Vec<OutputRecord>), StoreError> {
        self.txs.get_meta_and_outputs(fk)
    }

    /// Parent-prevout hot path: the outputs at `vouts` of one create, one
    /// body read, only those outputs decoded ([`TxTable::get_outputs_at`]).
    pub fn get_tx_outputs_at(
        &self,
        fk: Fk,
        vouts: &[u32],
    ) -> Result<Vec<(u32, OutputRecord)>, StoreError> {
        self.txs.get_outputs_at(fk, vouts)
    }

    /// Page-grouped `txid.body` identity for scattered create fks.
    pub fn txids_get_many(&self, fks: &[Fk]) -> Result<Vec<Option<[u8; 32]>>, StoreError> {
        self.txs.txid_sidefile().get_many(fks)
    }

    /// Class A `script_hash` values for create_fks `first..=last` (coalesced span).
    pub fn for_each_create_script_hashes_in_fk_span(
        &self,
        first: u64,
        last: u64,
        f: impl FnMut(Fk, [u8; 32]) -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        self.txs.for_each_script_hashes_in_fk_span(first, last, f)
    }

    /// Output value sum per create for create_fks `first..=last` (coalesced span).
    pub fn output_value_sums_in_fk_span(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<u64>, StoreError> {
        self.txs.output_value_sums_in_fk_span(
            first,
            last,
            crate::tx_table::SCRIPT_HASH_COLLECT_SPAN,
        )
    }

    /// Load: meta + input prevouts only (no script/output allocation).
    pub fn get_tx_meta_and_prevouts(
        &self,
        fk: Fk,
    ) -> Result<(TxRecord, Vec<(Fk, u32)>), StoreError> {
        self.txs.get_meta_and_prevouts(fk)
    }

    /// Consecutive `txstat.body` rows `first..=last` for one header. All-zero → `None`.
    pub fn txstat_range(
        &self,
        header_fk: Fk,
        first: u64,
        last: u64,
    ) -> Result<Vec<Option<crate::TxStatRow>>, StoreError> {
        let blob = self.txs.txstat.header_blob_or_empty(header_fk)?;
        self.txs.txstat.get_range(first, last, Some(&blob))
    }

    /// `n_in` from `input.loc`, or `None` when that create is unstamped.
    pub fn input_n_in(&self, fk: Fk) -> Result<Option<u32>, StoreError> {
        self.txs.input.n_in(fk)
    }

    /// Parent edges in vin order, or `None` when `input.loc` is unstamped.
    pub fn input_edges(&self, fk: Fk) -> Result<Option<Vec<crate::input::InputEdge>>, StoreError> {
        self.txs.input.edges(fk)
    }

    /// Parent edges for contiguous creates `first..=last` (1-based ids).
    ///
    /// One locator read and one `input.body` read. `None` is an unstamped create.
    pub fn input_edges_span(
        &self,
        first: u64,
        last: u64,
    ) -> Result<Vec<Option<Vec<crate::input::InputEdge>>>, StoreError> {
        #[cfg(debug_assertions)]
        self.txs
            .input_edge_spans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.txs.input.edges_span(first, last)
    }

    /// Sample-and-reset [`Self::input_edges_span`] reads. Debug builds only.
    #[cfg(debug_assertions)]
    pub fn sample_reset_input_edge_spans(&self) -> u64 {
        self.txs
            .input_edge_spans
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// Copy parent edges onto seqsigwit records that do not store them.
    pub fn stamp_input_prevouts(
        &self,
        fk: Fk,
        ins: &mut [crate::tx_table::InputRecord],
    ) -> Result<(), StoreError> {
        self.txs.stamp_seqsigwit_prevouts(fk, ins)
    }

    pub fn write_txstat_row(&self, fk: Fk, row: &crate::TxStatRow) -> Result<(), StoreError> {
        self.txs.stamp_txstat(|t| t.write_row(fk, row))
    }

    /// Stamp a confirmed block's `txstat` cells and that header's overflow blob.
    pub fn write_txstat_block(
        &self,
        header_fk: Fk,
        first_fk: u64,
        rows: &[crate::TxStatRow],
    ) -> Result<(), StoreError> {
        self.txs
            .stamp_txstat(|t| t.write_block_rows(header_fk, first_fk, rows))
    }

    /// One `txstat.body` row, or `None` if unstamped (all-zero). Loads overflow if needed.
    pub fn txstat_row(&self, fk: Fk) -> Result<Option<crate::TxStatRow>, StoreError> {
        let cell = self.txs.txstat.get_cell(fk)?;
        match crate::txstat::parse_cell(cell)? {
            crate::txstat::CellParse::Unstamped => Ok(None),
            crate::txstat::CellParse::Complete(row) => Ok(Some(row)),
            // The tail is found through the create's confirmed block. A
            // create a spend commit or scripthash mark keeps has none until
            // its block lands: it reads as unstamped.
            crate::txstat::CellParse::NeedTail => {
                let Some(h) = self.tx_height_get(fk)? else {
                    return Ok(None);
                };
                let Some(hfk) = self.confirmed.get(Height(h))? else {
                    return Ok(None);
                };
                let Some((first, _)) = self.header_txs.get_range(hfk)? else {
                    return Ok(None);
                };
                let blob = self.txs.txstat.header_blob_or_empty(hfk)?;
                self.txs.txstat.get_row_merged(fk, first.0, &blob)
            }
        }
    }

    /// Absolute body `(offset, len)` for `fk` (for cache idx cache).
    pub fn tx_body_range(&self, fk: Fk) -> Result<(u64, u64), StoreError> {
        self.txs.body_range(fk)
    }

    /// Absolute `spent.body` `(offset, len)` for `fk` (annotate / unspent).
    pub fn tx_spent_range(&self, fk: Fk) -> Result<(u64, u64), StoreError> {
        self.txs.spent_range(fk)
    }

    /// Absolute `seqsigwit.body` `(offset, len)` for `fk`.
    pub fn tx_seqsigwit_range(&self, fk: Fk) -> Result<(u64, u64), StoreError> {
        self.txs.seqsigwit_range(fk)
    }

    pub fn prune_seqsigwit_mode(&self) -> bool {
        self.txs.prune_seqsigwit_mode()
    }

    pub fn set_prune_seqsigwit_mode(&self, on: bool) {
        self.txs.set_prune_seqsigwit_mode(on);
    }

    /// Main datadir is rotating media (`--datadir-hdd`). Default off.
    pub fn datadir_hdd(&self) -> bool {
        self.txs.datadir_hdd()
    }

    pub fn set_datadir_hdd(&self, on: bool) {
        self.txs.set_datadir_hdd(on);
    }

    /// Block lookup and load while this guard is alive, when `--datadir-hdd` is set.
    /// Flag off returns a guard that does not take the lock.
    pub fn spindle_hold(&self) -> SpindleHold<'_> {
        if !self.datadir_hdd() {
            return SpindleHold { spindle: None };
        }
        {
            let mut held = self.spindle.held.lock().unwrap_or_else(|p| p.into_inner());
            while *held {
                held = self
                    .spindle
                    .cv
                    .wait(held)
                    .unwrap_or_else(|p| p.into_inner());
            }
            *held = true;
        }
        SpindleHold {
            spindle: Some(&self.spindle),
        }
    }

    /// Wait until the write thread drops [`Self::spindle_hold`]. No-op when the flag is off.
    /// The write thread must not call this.
    pub fn spindle_wait(&self) {
        if !self.datadir_hdd() {
            return;
        }
        let mut held = self.spindle.held.lock().unwrap_or_else(|p| p.into_inner());
        while *held {
            held = self
                .spindle
                .cv
                .wait(held)
                .unwrap_or_else(|p| p.into_inner());
        }
    }

    pub fn clear_durable_seqsigwit(&self) -> Result<(), StoreError> {
        self.txs.clear_durable_seqsigwit()
    }

    /// Append packed full-tx Class A rows (preferred archive path).
    pub fn put_tx_full_batch_indexed(
        &self,
        items: &[(TxRecord, Vec<InputRecord>, Vec<OutputRecord>)],
        index: bool,
    ) -> Result<Vec<Fk>, StoreError> {
        self.txs.put_full_batch_indexed(items, index)
    }

    /// Append Class A rows from shared pin Arc + inputs (no outs reclone).
    ///
    /// `pin` is `(TxRecord, outs)`.
    pub fn put_tx_full_batch_from_pins<P: crate::tx_table::PackedCreate>(
        &self,
        items: &[(P, Vec<crate::InputRecord>)],
        index: bool,
    ) -> Result<(Vec<Fk>, Vec<crate::create_loc::CreateLocPair>), StoreError> {
        self.txs.put_full_batch_from_pins(items, index)
    }

    #[allow(clippy::too_many_arguments)] // same wave as append_stems_one_wave
    /// Class A append. `input_edges[i]` is one [`crate::InputEdge`] per vin.
    /// `encode_in` writes `seqsigwit` for that row.
    pub fn put_tx_pins_encoded<P: crate::tx_table::PackedCreate>(
        &self,
        pins: &[&P],
        index: bool,
        txstat: &[crate::txstat::TxStatRow],
        header_ranges: &[(Fk, Fk, u32)],
        input_edges: &[Vec<crate::input::InputEdge>],
        est_seqsigwit: usize,
        encode_in: impl FnMut(usize, &mut Vec<u8>),
    ) -> Result<(Vec<Fk>, Vec<crate::create_loc::CreateLocPair>), StoreError> {
        self.txs.put_pins_encoded(
            pins,
            index,
            txstat,
            header_ranges,
            input_edges,
            est_seqsigwit,
            encode_in,
        )
    }

    pub fn get_tx_by_txid(&self, txid: &[u8; 32]) -> Result<Option<(Fk, TxRecord)>, StoreError> {
        self.txs.get_by_txid(txid)
    }

    pub fn get_txstat(&self, fk: Fk) -> Result<Option<crate::TxStatRow>, StoreError> {
        self.txstat_row(fk)
    }

    /// Annotate create outpoint as spent by `spending_tx_fk` at `spending_vin`.
    pub fn put_spend_create(
        &self,
        create_tx_fk: Fk,
        out_index: u32,
        spending_tx_fk: Fk,
        spending_vin: u32,
    ) -> Result<(), StoreError> {
        point_table::put_spend_on_create(
            &self.txs,
            &self.spenders,
            create_tx_fk,
            out_index,
            spending_tx_fk,
            spending_vin,
        )
    }

    /// Resolve `out_txid` via `tx.head`, then [`Self::put_spend_create`].
    pub fn put_spend(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
        spending_tx_fk: Fk,
        spending_vin: u32,
    ) -> Result<Fk, StoreError> {
        let create_fk = if let Some(fk) = self.txs.queued_pending_fk(out_txid) {
            fk
        } else {
            self.txs
                .probe_body_match_fk(out_txid)?
                .ok_or(StoreError::NotFound)?
        };
        self.put_spend_create(create_fk, out_index, spending_tx_fk, spending_vin)?;
        Ok(spending_tx_fk)
    }

    /// Bulk annotate by out_txid (resolves each create via `tx.head`).
    pub fn put_spend_batch(
        &self,
        edges: &[([u8; 32], u32, Fk, u32)],
    ) -> Result<Vec<Fk>, StoreError> {
        let mut out = Vec::with_capacity(edges.len());
        for &(txid, vout, spend_fk, vin) in edges {
            self.put_spend(&txid, vout, spend_fk, vin)?;
            out.push(spend_fk);
        }
        Ok(out)
    }

    /// Bulk create heights from the RAM fence (confirm write / BIP68).
    pub fn tx_height_get_batch(&self, fks: &[Fk]) -> Result<Vec<Option<u32>>, StoreError> {
        Ok(self.fence().get_batch(fks))
    }

    /// Coinbase Class A fk for each confirmed height (or `None` if tip/header missing).
    ///
    /// Uses only Class C dense tables (`confirmed` + `header_txs_first`) — **no**
    /// `tx.body`. Used by confirm write `create_h` to detect coinbase without
    /// decoding create inputs.
    pub fn coinbase_fk_at_heights(&self, heights: &[u32]) -> Result<crate::U32Map<Fk>, StoreError> {
        use rbitcoin_primitives::Height;
        if heights.is_empty() {
            return Ok(crate::U32Map::default());
        }
        let mut uniq: Vec<u32> = heights.to_vec();
        uniq.sort_unstable();
        uniq.dedup();
        let hs: Vec<Height> = uniq.iter().map(|&h| Height(h)).collect();
        let headers = self.confirmed.get_many(&hs)?;
        let mut out = crate::U32Map::with_capacity_and_hasher(uniq.len(), Default::default());
        for (i, &h) in uniq.iter().enumerate() {
            let Some(hfk) = headers[i] else {
                continue;
            };
            if let Some((first, _)) = self.header_txs.get_range(hfk)? {
                out.insert(h, first);
            }
        }
        Ok(out)
    }

    /// Annotate spends using absolute 8-byte spender-meta offsets (pin layout).
    ///
    /// Tuple: `(abs_off, create_tx_fk, vout, spending_tx_fk, spending_vin)`.
    /// One read of the current slot, then a page-log insert. A slot past the
    /// published body is cold and is not written. Multi-list nodes go to
    /// `spent.ovf` while the slot is decided. Returns those cold edges.
    pub fn put_spend_batch_by_abs_meta(
        &self,
        abs_edges: &[(u64, Fk, u32, Fk, u32)],
    ) -> Result<Vec<(Fk, u32, Fk, u32)>, StoreError> {
        self.txs
            .put_spend_batch_by_abs_meta(&self.spenders, abs_edges)
    }

    /// Record already-encoded spend slots in the open directory.
    #[doc(hidden)]
    pub fn note_open_spend_slots(
        &self,
        slots: &[(u64, [u8; crate::tx_table::OutputRecord::SPENT_SLOT_LEN])],
    ) -> Result<(), StoreError> {
        self.txs.note_spend_slots(slots)
    }

    /// Resolve txid → Class A fk without full body decode (head probe + body txid).
    ///
    /// **`TipThenAny`:** RPC / reconstruct (connected if present, else newest).
    pub fn get_fk_by_txid(&self, txid: &[u8; 32]) -> Result<Option<Fk>, StoreError> {
        Ok(self
            .get_fk_by_txid_batch_mode(std::slice::from_ref(txid), TxidResolveMode::TipThenAny)?
            .into_iter()
            .next()
            .and_then(|(_, hit)| hit.map(|(fk, _)| fk)))
    }

    /// Sample-and-reset [`Self::tip_txid_lookups`].
    #[cfg(debug_assertions)]
    pub fn sample_reset_tip_txid_lookups(&self) -> u64 {
        self.tip_txid_lookups
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    /// Confirm / consensus: connected instance only.
    pub fn get_fk_by_txid_tip(&self, txid: &[u8; 32]) -> Result<Option<Fk>, StoreError> {
        Ok(self.get_fk_by_txid_tip_height(txid)?.map(|(fk, _)| fk))
    }

    /// The newest connected instance and its fence height. Skips older head
    /// segments after a verified match. Reads identity without decoding the body.
    pub fn get_fk_by_txid_tip_height(
        &self,
        txid: &[u8; 32],
    ) -> Result<Option<(Fk, u32)>, StoreError> {
        self.get_fk_by_txid_tip_height_at(txid, None)
    }

    /// Like [`Self::get_fk_by_txid_tip_height`], ignoring fence entries above
    /// `max_height` so a duplicate extending the fence before tip publication
    /// cannot hide an older live instance.
    pub fn get_fk_by_txid_tip_height_at(
        &self,
        txid: &[u8; 32],
        max_height: Option<u32>,
    ) -> Result<Option<(Fk, u32)>, StoreError> {
        #[cfg(debug_assertions)]
        self.tip_txid_lookups
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let connected = |matches: &[Fk], next| {
            let fence = self.fence();
            matches.iter().copied().chain(next).find_map(|fk| {
                let h = fence.height_of(fk)?;
                max_height.is_none_or(|max| h <= max).then_some((fk, h))
            })
        };
        let mut unconnected = Vec::new();
        let mixed = self.txs.secret.mix_txid(txid);
        let hit = self.txs.head.find_candidate(&mixed, |fk| {
            if self.txs.body_txid(fk)? != *txid {
                return Ok(None);
            }
            let hit = connected(&unconnected, Some(fk));
            if hit.is_none() {
                unconnected.push(fk);
            }
            Ok(hit)
        })?;
        // A newer exact match may have connected while an older probe was in IO.
        Ok(hit.or_else(|| {
            if unconnected.is_empty() {
                None
            } else {
                connected(&unconnected, None)
            }
        }))
    }

    /// Like [`Self::get_fk_by_txid_tip_height_at`], returning the oldest
    /// connected match at or below `max_height` (used by descending BIP30
    /// cursor resolution so a duplicate-coinbase walk always terminates).
    pub fn get_fk_by_txid_oldest_height_at(
        &self,
        txid: &[u8; 32],
        max_height: Option<u32>,
    ) -> Result<Option<(Fk, u32)>, StoreError> {
        #[cfg(debug_assertions)]
        self.tip_txid_lookups
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut best: Option<(Fk, u32)> = None;
        let mixed = self.txs.secret.mix_txid(txid);
        let _: Option<()> = self.txs.head.find_candidate(&mixed, |fk| {
            if self.txs.body_txid(fk)? != *txid {
                return Ok(None);
            }
            if let Some(h) = self.fence().height_of(fk) {
                if max_height.is_none_or(|max| h <= max) && best.is_none_or(|(b, _)| fk.0 < b.0) {
                    best = Some((fk, h));
                }
            }
            Ok(None)
        })?;
        Ok(best)
    }

    /// Batch head resolve for plan stamp: txid → (fk, body_range).
    ///
    /// Confirm uses **`TipOnly`**: unconnected first-hits are dropped; a connected
    /// sibling in an older segment still wins.
    pub fn get_fk_by_txid_batch(
        &self,
        txids: &[[u8; 32]],
    ) -> Result<Vec<crate::tx_table::TxidFkRange>, StoreError> {
        self.get_fk_by_txid_batch_mode(txids, TxidResolveMode::TipOnly)
    }

    /// Batch resolve with explicit mode (RPC may use [`TxidResolveMode::TipThenAny`]).
    ///
    /// Uses the same open-then-sealed machine as [`TxTable::get_fk_by_txid_batch`]:
    /// an unconnected hit does **not** skip older segments, and every
    /// body_txid match in a segment is considered so a connected sibling wins.
    pub fn get_fk_by_txid_batch_mode(
        &self,
        txids: &[[u8; 32]],
        mode: TxidResolveMode,
    ) -> Result<Vec<crate::tx_table::TxidFkRange>, StoreError> {
        self.resolve_txid_batch(txids, mode, &|| false)
    }

    /// [`Self::get_fk_by_txid_batch`] that asks `cancelled` before each sealed
    /// segment and each identity shot. One open probe, one sealed walk, one
    /// `create.loc` batch. A confirm lookup wave is up to 64k cold reads; a
    /// stop now waits for one segment rather than the wave.
    pub fn get_fk_by_txid_batch_cancellable(
        &self,
        txids: &[[u8; 32]],
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Vec<crate::tx_table::TxidFkRange>, StoreError> {
        self.resolve_txid_batch(txids, TxidResolveMode::TipOnly, cancelled)
    }

    fn resolve_txid_batch(
        &self,
        txids: &[[u8; 32]],
        mode: TxidResolveMode,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Vec<crate::tx_table::TxidFkRange>, StoreError> {
        // Snapshot: leftover IO is 0.4–2s. Holding the fence read lock blocks
        // `height_fence_extend`. Confirm extends before `set_many`, so tip
        // cannot publish while this clone is in flight. Clone is Arc (COW on
        // the next extend if this snapshot is still live).
        let t_fence = std::time::Instant::now();
        let fence = self.fence().clone();
        crate::head_resolve_stats::add_probe(t_fence.elapsed().as_nanos() as u64);
        let tip_only = matches!(mode, TxidResolveMode::TipOnly);
        if cancelled() {
            return Err(StoreError::Cancelled("txid batch"));
        }
        crate::head_resolve_denserels::resolve_fk_and_range_batch_cancellable(
            &self.txs,
            txids,
            Some(&fence),
            tip_only,
            cancelled,
        )
    }

    /// Failure-time hop dump for the leftover miss txid (load leftover only).
    ///
    /// Lookup / BQ-ahead TipOnly misses must not call this — those are routine.
    pub fn diagnose_leftover_probe(&self, txid: &[u8; 32]) {
        crate::head_resolve_denserels::diagnose_and_note_leftover_probe(&self.txs, txid);
    }

    /// Sparse outs by known `txout` ranges (prep; skips loc).
    ///
    /// See [`TxTable::get_outs_by_range_batch`].
    pub fn get_outs_by_range_batch(
        &self,
        items: &[crate::tx_table::OutsByRangeJob],
    ) -> Result<crate::tx_table::OutsByRangeOut, StoreError> {
        self.txs.get_outs_by_range_batch(items)
    }

    /// Bulk Class A `create.loc` pairs (txout range + spent range + `n_out`).
    ///
    /// Dual-need callers must use this once. [`Self::tx_body_range_batch`] and
    /// [`Self::tx_spent_range_batch`] are thin wrappers for single-stem paths.
    pub fn tx_create_loc_range_batch(
        &self,
        fks: &[Fk],
    ) -> Result<Vec<Option<crate::create_loc::CreateLocPair>>, StoreError> {
        self.txs.create_loc_range_batch(fks)
    }

    /// Durable `create.loc` row count (not `tx.body` HWM).
    pub fn tx_create_loc_count(&self) -> u64 {
        self.txs.create_loc_count()
    }

    pub fn tx_body_range_batch(&self, fks: &[Fk]) -> Result<Vec<Option<(u64, u64)>>, StoreError> {
        Ok(self
            .tx_create_loc_range_batch(fks)?
            .into_iter()
            .map(|p| p.map(|x| x.txout))
            .collect())
    }

    pub fn tx_spent_range_batch(&self, fks: &[Fk]) -> Result<Vec<Option<(u64, u64)>>, StoreError> {
        Ok(self
            .tx_create_loc_range_batch(fks)?
            .into_iter()
            .map(|p| p.map(|x| x.spent))
            .collect())
    }

    /// Completion-driven loc→body io_uring pipeline (confirm load / prep).
    ///
    /// Jobs with pre-known `range` skip loc fill when `n_out` is already set.
    /// See [`crate::run_idx_body_pipeline`].
    pub fn idx_body_pipeline(
        &self,
        jobs: &mut [crate::IdxBodyJob],
        mode: crate::IdxBodyMode,
    ) -> Result<(), StoreError> {
        self.txs.fill_txout_job_ranges(jobs)?;
        crate::run_idx_body_pipeline(&self.txs.body, jobs, mode, self.datadir_hdd()).map(|_| ())
    }

    pub fn idx_seqsigwit_pipeline(
        &self,
        jobs: &mut [crate::IdxBodyJob],
        mode: crate::IdxBodyMode,
    ) -> Result<(), StoreError> {
        self.txs.fill_seqsigwit_job_ranges(jobs)?;
        crate::run_idx_body_pipeline(&self.txs.seqsigwit, jobs, mode, self.datadir_hdd())
            .map(|_| ())
    }

    /// Bulk 8-byte spender meta at absolute `spent.body` offsets.
    ///
    /// Backend from global `RBITCOIN_IO` (see [`crate::spend_meta_backend`]).
    pub fn get_spender_meta_at_abs_batch(
        &self,
        abs_offs: &[u64],
    ) -> Result<Vec<Option<crate::tx_table::SpenderSlot>>, StoreError> {
        self.txs.get_spender_meta_at_abs_batch(abs_offs)
    }

    /// Explicit-backend bulk meta (tests / timed structural path).
    pub fn get_spender_meta_at_abs_batch_backend(
        &self,
        abs_offs: &[u64],
        backend: crate::io_backend::ReadIoBackend,
    ) -> Result<crate::tx_table::SpendMetaRead, StoreError> {
        self.txs
            .get_spender_meta_at_abs_batch_backend(abs_offs, backend)
    }

    /// Directory annotate with structural-known meta.
    ///
    /// `abs_edges`: `(abs_off, create_tx_fk, vout, spending_tx_fk, spending_vin)`.
    /// `known`: parallel `(field, flags, vin)` from structural spentness.
    /// A published slot is inserted into the spend directory. This does not
    /// read or write a `spent.body` page.
    pub fn put_spend_batch_by_abs_meta_known(
        &self,
        abs_edges: &[(u64, Fk, u32, Fk, u32)],
        known: &[(Fk, u8, u32)],
    ) -> Result<Vec<(Fk, u32, Fk, u32)>, StoreError> {
        self.txs
            .put_spend_batch_by_abs_meta_known(&self.spenders, abs_edges, known)
    }

    /// Spentness by create fk (no `tx.head`). Prefer known body range when available.
    ///
    /// Sole spender: Class C strong on the spender fk. Multi-list is rare in IBD
    /// (would touch `spent.ovf`).
    pub fn has_confirmed_strong_spender_create(
        &self,
        create_tx_fk: Fk,
        out_index: u32,
        body_range: Option<(u64, u64)>,
    ) -> Result<bool, StoreError> {
        let tip = self.confirmed.tip_height().map(|t| t.0);
        self.has_confirmed_strong_spender_create_at(create_tx_fk, out_index, body_range, tip)
    }

    /// Like [`Self::has_confirmed_strong_spender_create`] with a caller-cached tip.
    pub fn has_confirmed_strong_spender_create_at(
        &self,
        create_tx_fk: Fk,
        out_index: u32,
        body_range: Option<(u64, u64)>,
        tip: Option<u32>,
    ) -> Result<bool, StoreError> {
        let (multi, field, _vin) = match body_range {
            Some((off, len)) => self.txs.get_output_spender_meta_at(off, len, out_index)?,
            None => self.txs.get_output_spender_meta(create_tx_fk, out_index)?,
        };
        if field.is_null() {
            return Ok(false);
        }
        if !multi {
            return self.is_confirmed_strong_at(field, tip);
        }
        let mut found = false;
        point_table::for_each_spender_create(
            &self.txs,
            &self.spenders,
            create_tx_fk,
            out_index,
            |spending_tx_fk, _vin| {
                if self.is_confirmed_strong_at(spending_tx_fk, tip)? {
                    found = true;
                    return Ok(false);
                }
                Ok(true)
            },
        )?;
        Ok(found)
    }

    /// Unspent subset of `vouts` on one create (wave/cache hot path).
    ///
    /// With `body_range`, **one** packed body walk for all vouts (not one walk
    /// per vout). Multi-spender lists fall back to the rare cold path.
    pub fn unspent_create_vouts(
        &self,
        create_tx_fk: Fk,
        vouts: &[u32],
        body_range: Option<(u64, u64)>,
    ) -> Result<Vec<u32>, StoreError> {
        if vouts.is_empty() {
            return Ok(Vec::new());
        }
        let tip = self.confirmed.tip_height().map(|t| t.0);
        let metas: Vec<(u32, bool, Fk, u32)> = match body_range {
            // `body_range` here is the create's **spent.body** span (schema 15).
            Some((off, len)) => self.txs.get_output_spender_metas_at(off, len, vouts)?,
            None => {
                let (off, len) = self.txs.spent_range(create_tx_fk)?;
                self.txs.get_output_spender_metas_at(off, len, vouts)?
            }
        };
        let mut unspent = Vec::with_capacity(metas.len());
        for (v, multi, field, _vin) in metas {
            if field.is_null() {
                unspent.push(v);
                continue;
            }
            if !multi {
                if !self.is_confirmed_strong_at(field, tip)? {
                    unspent.push(v);
                }
                continue;
            }
            if !self.has_confirmed_strong_spender_create(create_tx_fk, v, body_range)? {
                unspent.push(v);
            }
        }
        // Vouts missing from body (corrupt / OOB) are treated as not live.
        Ok(unspent)
    }

    /// Batch [`Self::unspent_create_vouts`]: one spent-range walk, then one
    /// spent-body read per create that has a range.
    pub fn unspent_create_vouts_batch(
        &self,
        items: &[(Fk, Vec<u32>)],
    ) -> Result<Vec<Vec<u32>>, StoreError> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let fks: Vec<Fk> = items.iter().map(|(fk, _)| *fk).collect();
        let ranges = self.txs.spent_range_batch(&fks)?;
        if ranges.len() != items.len() {
            return Err(StoreError::Corrupt("invariant: spent_range_batch length"));
        }
        let mut out = Vec::with_capacity(items.len());
        for ((fk, vouts), range) in items.iter().zip(ranges) {
            out.push(self.unspent_create_vouts(*fk, vouts, range)?);
        }
        Ok(out)
    }

    /// Multi-list node count only (sole spends do not allocate body rows).
    pub fn spender_list_count(&self) -> u64 {
        self.spenders.count()
    }

    /// A sole-spender slot stays in the spend delta only while that spender
    /// is still best-chain. Multi-list slots stay; `is_confirmed_strong` filters
    /// each list member at read time.
    fn spend_slot_still_live(&self, meta: &[u8; 8]) -> Result<bool, StoreError> {
        let (flags, field, _) = crate::tx_table::decode_spent_slot(meta)?;
        if field.is_null() || flags & crate::compact::output_flags::MULTI_SPENDER != 0 {
            return Ok(true);
        }
        self.is_confirmed_strong(field)
    }

    /// True if `tx_fk` is strong **and** sits on the confirmed tip chain.
    ///
    /// Class C writes set `strong_tx` before advancing `confirmed[]` (tip is the
    /// commit point). The height fence is rebuilt/extended only from confirmed
    /// header_txs, so leftover strong bits above tip have no fence height and
    /// do not count as best-chain spent.
    pub fn is_confirmed_strong(&self, tx_fk: Fk) -> Result<bool, StoreError> {
        let tip = self.confirmed.tip_height().map(|t| t.0);
        self.is_confirmed_strong_at(tx_fk, tip)
    }

    /// Like [`Self::is_confirmed_strong`] with a caller-cached tip (connect hot path).
    #[inline]
    pub fn is_confirmed_strong_at(&self, tx_fk: Fk, tip: Option<u32>) -> Result<bool, StoreError> {
        if !self.strong_tx.is_strong(tx_fk)? {
            return Ok(false);
        }
        let Some(h) = self.fence().height_of(tx_fk) else {
            // Strong without a confirmed run: partial Class C write or orphan.
            return Ok(false);
        };
        match tip {
            Some(t) if h <= t => Ok(true),
            _ => Ok(false),
        }
    }

    /// True if any annotated spender for this outpoint is confirmed-strong.
    /// The create is the connected row for `out_txid`: a strong spender
    /// always hangs off it, so a newer never-connected row for the same txid
    /// cannot hide a confirmed spend.
    pub fn has_confirmed_strong_spender(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
    ) -> Result<bool, StoreError> {
        let tip = self.confirmed.tip_height().map(|t| t.0);
        self.has_confirmed_strong_spender_at(out_txid, out_index, tip)
    }

    /// Like [`Self::has_confirmed_strong_spender`] with a caller-cached tip.
    pub fn has_confirmed_strong_spender_at(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
        tip: Option<u32>,
    ) -> Result<bool, StoreError> {
        let Some(create_fk) = self.get_fk_by_txid_tip(out_txid)? else {
            return Ok(false);
        };
        let mut found = false;
        point_table::for_each_spender_create(
            &self.txs,
            &self.spenders,
            create_fk,
            out_index,
            |spending_tx_fk, _vin| {
                if self.is_confirmed_strong_at(spending_tx_fk, tip)? {
                    found = true;
                    return Ok(false);
                }
                Ok(true)
            },
        )?;
        Ok(found)
    }

    /// Spenders whose spending transaction is confirmed-strong on the best tip.
    pub fn spenders(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
    ) -> Result<Vec<PointRecord>, StoreError> {
        let tip = self.confirmed.tip_height().map(|t| t.0);
        self.spenders_at(out_txid, out_index, tip)
    }

    /// Spenders confirmed-strong as of `tip` (`None` = none).
    pub fn spenders_at(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
        tip: Option<u32>,
    ) -> Result<Vec<PointRecord>, StoreError> {
        let Some(create_fk) = self.get_fk_by_txid_tip(out_txid)? else {
            return Ok(Vec::new());
        };
        self.spenders_at_fk(out_txid, create_fk, out_index, tip)
    }

    /// [`Self::spenders_at`] for a create the caller already resolved, so
    /// the outputs of one tx share one txid lookup.
    pub fn spenders_at_fk(
        &self,
        out_txid: &[u8; 32],
        create_fk: Fk,
        out_index: u32,
        tip: Option<u32>,
    ) -> Result<Vec<PointRecord>, StoreError> {
        let mut out = Vec::new();
        for rec in self.spenders_raw_fk(out_txid, create_fk, out_index)? {
            if self.is_confirmed_strong_at(rec.spending_tx_fk, tip)? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// All annotated spenders on the connected create (including non-strong /
    /// reorg history). A txid with no connected row has none.
    pub fn spenders_raw(
        &self,
        out_txid: &[u8; 32],
        out_index: u32,
    ) -> Result<Vec<PointRecord>, StoreError> {
        let Some(create_fk) = self.get_fk_by_txid_tip(out_txid)? else {
            return Ok(Vec::new());
        };
        self.spenders_raw_fk(out_txid, create_fk, out_index)
    }

    fn spenders_raw_fk(
        &self,
        out_txid: &[u8; 32],
        create_fk: Fk,
        out_index: u32,
    ) -> Result<Vec<PointRecord>, StoreError> {
        let mut out = Vec::new();
        point_table::for_each_spender_create(
            &self.txs,
            &self.spenders,
            create_fk,
            out_index,
            |spending_tx_fk, spending_vin| {
                out.push(PointRecord {
                    out_txid: *out_txid,
                    out_index,
                    spending_tx_fk,
                    spending_vin,
                });
                Ok(true)
            },
        )?;
        Ok(out)
    }

    /// The first spender confirmed-strong as of `tip`, with its fence height,
    /// for each vout in `start..end` of `out_txid`'s connected create. That
    /// is `spenders_at(out_txid, vout, tip)[0]` for every vout, but the txid
    /// is resolved once and the spent slots are read in one batch. Slot `i`
    /// is vout `start + i`. A vout past the create's outputs, or a txid with
    /// no connected row, has `None`.
    pub fn first_strong_spenders_at_range(
        &self,
        out_txid: &[u8; 32],
        start: u32,
        end: u32,
        tip: Option<u32>,
    ) -> Result<Vec<Option<(PointRecord, u32)>>, StoreError> {
        let mut out = vec![None; end.saturating_sub(start) as usize];
        if out.is_empty() {
            return Ok(out);
        }
        let Some(create_fk) = self.get_fk_by_txid_tip(out_txid)? else {
            return Ok(out);
        };
        let Some(loc) = self
            .txs
            .create_loc_range_batch(&[create_fk])?
            .into_iter()
            .next()
            .flatten()
        else {
            return Ok(out);
        };
        let vouts: Vec<u32> = (start..end.min(loc.n_out)).collect();
        let (off, len) = loc.spent;
        let metas = self.txs.get_output_spender_metas_at(off, len, &vouts)?;
        // Strong-and-height per spender; a fan-out tx's outputs are often
        // spent by the same few transactions.
        let mut strong: crate::U64Map<Option<u32>> = Default::default();
        let mut strong_height = |fk: Fk| -> Result<Option<u32>, StoreError> {
            if let Some(&h) = strong.get(&fk.0) {
                return Ok(h);
            }
            let h = if self.is_confirmed_strong_at(fk, tip)? {
                self.fence().height_of(fk)
            } else {
                None
            };
            strong.insert(fk.0, h);
            Ok(h)
        };
        for (vout, multi, field, vin) in metas {
            if field.is_null() {
                continue;
            }
            let mut hit = None;
            if !multi {
                if let Some(h) = strong_height(field)? {
                    hit = Some((field, vin, h));
                }
            } else {
                point_table::for_each_spender_create(
                    &self.txs,
                    &self.spenders,
                    create_fk,
                    vout,
                    |spending_tx_fk, spending_vin| {
                        if let Some(h) = strong_height(spending_tx_fk)? {
                            hit = Some((spending_tx_fk, spending_vin, h));
                            return Ok(false);
                        }
                        Ok(true)
                    },
                )?;
            }
            if let Some((spending_tx_fk, spending_vin, h)) = hit {
                out[(vout - start) as usize] = Some((
                    PointRecord {
                        out_txid: *out_txid,
                        out_index: vout,
                        spending_tx_fk,
                        spending_vin,
                    },
                    h,
                ));
            }
        }
        Ok(out)
    }

    /// Read the active confirmed spender (at or below `through_h`, with
    /// `spending_fk <= last_fk`) for every output in a contiguous create-FK
    /// span `first..=last`. Checks `spend_pages` delta first, then coalesces
    /// `spent.body` reads via `with_bytes_at_pread` only for `None` slots (so a
    /// concurrent spend-sync fold cannot hide a spend), and falls back to
    /// `spenders_create` only for `MULTI_SPENDER` slots.
    pub fn read_active_spenders_in_fk_span(
        &self,
        first: u64,
        last: u64,
        through_h: u32,
        last_fk: u64,
    ) -> Result<ActiveSpendersSpan, StoreError> {
        if last < first {
            return Ok(Vec::new());
        }
        let fks: Vec<Fk> = (first..=last).map(Fk).collect();
        let locs = self.txs.create_loc_range_batch(&fks)?;
        let mut out: ActiveSpendersSpan = Vec::with_capacity(locs.len());
        let mut ranges: Vec<(u64, u64, u32)> = Vec::with_capacity(locs.len());
        for loc in locs {
            let loc = loc.ok_or(StoreError::Corrupt(
                "invariant: create.loc missing in spender span",
            ))?;
            out.push(vec![None; loc.n_out as usize]);
            ranges.push((loc.spent.0, loc.spent.1, loc.n_out));
        }
        const MAX_SPENT_SPAN: u64 = 16 << 20;
        let mut i = 0usize;
        while i < ranges.len() {
            if ranges[i].1 == 0 {
                i += 1;
                continue;
            }
            let (j, span_lo, span_hi) = coalesce_spent_span(&ranges, i, MAX_SPENT_SPAN);
            let span_len = span_hi.saturating_sub(span_lo);
            let (coords, abs_list) = collect_span_slots(&ranges, i, j);
            let logged = self.txs.spend_pages_slots_at(&abs_list)?;
            let raws = self.read_span_slot_raws(span_lo, span_len, &abs_list, logged)?;
            let mut multi_hits: Vec<(usize, u32)> = Vec::new();
            for (&(k, vout), raw) in coords.iter().zip(raws.iter()) {
                match self.classify_active_spender_slot(raw, through_h, last_fk)? {
                    ActiveSpenderSlot::None => {}
                    ActiveSpenderSlot::Multi => multi_hits.push((k, vout)),
                    ActiveSpenderSlot::Active(fk, sh) => out[k][vout as usize] = Some((fk, sh)),
                }
            }
            for (k, vout) in multi_hits {
                let c_fk = Fk(first.saturating_add(k as u64));
                out[k][vout as usize] =
                    self.resolve_multi_spender(c_fk, vout, through_h, last_fk)?;
            }
            i = j;
        }
        Ok(out)
    }

    fn read_span_slot_raws(
        &self,
        span_lo: u64,
        span_len: u64,
        abs_list: &[u64],
        logged: Vec<Option<[u8; OutputRecord::SPENT_SLOT_LEN]>>,
    ) -> Result<Vec<[u8; OutputRecord::SPENT_SLOT_LEN]>, StoreError> {
        let mut out = vec![[0u8; OutputRecord::SPENT_SLOT_LEN]; logged.len()];
        let need_body = logged.iter().any(Option::is_none);
        if !need_body {
            for (dst, raw) in out.iter_mut().zip(logged) {
                if let Some(arr) = raw {
                    *dst = arr;
                }
            }
            return Ok(out);
        }
        self.txs
            .spent
            .with_bytes_at_pread(span_lo, span_len, |buf| {
                for ((dst, &abs), raw) in out.iter_mut().zip(abs_list).zip(logged) {
                    if let Some(arr) = raw {
                        *dst = arr;
                        continue;
                    }
                    let rel = abs.saturating_sub(span_lo) as usize;
                    let end = rel.saturating_add(OutputRecord::SPENT_SLOT_LEN);
                    let Some(slice) = buf.get(rel..end) else {
                        return Err(StoreError::Corrupt("spent span short for fk range"));
                    };
                    dst.copy_from_slice(slice);
                }
                Ok(())
            })?;
        Ok(out)
    }

    fn classify_active_spender_slot(
        &self,
        raw: &[u8; OutputRecord::SPENT_SLOT_LEN],
        through_h: u32,
        last_fk: u64,
    ) -> Result<ActiveSpenderSlot, StoreError> {
        let (flags, field, _vin) = crate::tx_table::decode_spent_slot(raw)?;
        if field.is_null() {
            return Ok(ActiveSpenderSlot::None);
        }
        if flags & crate::compact::output_flags::MULTI_SPENDER != 0 {
            return Ok(ActiveSpenderSlot::Multi);
        }
        if field.0 > last_fk || !self.is_confirmed_strong_at(field, Some(through_h))? {
            return Ok(ActiveSpenderSlot::None);
        }
        match self.fence().height_of(field) {
            Some(sh) if sh <= through_h => Ok(ActiveSpenderSlot::Active(field, sh)),
            _ => Ok(ActiveSpenderSlot::None),
        }
    }

    fn resolve_multi_spender(
        &self,
        c_fk: Fk,
        vout: u32,
        through_h: u32,
        last_fk: u64,
    ) -> Result<Option<(Fk, u32)>, StoreError> {
        let mut best: Option<(Fk, u32)> = None;
        for s_fk in self.spenders_create(c_fk, vout)? {
            if s_fk.0 > last_fk || !self.is_confirmed_strong_at(s_fk, Some(through_h))? {
                continue;
            }
            let Some(sh) = self.fence().height_of(s_fk) else {
                continue;
            };
            if sh <= through_h && best.is_none_or(|(_, bh)| sh < bh) {
                best = Some((s_fk, sh));
            }
        }
        Ok(best)
    }

    /// Spender tx fks for a create outpoint (no `tx.head`; includes non-strong).
    pub fn spenders_create(&self, create_tx_fk: Fk, out_index: u32) -> Result<Vec<Fk>, StoreError> {
        let mut out = Vec::new();
        point_table::for_each_spender_create(
            &self.txs,
            &self.spenders,
            create_tx_fk,
            out_index,
            |spending_tx_fk, _vin| {
                out.push(spending_tx_fk);
                Ok(true)
            },
        )?;
        Ok(out)
    }

    /// Unstrong every fk that is strong but not on the confirmed fence.
    ///
    /// Covers leftover strong above tip (kill mid-confirm) and orphan second
    /// Class A+C copies (not in `confirmed[h]` header_txs). Point rows stay;
    /// they remain invisible to [`Self::spenders`] until re-confirm.
    pub fn repair_class_c_above_tip(&self) -> Result<u64, StoreError> {
        self.repair_strong_not_on_fence()
    }

    /// Set every strong bit a fence run names but the bit image does not hold.
    ///
    /// A torn strong flush, a hole repair that rewrites a suffix, or a short
    /// `strong_tx.body` header can clear a confirmed bit. The fence
    /// (`confirmed[]` + `header_txs`) is the independent source; Query open
    /// calls this before revalidation so a torn in-window bit cannot shrink a
    /// good tip, then again after a revalidation shrink.
    /// The fast path is one popcount over the image; only a real shortfall
    /// walks the runs.
    #[doc(hidden)]
    pub fn restore_strong_from_fence(&self) -> Result<u64, StoreError> {
        let (runs, max_fk) = {
            let fence = self.fence();
            (std::sync::Arc::clone(&fence.runs), fence.max_connected_fk())
        };
        if max_fk == 0 {
            return Ok(0);
        }
        let expected: u64 = runs.iter().map(|run| u64::from(run.count)).sum();
        let actual = self
            .strong_tx
            .count_strong_in_fk_range(1, max_fk.saturating_add(1))?;
        if actual == expected {
            return Ok(0);
        }
        let write = crate::array_table::ClassCWrite::new();
        let mut repaired = 0u64;
        for run in runs.iter() {
            let first = Fk(run.first_fk);
            if self.strong_tx.all_strong_range(first, run.count)? {
                continue;
            }
            let start = run.first_fk.saturating_sub(1);
            let end = start.saturating_add(u64::from(run.count));
            self.strong_tx.set_bits_range(&write, start, end, true)?;
            repaired = repaired.saturating_add(1);
        }
        Ok(repaired)
    }

    #[doc(hidden)]
    pub fn repair_strong_not_on_fence(&self) -> Result<u64, StoreError> {
        let t0 = std::time::Instant::now();
        let after = self.fence().max_connected_fk();
        let holes = self.fence().unconnected_ranges(after);
        let n_bits = self.strong_tx.allocated_bits();
        let suffix_lo = after.saturating_add(1);
        let suffix_hi = self.strong_suffix_end_fk(suffix_lo, n_bits)?;
        let mut ranges = holes;
        if suffix_hi > suffix_lo {
            ranges.push((suffix_lo, suffix_hi));
        }
        let n_ranges = ranges.len();
        let mut cleared = 0u64;
        let write = crate::array_table::ClassCWrite::new();
        for (lo, hi) in ranges {
            let ones = self.strong_tx.count_strong_in_fk_range(lo, hi)?;
            if ones == 0 {
                continue;
            }
            self.clear_class_c_run(&write, lo, hi)?;
            cleared = cleared.saturating_add(ones);
        }
        let ms = t0.elapsed().as_millis();
        rbitcoin_log::info!("rbitcoin: class_c repair cleared={cleared} ranges={n_ranges} ms={ms}");
        Ok(cleared)
    }

    /// Exclusive end fk of leftover 1s after `start_fk`, stopping at a 64 KiB
    /// all-zero bit page so slab padding is not rewritten.
    #[doc(hidden)]
    pub fn strong_suffix_end_fk(&self, start_fk: u64, n_bits: u64) -> Result<u64, StoreError> {
        if start_fk == 0 || start_fk.saturating_sub(1) >= n_bits {
            return Ok(start_fk);
        }
        const ZERO_PAGE: usize = 65536;
        let mut bit = start_fk - 1;
        let mut last_one_end = start_fk;
        let mut buf = vec![0u8; ZERO_PAGE];
        while bit < n_bits {
            let byte_off = bit / 8;
            let remain = n_bits.div_ceil(8).saturating_sub(byte_off);
            let take = (remain as usize).min(ZERO_PAGE);
            self.strong_tx.read_bit_bytes(byte_off, &mut buf[..take])?;
            if buf[..take].iter().all(|&b| b == 0) {
                break;
            }
            last_one_end = (byte_off + take as u64)
                .saturating_mul(8)
                .saturating_add(1)
                .min(n_bits.saturating_add(1));
            bit = byte_off.saturating_add(take as u64).saturating_mul(8);
        }
        Ok(last_one_end.max(start_fk))
    }

    #[doc(hidden)]
    pub fn clear_class_c_run(
        &self,
        write: &crate::array_table::ClassCWrite,
        start: u64,
        end: u64,
    ) -> Result<u64, StoreError> {
        if end <= start {
            return Ok(0);
        }
        let count = end - start;
        if count <= u64::from(u32::MAX) {
            self.strong_tx
                .set_unstrong_range(write, Fk(start), count as u32)?;
        } else {
            for id in start..end {
                self.strong_tx.set_unstrong(write, Fk(id))?;
            }
        }
        Ok(count)
    }

    /// In-RAM Class C L2 images (strong_tx bits + confirmed + header_txs).
    pub fn class_c_l2_resident_bytes(&self) -> u64 {
        self.strong_tx
            .l2_resident_bytes()
            .saturating_add(self.confirmed.l2_resident_bytes())
            .saturating_add(self.header_txs.l2_resident_bytes())
    }

    /// Flush Class C **except** `confirmed[]` (pre-tip half of the barrier).
    ///
    /// Order: Class A `sync_data` → `strong_tx` → `header_txs`. Used so a
    /// mid-barrier kill can leave strong durable **above** tip (repairable)
    /// without advancing tip. Prefer [`Self::flush_class_c_tip`] for the full
    /// barrier.
    #[doc(hidden)]
    pub fn flush_class_c_pre_tip(&self) -> Result<(), StoreError> {
        // Tip-as-commit: never flush confirmed here.
        // Class A first: no Class C row on disk names a create the device
        // does not hold, so open may truncate any Class A tail it finds.
        let creates = self.txs.sync_class_a_data()?;
        // Headers first so conf tip cannot reference a non-durable header_fk.
        let headers = self.headers.flush()?;
        let _write = self.header_txs.write_guard();
        flush_class_c_appended(
            &creates,
            &headers,
            &[
                &self.strong_tx.table,
                &self.header_txs.first,
                &self.header_txs.count,
            ],
        )?;
        Ok(())
    }

    /// Height whose spend annotations were `sync_data`'d. Missing means none.
    pub fn spend_annotated_through(&self) -> Result<Option<u32>, StoreError> {
        Ok(crate::spend_durable::SpendDurable::load(self.path())?.map(|m| m.annotated_through()))
    }

    /// Height replay rewrites above, given a marker already clamped to the tip.
    ///
    /// The commit ring's sealed tip is the newest height that commit holds
    /// spends for. A marker above it skipped spends that are in neither the
    /// delta nor a later replay. No ring is not that gap: a chain with no
    /// spends has a marker and an empty commit.
    pub fn spend_replay_floor(&self, annotated: u32) -> u32 {
        match self.txs.spend_commit_sealed_tip() {
            Some(sealed) if sealed < annotated => sealed,
            _ => annotated,
        }
    }

    /// `sync_data` the stems replay and the tip window read, then publish the marker at `tip`.
    ///
    /// Open replay calls this while confirm is stopped. The periodic checkpoint
    /// uses [`Self::checkpoint_spend_through`] and does not publish a later tip.
    pub fn sync_spend_durable(&self, tip: u32) -> Result<u64, StoreError> {
        let t = std::time::Instant::now();
        let tip = match self.confirmed.tip_height() {
            Some(h) => tip.min(h.0),
            None => 0,
        };
        let gen = self
            .spend_reorg_gen
            .load(std::sync::atomic::Ordering::Acquire);
        // The checkpoint syncs spenders and Class A after its freeze, before
        // the commit names a spender; the marker below names no later create.
        let spends =
            self.publish_open_spend_pages(Some(tip), |meta| self.spend_slot_still_live(meta))?;
        self.store_spend_marker(&spends, tip, gen)?;
        Ok(t.elapsed().as_nanos() as u64)
    }

    /// Publish the marker at `min(requested, confirmed tip)` under [`Self::spend_marker`].
    ///
    /// A disconnect bumps [`Self::spend_reorg_gen`] before it takes the same
    /// lock. A publish sampled at `gen` writes nothing when that word moved.
    ///
    /// The marker write does not read the spend delta. The disconnect
    /// lowers the newest ring tip on its own, after it releases the utxo
    /// view.
    fn store_spend_marker(
        &self,
        _spends: &SpendCommitted,
        through: u32,
        gen: u64,
    ) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        let _g = self.spend_marker.lock().unwrap_or_else(|e| e.into_inner());
        if self.spend_reorg_gen.load(Ordering::Acquire) != gen {
            return Ok(());
        }
        let tip = self.confirmed.tip_height().map(|h| h.0).unwrap_or(0);
        let through = through.min(tip);
        crate::spend_durable::SpendDurable::new(through, through).store(self.path())
    }

    /// Record the confirmed height whose annotations have been written.
    ///
    /// This is not a durability claim. The checkpoint thread reads it before
    /// `sync_data` and publishes that height only.
    ///
    /// Stores `min(tip, confirmed tip)`. The caller may have read `tip` before
    /// a disconnect lowered the chain. A clamp that does not change the
    /// snapshot word does not retry a CAS, so after a successful store this
    /// reads the tip again and lowers the word when the chain moved.
    pub fn note_spend_snapshot(&self, tip: u32) {
        use std::sync::atomic::Ordering;
        let want_at = |live: Option<u32>| match live {
            Some(h) => u64::from(tip.min(h)) + 1,
            None => 0,
        };
        loop {
            let want = want_at(self.confirmed.tip_height().map(|h| h.0));
            let prev = self.spend_snapshot.load(Ordering::Acquire);
            if prev != want
                && self
                    .spend_snapshot
                    .compare_exchange(prev, want, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
            {
                continue;
            }
            if want_at(self.confirmed.tip_height().map(|h| h.0)) == want {
                return;
            }
        }
    }

    /// Odd for the guard's life. Callers who sample an even stamp and read
    /// coins can trust that read only when the stamp is unchanged afterward.
    pub fn hold_utxo_view(&self) -> UtxoViewGuard<'_> {
        hold_view(&self.utxo_publish, &self.utxo_view)
    }

    /// Block a confirm insert while the open spend directory is still at the edge cap.
    pub fn wait_spend_edge_room(&self) -> Result<(), StoreError> {
        self.txs.wait_spend_edge_room()
    }

    /// Directory answer for one absolute spend slot, when the log serves it.
    #[doc(hidden)]
    pub fn spend_directory_slot(&self, abs: u64) -> Result<Option<[u8; 8]>, StoreError> {
        self.txs.spend_log_slot(abs)
    }

    pub fn bind_spend_sync_wake(&self, wake: crate::spend_delta::SpendSyncWake) {
        self.txs.bind_spend_sync_wake(wake);
    }

    pub fn spend_checkpoint_early(&self) -> bool {
        self.txs.spend_checkpoint_early()
    }

    /// Zero delta spends whose spender is not on the confirmed chain, on the
    /// pages a checkpoint wrote while sealing spends above the tip.
    ///
    /// Open runs this before replay and before any append. A crash can cut
    /// the blocks those spenders came from, and the next create to take one
    /// of their fks must not read as spending the output.
    pub fn drop_spends_above_tip(&self) -> Result<(), StoreError> {
        let tip = self.confirmed.tip_height().map_or(0, |h| h.0);
        self.txs
            .drop_spends_above(tip, |meta| self.spend_slot_still_live(meta))
    }

    /// The in-process freeze tip falls to the chain. Takes no writer, so
    /// the caller can do it while it still holds the utxo view.
    pub fn cap_spend_sealed_tip(&self) {
        let tip = self.confirmed.tip_height().map_or(0, |h| h.0);
        self.txs.cap_sealed_tip(tip);
    }

    /// The newest committed ring tip falls to `tip`. No new generation.
    /// An older ring entry keeps the height this tip used to name.
    ///
    /// `tip` is the chain height sampled while the utxo view was held.
    /// Reading it again after the writer wait can see a reconnect, and
    /// the lower would then keep no record of the disconnect.
    pub fn lower_spend_ring_tip(&self, tip: u32) -> Result<(), StoreError> {
        self.txs.lower_sealed_tip(tip)
    }

    pub fn relax_spend_pace(&self) {
        self.txs.relax_spend_pace();
    }

    fn publish_open_spend_pages(
        &self,
        seal_limit: Option<u32>,
        keep: impl FnMut(&[u8; 8]) -> Result<bool, StoreError>,
    ) -> Result<SpendCommitted, StoreError> {
        let publish = &self.utxo_publish;
        let view = &self.utxo_view;
        let confirmed = &self.confirmed;
        let spenders = &self.spenders;
        let durable =
            crate::spend_durable::SpendDurable::load(self.path())?.map(|m| m.durable_through());
        let reorgs = &self.spend_reorg_gen;
        let filtered = &self.spend_freeze_reorg_gen;
        let annotate_from = &self.spend_annotate_from;
        // A disconnect leaves the newest ring tip at the chain and an
        // older entry above it. Drop those spends once, before this
        // checkpoint can fold them. An unchanged ring returns here
        // without a new generation.
        let chain_tip = confirmed.tip_height().map_or(0, |h| h.0);
        self.txs
            .drop_spends_above(chain_tip, |meta| self.spend_slot_still_live(meta))?;
        let txs = &self.txs;
        self.txs.checkpoint_spend_pages(
            |log| {
                // A test notes a failed annotate here, after this closure
                // starts and before the cap is read. Debug builds only,
                // same as the commit-rename fault hook.
                #[cfg(debug_assertions)]
                if let Some(h) = take_spend_freeze_pending() {
                    let _ = note_annotate_pending(annotate_from, h);
                }
                {
                    use std::sync::atomic::Ordering;
                    let _g = hold_view(publish, view);
                    // Tip first, then pending. A confirm notes pending before
                    // it publishes the tip and clears that note only after it
                    // drops this view, so a tip read here still has the note
                    // set. The ring must not claim a height whose spends were
                    // never noted: replay trusts the tip.
                    let chain = confirmed
                        .tip_height()
                        .map(|h| h.0)
                        .unwrap_or_else(|| seal_limit.unwrap_or(0));
                    // Replay names the highest height this commit may claim.
                    // A chunk checkpoint runs while the chain is already at
                    // the end of the gap. Sealing that end would make the
                    // commit claim heights the marker still has ahead of it.
                    // The periodic checkpoint does not pass a limit: its
                    // snapshot can lag notes already in the open map, and
                    // sealing those notes at the snapshot puts their
                    // spenders above the ring.
                    let mut tip = match seal_limit {
                        Some(limit) => chain.min(limit),
                        None => chain,
                    };
                    // Pending means a confirm published the tip and has not
                    // finished the annotate. An empty map does not hold those
                    // spends, so the ring stays below them. A map that already
                    // holds notes is sealed at `tip` above: lowering it would
                    // say those notes sit below their spenders.
                    if log.open_is_empty() {
                        if let Some(p) = pending_height(annotate_from) {
                            tip = tip.min(p.saturating_sub(1));
                        }
                    }
                    let seen = reorgs.load(Ordering::Acquire);
                    let disconnected = filtered.load(Ordering::Acquire) != seen;
                    log.freeze_open(tip, disconnected.then_some(keep))?;
                    filtered.store(seen, Ordering::Release);
                }
                // Every spender a frozen note names was appended before the
                // freeze, so the flush's sampled end covers it. Its nodes and
                // then that length are synced before the commit names them.
                let nodes = spenders.flush()?;
                let named = txs.settled_count();
                let creates = txs.sync_class_a_named(named)?;
                Ok(SpendRowsSynced::new(&nodes, &creates))
            },
            durable,
        )
    }

    /// Disconnects since process start. A scan samples this before and after
    /// its reads; a disconnect-and-restore still changes it.
    pub fn spend_reorg_generation(&self) -> u64 {
        self.spend_reorg_gen
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// `Some` even generation, or `None` while [`Self::hold_utxo_view`] is held.
    pub fn utxo_view_stamp(&self) -> Option<u64> {
        use crate::sync::atomic::Ordering;
        let v = self.utxo_view.load(Ordering::Acquire);
        (v & 1 == 0).then_some(v)
    }

    pub fn spend_snapshot_height(&self) -> Option<u32> {
        use std::sync::atomic::Ordering;
        match self.spend_snapshot.load(Ordering::Acquire) {
            0 => None,
            v => Some(v.saturating_sub(1) as u32),
        }
    }

    /// A confirm write from `height` may connect blocks before their spends
    /// are annotated. Keeps the lowest pending height.
    ///
    /// The returned token is the word this note stored. A later note bumps
    /// the generation in the high 32 bits, so a clear of this token does not
    /// drop the later one. The low 32 bits are `height + 1`. `u32::MAX` has
    /// no successor in those bits, so that height leaves the word unchanged.
    pub fn note_spend_annotate_pending(&self, height: u32) -> u64 {
        note_annotate_pending(&self.spend_annotate_from, height)
    }

    /// Lowest height whose spend annotate did not finish in this process.
    pub fn spend_annotate_pending(&self) -> Option<u32> {
        pending_height(&self.spend_annotate_from)
    }

    /// Full in-process pending word, including the generation.
    pub fn spend_annotate_token(&self) -> u64 {
        use std::sync::atomic::Ordering;
        self.spend_annotate_from.load(Ordering::Acquire)
    }

    /// Drop the pending word only when it is still `token`.
    ///
    /// A confirm write that finished its own annotate must not clear a
    /// replacement that noted a later failure. Call only after this write's
    /// annotate or replay returned `Ok`.
    pub fn clear_spend_annotate_pending(&self, token: u64) {
        use std::sync::atomic::Ordering;
        if token == 0 {
            return;
        }
        let _ = self
            .spend_annotate_from
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur == token).then_some(0)
            });
    }

    /// `sync_data` the replay stems, then publish `A = D = height` when the
    /// confirmed tip is still at least `height` and no disconnect ran during
    /// the sync. A lower tip, or a disconnect, leaves the marker.
    ///
    /// A pending spend annotate caps the published height below its first
    /// height, so open still replays it. With pending from genesis, nothing is
    /// published.
    pub fn checkpoint_spend_through(&self, height: u32) -> Result<(), StoreError> {
        self.spend_through_checkpoint(height, |_| {})
    }

    /// Sample the disconnect generation, then the snapshot height, then sync.
    ///
    /// A disconnect between those two reads must not publish the height that
    /// was current before it, even when the replacement is annotated during
    /// the sync.
    pub fn checkpoint_observed_spend(&self) -> Result<(), StoreError> {
        self.observe_spend_checkpoint(|_| {}, |_| {})
    }

    #[doc(hidden)]
    pub fn observe_spend_checkpoint(
        &self,
        after_first_read: impl FnOnce(&Self),
        during_sync: impl FnOnce(&Self),
    ) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        let gen = self.spend_reorg_gen.load(Ordering::Acquire);
        after_first_read(self);
        let Some(height) = self.spend_snapshot_height() else {
            self.publish_open_spend_pages(None, |meta| self.spend_slot_still_live(meta))?;
            return Ok(());
        };
        self.sync_spend_checkpoint(height, gen, during_sync, None)
    }

    /// Appends above `height` do not bump the disconnect generation, so a
    /// block connected in `between` still allows the snapshot to publish.
    /// A disconnect in `between` does not.
    #[doc(hidden)]
    pub fn spend_through_checkpoint(
        &self,
        height: u32,
        between: impl FnOnce(&Self),
    ) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        let gen = self.spend_reorg_gen.load(Ordering::Acquire);
        self.sync_spend_checkpoint(height, gen, between, Some(height))
    }

    #[doc(hidden)]
    pub fn sync_spend_checkpoint(
        &self,
        height: u32,
        gen: u64,
        during_sync: impl FnOnce(&Self),
        seal_limit: Option<u32>,
    ) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        // The checkpoint syncs spenders and Class A after its freeze, before
        // the commit names a spender; the marker below names no later create.
        let spends =
            self.publish_open_spend_pages(seal_limit, |meta| self.spend_slot_still_live(meta))?;
        during_sync(self);
        if self.spend_reorg_gen.load(Ordering::Acquire) != gen {
            return Ok(());
        }
        let Some(tip) = self.confirmed.tip_height().map(|h| h.0) else {
            return Ok(());
        };
        if tip < height {
            return Ok(());
        }
        let height = match self.spend_annotate_pending() {
            Some(p) if p <= height => match p.checked_sub(1) {
                Some(h) => h,
                None => return Ok(()),
            },
            _ => height,
        };
        self.store_spend_marker(&spends, height, gen)?;
        Ok(())
    }

    /// [`Self::checkpoint_observed_spend`] with hooks around the two reads
    /// and the sync.
    #[cfg(debug_assertions)]
    pub fn checkpoint_observed_spend_gap(
        &self,
        after_first_read: impl FnOnce(&Self),
        during_sync: impl FnOnce(&Self),
    ) -> Result<(), StoreError> {
        self.observe_spend_checkpoint(after_first_read, during_sync)
    }

    /// [`Self::checkpoint_spend_through`] with `between` invoked after
    /// `sync_data` and before the marker publish.
    #[cfg(debug_assertions)]
    pub fn checkpoint_spend_through_between(
        &self,
        height: u32,
        between: impl FnOnce(&Self),
    ) -> Result<(), StoreError> {
        self.spend_through_checkpoint(height, between)
    }

    /// A disconnect below the marker lowers both heights to the new tip.
    ///
    /// The spend snapshot drops to the new tip too. A reconnect above it is not
    /// annotated until its write finishes, so the checkpoint must not publish
    /// the old snapshot over it. The generation bump is what the in-flight
    /// checkpoint observes, including when this datadir has no marker file yet.
    /// This does not write the spend delta. The caller lowers the newest
    /// ring tip after it releases the utxo view, and the next checkpoint
    /// drops committed spends above the chain.
    pub fn clamp_spend_durable(&self) -> Result<(), StoreError> {
        use std::sync::atomic::Ordering;
        self.spend_reorg_gen.fetch_add(1, Ordering::AcqRel);
        let _ = self
            .spend_snapshot
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                let low = self
                    .confirmed
                    .tip_height()
                    .map_or(0, |h| cur.min(u64::from(h.0) + 1));
                (low != cur).then_some(low)
            });
        self.clamp_spend_marker()
    }

    /// Write the spend marker down to the confirmed tip.
    ///
    /// No marker file means nothing has been device-flushed. Heights already
    /// at the tip are left as they are.
    fn clamp_spend_marker(&self) -> Result<(), StoreError> {
        let _g = self.spend_marker.lock().unwrap_or_else(|e| e.into_inner());
        let Some(marker) = crate::spend_durable::SpendDurable::load(self.path())? else {
            return Ok(());
        };
        let tip = self.confirmed.tip_height().map(|h| h.0).unwrap_or(0);
        let annotated = marker.annotated_through().min(tip);
        let durable = marker.durable_through().min(tip);
        if annotated == marker.annotated_through() && durable == marker.durable_through() {
            return Ok(());
        }
        crate::spend_durable::SpendDurable::new(annotated, durable).store(self.path())
    }

    /// Full Class C **connect** barrier: Class A `sync_data`, the pre-tip
    /// tables, then `confirmed[]` last, then the soft
    /// [`crate::integrity::TIP_SEAL_NAME`].
    ///
    /// The barrier is complete-or-fail: a failed table leaves the page-guard
    /// mark in place, and reopen restores the group from its images. Publishing
    /// `confirmed` last means a kill cannot advance the tip ahead of the
    /// pre-tip tables. Open then repairs a missing strong bit from the fence
    /// ([`Self::restore_strong_from_fence`]) and clears a bit the fence does
    /// not name; a missing fence bit is not permanent. The tip seal lets open
    /// clamp an incomplete extension that never finished this barrier.
    ///
    /// IBD lookup moves each batch body from the body queue into `loadq`
    /// before this barrier starts. A kill before the barrier completes loses
    /// every uncommitted in-memory body, including `loadq` and the
    /// process-local body queue; restart re-downloads them.
    ///
    /// The tip this call sealed, `None` for an empty chain. After a failed
    /// Class A write or sync, the latch fails this call.
    pub fn flush_class_c_tip(&self) -> Result<Option<Height>, StoreError> {
        let creates = self.txs.sync_class_a_data()?;
        let headers = self.headers.flush()?;
        // One mark for the four Class C files, then tip_seal. Confirmed is
        // last in the persist order so a kill cannot advance tip first.
        let barrier = {
            let _write = self.header_txs.write_guard();
            flush_class_c_appended(
                &creates,
                &headers,
                &[
                    &self.strong_tx.table,
                    &self.header_txs.first,
                    &self.header_txs.count,
                    &self.confirmed.arr,
                ],
            )?
        };
        self.publish_tip_seal(&barrier)?;
        Ok(self.confirmed.tip_height())
    }

    /// Every table [`Self::flush_class_c_tip`] images is a RAM image: a
    /// commit writes none of them to disk before that barrier. An fd-only
    /// table (body over the RAM cap) writes its pages at commit.
    pub fn class_c_in_ram(&self) -> bool {
        [
            &self.strong_tx.table,
            &self.header_txs.first,
            &self.header_txs.count,
            &self.confirmed.arr,
        ]
        .iter()
        .all(|t| !t.is_fd_only())
    }

    /// Flush only `confirmed[]` (tip length / tip header map).
    ///
    /// Used by **disconnect** after RAM truncate so tip shrink is durable **before**
    /// unstrong. Do not use for connect (would tip-first).
    pub fn flush_confirmed_only(&self) -> Result<(), StoreError> {
        let shrunk = flush_class_c_tables(&[&self.confirmed.arr])?;
        self.publish_tip_seal(&shrunk)?;
        Ok(())
    }

    /// Class C **disconnect** post-clear barrier: strong after tip already
    /// shrunk and flushed via [`Self::flush_confirmed_only`].
    pub fn flush_class_c_after_disconnect_tip(&self) -> Result<(), StoreError> {
        flush_class_c_tables(&[&self.strong_tx.table])?;
        // header_txs unchanged on disconnect (archive association remains).
        Ok(())
    }

    /// Full durable flush: HWM + `sync_data` every table.
    ///
    /// **Host-hostile on multi‑GiB Class A** — use [`Self::flush_for_shutdown`] for
    /// process exit during IBD.
    pub fn flush(&self) -> Result<(), StoreError> {
        self.headers.flush()?;
        self.txs.flush()?;
        self.spenders.flush()?;
        self.scripthash.flush()?;
        self.flush_class_c_tip()?;
        Ok(())
    }

    /// Process-exit flush (IBD / SIGTERM). Target: seconds, not minutes.
    ///
    /// The step that is costliest to lose runs first. A failed step does not
    /// skip the steps after it. Each failure is logged, and the first is
    /// returned.
    ///
    /// 1. A dirty scripthash index gets a synced flush, which clears
    ///    `scripthash.dirty`. Left behind, the mark refuses the next start
    ///    until a full rebuild from Class A. Its postings name only sealed
    ///    creates, so this step does not wait for the seal below.
    /// 2. Headers, then the connect barrier (Class A `sync_data`, then the
    ///    Class C tables). The barrier runs only when `seal_tip` is set and
    ///    the header sync succeeded: a retried fsync can return 0 over pages
    ///    the kernel dropped. Without it the next start resumes from the last
    ///    seal.
    /// 3. MS_ASYNC writeback of the Class A bodies and `spent.ovf`.
    /// 4. One dense snapshot of the open `tx.head` tail. Not [`Self::flush`],
    ///    which fsyncs every Class A body. Without it open rebuilds that tail
    ///    from `txid.body`. Its error is still returned, so the stop is not
    ///    reported clean.
    pub fn flush_for_shutdown(&self, seal_tip: bool) -> Result<(), StoreError> {
        let t0 = std::time::Instant::now();
        let mut first = None;
        let mut step = |what: &str, done: Result<(), StoreError>| match done {
            Ok(()) => rbitcoin_log::info!(
                "store: shutdown flush — {what} done elapsed={:?}",
                t0.elapsed()
            ),
            Err(e) => {
                rbitcoin_log::warn!("store: shutdown flush — {what} failed: {e}");
                first.get_or_insert(e);
            }
        };
        step("scripthash", self.scripthash.flush_for_close());
        let headers = self.headers.flush();
        let headers_synced = headers.is_ok();
        step("headers", headers.map(drop));
        if seal_tip && headers_synced {
            step("tip seal", self.flush_class_c_tip().map(|_| ()));
        } else {
            rbitcoin_log::warn!(
                "store: shutdown flush — tip seal skipped; the next start resumes \
                 from the last seal"
            );
        }
        let spenders = self.spenders.flush_async();
        step("Class A writeback", self.txs.flush_async().and(spenders));
        step("tx.head snapshot", self.txs.flush_head());
        if seal_tip && first.is_none() {
            match self.trim_prealloc(false) {
                Ok(0) => {}
                Ok(bytes) => rbitcoin_log::info!(
                    "store: shutdown flush — prealloc trim released={} B elapsed={:?}",
                    bytes,
                    t0.elapsed()
                ),
                Err(e) => {
                    rbitcoin_log::warn!("store: shutdown flush — prealloc trim skipped: {e}")
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Release excess preallocated tail on quiescent append tables.
    ///
    /// When `tighten_slab` is set, [`crate::file::GrowPolicy::Slab`] tables
    /// switch to [`crate::file::GrowPolicy::Tight1MiB`] so tip-follow appends
    /// do not reserve another slab on the next block. Safe only when no
    /// concurrent append is active on Class A, Class C, or `spent.ovf`
    /// (`headers` takes `put_lock`).
    pub fn trim_prealloc(&self, tighten_slab: bool) -> Result<u64, StoreError> {
        let mut released = 0u64;
        let res = self.trim_prealloc_inner(tighten_slab, &mut released);
        if res.is_err() || released > 0 {
            self.invalidate_datadir_bytes_cache();
        }
        res.map(|()| released)
    }

    fn trim_prealloc_inner(
        &self,
        tighten_slab: bool,
        released: &mut u64,
    ) -> Result<(), StoreError> {
        let mut first_err: Option<StoreError> = None;
        {
            let _g = self
                .headers
                .put_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match self.headers.body.trim_prealloc_with_policy(tighten_slab) {
                Ok(n) => *released = released.saturating_add(n),
                Err(e) => first_err = Some(e),
            }
        }
        if let Err(e) = self.txs.trim_prealloc(tighten_slab, released) {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
        for file in [
            &self.spenders.body,
            &self.confirmed.arr.file,
            &self.header_txs.first.file,
            &self.header_txs.count.file,
            &self.strong_tx.table.file,
        ] {
            match file.trim_prealloc_with_policy(tighten_slab) {
                Ok(n) => *released = released.saturating_add(n),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    }
}

/// Highest create any durable `header_txs` range names (`0` for none).
fn committed_create_count(header_txs: &HeaderTxsTable) -> Result<u64, StoreError> {
    let n = header_txs.first.len().min(header_txs.count.len());
    let mut end = 0u64;
    for i in 0..n {
        let count = header_txs.count.get(i)?;
        let first = header_txs.first.get(i)?;
        if count != 0 && first != 0 {
            end = end.max(first.saturating_add(count).saturating_sub(1));
        }
    }
    Ok(end)
}

fn incomplete_creation_files(layout: &StoreLayout) -> Result<bool, StoreError> {
    Ok(!store_dir_names(&layout.dir)?.is_empty()
        || (layout.is_split() && !store_dir_names(layout.seqsigwit_dir())?.is_empty()))
}

fn clear_incomplete_creation(layout: &StoreLayout, why: &str) -> Result<(), StoreError> {
    refuse_foreign_files(&layout.dir)?;
    rbitcoin_log::warn!(
        "store: replacing incomplete first creation at {} ({why})",
        layout.dir.display()
    );
    // The cold store goes first, and durably: `store.secret` in the hot store
    // is what says the cold files left by a crash here are this datadir's.
    crate::cold_owner::clear_creation(layout)?;
    clear_store_dir(&layout.dir, SECRET_FILE)
}

/// Creation writes `store.secret` first and `meta` last. A directory with
/// neither holds files of something else.
fn refuse_foreign_files(dir: &Path) -> Result<(), StoreError> {
    let secret = secret_path(dir);
    if secret.exists() || tmp_sidecar_path(&secret).exists() || check_meta(dir).is_ok() {
        return Ok(());
    }
    match store_dir_names(dir)?.first() {
        None => Ok(()),
        Some(first) => Err(StoreError::Layout(format!(
            "{} holds files this node did not create ({}); move them out, or pass another \
             --datadir",
            dir.display(),
            first.display()
        ))),
    }
}

/// Sorted names in a store directory, without the `lost+found` of a volume
/// mounted there.
pub(crate) fn store_dir_names(dir: &Path) -> Result<Vec<std::ffi::OsString>, StoreError> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for ent in std::fs::read_dir(dir).map_err(|e| StoreError::io(dir, e))? {
        let name = ent.map_err(|e| StoreError::io(dir, e))?.file_name();
        if name != "lost+found" {
            names.push(name);
        }
    }
    names.sort();
    Ok(names)
}

/// Empty a store directory. The file named `last` goes once the rest is
/// durably gone, so a stop partway leaves files that still have an owner.
pub(crate) fn clear_store_dir(dir: &Path, last: &str) -> Result<(), StoreError> {
    if !dir.exists() {
        return Ok(());
    }
    let sync = || crate::file::fsync_parent_dir(dir).map_err(|e| StoreError::io(dir, e));
    let mut names = store_dir_names(dir)?;
    names.sort_by_key(|name| name == last);
    for name in names {
        if name == last {
            sync()?;
        }
        let path = dir.join(name);
        if path.is_dir() {
            std::fs::remove_dir_all(&path).map_err(|e| StoreError::io(&path, e))?;
        } else {
            std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
        }
    }
    sync()
}

fn file_has_payload(path: &Path, kind: rbitcoin_primitives::TableKind, header: u64) -> bool {
    if !path.is_file() {
        return false;
    }
    // `spent.body` is sparse: its header names an end the file need not reach.
    let file = if kind == rbitcoin_primitives::TableKind::Spent {
        crate::file::TableFile::open_sparse(path, kind)
    } else {
        crate::file::TableFile::open(path, kind)
    };
    match file {
        Ok(file) => file.logical_len() > header,
        Err(_) => unreadable_body_has_payload(path, header),
    }
}

/// A file this open cannot parse. Zeros past `header` are empty-create slack.
/// Any other byte, a file past one page, or a body we cannot read is payload.
fn unreadable_body_has_payload(path: &Path, header: u64) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return true;
    };
    if meta.len() > 4096 {
        return true;
    }
    let Ok(bytes) = std::fs::read(path) else {
        return true;
    };
    let start = usize::try_from(header).unwrap_or(usize::MAX);
    bytes
        .get(start..)
        .is_some_and(|tail| tail.iter().any(|b| *b != 0))
}

fn dir_has_chain_payload(dir: &Path) -> bool {
    let header = crate::file::FILE_HEADER_LEN as u64;
    file_has_payload(
        &dir.join("txid.body"),
        rbitcoin_primitives::TableKind::TxidBody,
        crate::txid_body::TXID_BODY_HEADER,
    ) || file_has_payload(
        &dir.join("txout.body"),
        rbitcoin_primitives::TableKind::TxOut,
        header,
    ) || file_has_payload(
        &dir.join("header.body"),
        rbitcoin_primitives::TableKind::Header,
        header,
    ) || file_has_payload(
        &dir.join("confirmed.body"),
        rbitcoin_primitives::TableKind::Confirmed,
        header,
    ) || file_has_payload(
        &dir.join("seqsigwit.body"),
        rbitcoin_primitives::TableKind::SeqSigWit,
        header,
    ) || file_has_payload(
        &dir.join("spent.body"),
        rbitcoin_primitives::TableKind::Spent,
        header,
    ) || file_has_payload(
        &dir.join("input.body"),
        rbitcoin_primitives::TableKind::Input,
        header,
    )
}

/// A published `guard/` mark names pages a write was changing, so the
/// store is not an untouched first creation. An unreadable mark must reach
/// the caller, not be wiped with the store. Only a missing `guard/` is
/// `Ok(false)`: a directory or entry that cannot be read may hold a mark.
fn has_guard_mark(dir: &Path) -> Result<bool, StoreError> {
    let guard = dir.join(crate::page_guard::GUARD_DIR);
    let rd = match std::fs::read_dir(&guard) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(StoreError::io(&guard, e)),
    };
    for ent in rd {
        let ent = ent.map_err(|e| StoreError::io(&guard, e))?;
        if ent.file_name().to_string_lossy().ends_with(".tmp") {
            continue;
        }
        let kind = ent.file_type().map_err(|e| StoreError::io(ent.path(), e))?;
        if kind.is_file() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn creation_has_chain(layout: &StoreLayout) -> bool {
    dir_has_chain_payload(&layout.dir)
        || (layout.is_split() && dir_has_chain_payload(layout.seqsigwit_dir()))
}

fn incomplete_create_corrupt(msg: &str) -> bool {
    !(msg.starts_with("index refuses")
        || msg.contains("store.secret")
        || msg == PRE22_WIPE
        || msg.contains("pre-schema-15"))
}

fn replaces_incomplete_first_creation(err: &StoreError) -> bool {
    match err {
        StoreError::Io { source, .. } => matches!(
            source.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::UnexpectedEof
        ),
        StoreError::BadMagic | StoreError::BadKind { .. } => true,
        StoreError::Layout(msg) => msg.contains("scripthash body layout mixed or incomplete"),
        StoreError::Corrupt(msg) => incomplete_create_corrupt(msg),
        _ => false,
    }
}

/// Publish store `meta` at the current [`SCHEMA_VERSION`] by a synced rename.
///
/// The first create writes it last, and a schema rewrite replaces it. Either
/// way a crash leaves the old name or the whole new file, never a short one.
/// The rename survives a crash before a witness cut: a 26 `meta` next to an
/// empty witness locator is what an older binary truncates.
#[doc(hidden)]
pub fn write_meta(dir: &Path) -> Result<(), StoreError> {
    write_meta_at(dir, SCHEMA_VERSION)
}

/// [`write_meta`] at `version`.
fn write_meta_at(dir: &Path, version: u16) -> Result<(), StoreError> {
    let mut bytes = Vec::with_capacity(STORE_MAGIC.len() + 2);
    bytes.extend_from_slice(&STORE_MAGIC);
    bytes.extend_from_slice(&version.to_le_bytes());
    crate::file::write_synced_tmp_rename(&dir.join("meta"), &bytes)
}

#[doc(hidden)]
pub fn unlink_leftover_spent_off(dir: &Path) -> Result<(), StoreError> {
    let path = dir.join("spent.off");
    if !path.exists() {
        return Ok(());
    }
    if path.is_dir() {
        std::fs::remove_dir_all(&path).map_err(|e| StoreError::io(&path, e))?;
    } else {
        std::fs::remove_file(&path).map_err(|e| StoreError::io(&path, e))?;
    }
    rbitcoin_log::warn!("store: dropping leftover spent.off (schema 22 uses create.loc)");
    Ok(())
}

/// Copy armed page images back before trim or the tip walk. Every mark lives
/// in the hot store directory: the cold directory holds only appends, which
/// need none. The header marks are replayed by the header table open.
#[doc(hidden)]
pub fn restore_open_marks(layout: &StoreLayout) -> Result<(), StoreError> {
    restore_hot_marks(&layout.dir)
}

fn restore_hot_marks(path: &Path) -> Result<(), StoreError> {
    crate::page_guard::restore_store_group(path, crate::page_guard::CLASS_C_MARK)?;
    crate::scripthash::retire_leftover_sh_marks(path)?;
    Ok(())
}

/// Open the scripthash table, or create it. A rebuild a restore asked for
/// discards the index first. A dirty index that does not decode (`Corrupt`,
/// or `BadMagic` from a torn first sector), or that lacks a file, is a write
/// a crash cut: it is untrusted anyway, so request the rebuild and start
/// empty instead of failing the store open. Any other I/O error stops open.
fn open_scripthash(path: &Path, scale: HeadScale) -> Result<ScriptHashTable, StoreError> {
    crate::scripthash::discard_index_for_rebuild(path)?;
    if !path.join("scripthash.body").exists() {
        return ScriptHashTable::create_with_scale(path, scale);
    }
    let cut = |e: &StoreError| match e {
        StoreError::Corrupt(_) | StoreError::BadMagic => true,
        StoreError::Io { source, .. } => source.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    };
    match ScriptHashTable::open_with_scale(path, scale) {
        Err(e) if cut(&e) && crate::scripthash::sh_dirty_marked(path) => {
            rbitcoin_log::warn!("store: dirty scripthash index does not open ({e}); rebuilding it");
            crate::scripthash::mark_sh_rebuild(path)?;
            crate::scripthash::discard_index_for_rebuild(path)?;
            ScriptHashTable::create_with_scale(path, scale)
        }
        other => other,
    }
}

#[doc(hidden)]
pub fn open_layout_refuse_old(path: &Path, meta_ver: u16) -> Result<(), StoreError> {
    // Only meta 24/25 names 96-byte rows. The conversion renames the
    // rewritten body into place before any meta write.
    if (24..=25).contains(&meta_ver) {
        HeaderTable::rewrite_v24_body_to_88(path)?;
    }
    unlink_leftover_spent_off(path)?;
    Ok(())
}

#[doc(hidden)]
pub fn drop_unread_store_leftovers(path: &Path) {
    let leftover_epoch = path.join("archive_epoch");
    if leftover_epoch.exists() {
        rbitcoin_log::warn!(
            "store: dropping leftover archive_epoch (unread dual-path leftover; schema 17 does not keep it)"
        );
        let _ = std::fs::remove_file(&leftover_epoch);
    }
    let leftover_wire = path.join("wire");
    if leftover_wire.exists() {
        rbitcoin_log::warn!("store: dropping leftover store/wire (unused; body queue is RAM-only)");
        let _ = std::fs::remove_dir_all(&leftover_wire);
        let _ = std::fs::remove_file(&leftover_wire);
    }
    if crate::sp_tweaks::SpTweaksTable::discard_legacy_files(path) {
        rbitcoin_log::warn!(
            "store: dropping leftover sp_tweaks.idx/body files \
             (schema 17 uses segmented dirs; --sp-tweaks backfill regenerates)"
        );
    }
}

/// Open `scripthash` and `header_txs`, creating either one when its body
/// file is missing.
fn open_or_create_scripthash_header_txs(
    path: &Path,
    head_scale: HeadScale,
) -> Result<(ScriptHashTable, HeaderTxsTable), StoreError> {
    let scripthash = open_scripthash(path, head_scale)?;
    let header_txs = if path.join("header_txs_first.body").exists() {
        HeaderTxsTable::open(path)?
    } else {
        HeaderTxsTable::create(path)?
    };
    Ok((scripthash, header_txs))
}

/// Runs right after the spend delta published its adoption of a pre-30
/// `spent.body` (#2038). Before it a crash opens as pre-30 and adopts
/// again. After it no schema-29 binary may open the datadir: its spend
/// writes would land in a page log the published delta ignores. The 29
/// files go once `meta` 30 is durable.
///
/// `meta` is current before the hole cut's flush arms the first mark.
/// Only after the adoption: before it, a 31 `meta` beside a populated
/// `spent.body` with no `spent.delta/` refuses.
fn finish_spend_delta_adoption(
    path: &Path,
    meta_ver: u16,
    confirmed: &ConfirmedTable,
    hole_cut: bool,
) -> Result<(), StoreError> {
    open_layout_rewrite_current(path, meta_ver)?;
    crate::spend_pages_v29::remove(path)?;
    if hole_cut {
        confirmed.flush()?;
    }
    Ok(())
}

#[doc(hidden)]
pub fn drop_leftover_tx_height(path: &Path) {
    let leftover_h = path.join("tx_height.body");
    if leftover_h.exists() {
        rbitcoin_log::info!(
            "store: dropping leftover tx_height.body (schema 16 uses a RAM fence from header_txs)"
        );
        let _ = std::fs::remove_file(&leftover_h);
    }
}

/// The last schema before the spend delta. Open moves an older `meta` here
/// before any table rewrite, so every binary older than that refuses the
/// datadir, and to [`SCHEMA_VERSION`] only once the spend delta has adopted
/// the old `spent.body` ([`open_layout_rewrite_current`]).
const SCHEMA_BEFORE_SPEND_DELTA: u16 = 29;

/// Per-tx, per-vout active confirmed spender `(spending_fk, height)` returned
/// by [`Store::read_active_spenders_in_fk_span`].
pub type ActiveSpendersSpan = Vec<Vec<Option<(Fk, u32)>>>;

enum ActiveSpenderSlot {
    None,
    Multi,
    Active(Fk, u32),
}

fn collect_span_slots(
    ranges: &[(u64, u64, u32)],
    start: usize,
    end: usize,
) -> (Vec<(usize, u32)>, Vec<u64>) {
    let mut coords = Vec::new();
    let mut abs_list = Vec::new();
    for (k, &(off, len, n_out)) in ranges.iter().enumerate().take(end).skip(start) {
        if len == 0 {
            continue;
        }
        for vout in 0..n_out {
            coords.push((k, vout));
            abs_list.push(crate::tx_table::spent_abs(off, vout));
        }
    }
    (coords, abs_list)
}

fn coalesce_spent_span(
    ranges: &[(u64, u64, u32)],
    start: usize,
    max_span: u64,
) -> (usize, u64, u64) {
    let span_lo = ranges[start].0;
    let mut span_hi = span_lo.saturating_add(ranges[start].1);
    let mut j = start + 1;
    while j < ranges.len() {
        let (off, len, _) = ranges[j];
        if len == 0 {
            j += 1;
            continue;
        }
        if off != span_hi || span_hi.saturating_sub(span_lo).saturating_add(len) > max_span {
            break;
        }
        span_hi = span_hi.saturating_add(len);
        j += 1;
    }
    (j, span_lo, span_hi)
}

fn maybe_mark_sh_v3_upgrade(path: &Path, meta_ver: u16) -> Result<(), StoreError> {
    if meta_ver < 32
        && !crate::scripthash::sh_rebuild_marked(path)
        && crate::scripthash::has_durable_index_on_disk(path)?
    {
        crate::scripthash::mark_sh_v3_upgrade(path)?;
    }
    Ok(())
}

/// `meta` 30 to [`SCHEMA_VERSION`] before open writes anything else. A 30
/// store already has its spend delta, so nothing waits on an adoption, and
/// no page-guard mark is ever on disk beside a `meta` a 30 binary opens.
/// Older `meta` reaches the current schema after the adoption
/// ([`open_layout_rewrite_current`]); open arms no mark before that.
fn open_layout_rewrite_spend_delta(path: &Path, meta_ver: u16) -> Result<(), StoreError> {
    if meta_ver == 30 {
        maybe_mark_sh_v3_upgrade(path, meta_ver)?;
        write_meta(path)?;
    }
    Ok(())
}

/// `meta` to [`SCHEMA_BEFORE_SPEND_DELTA`] when it is older.
#[doc(hidden)]
pub fn open_layout_rewrite_before_spend_delta(
    path: &Path,
    meta_ver: u16,
) -> Result<(), StoreError> {
    if meta_ver < SCHEMA_BEFORE_SPEND_DELTA {
        write_meta_at(path, SCHEMA_BEFORE_SPEND_DELTA)?;
    }
    Ok(())
}

/// `meta` to [`SCHEMA_VERSION`] when it is older. Runs after the tx table
/// opened, so the spend delta's adoption of a pre-30 body is published.
#[doc(hidden)]
pub fn open_layout_rewrite_current(path: &Path, meta_ver: u16) -> Result<(), StoreError> {
    if meta_ver < SCHEMA_VERSION {
        maybe_mark_sh_v3_upgrade(path, meta_ver)?;
        write_meta(path)?;
    }
    Ok(())
}

/// Validate store magic + schema. Returns on-disk version when openable.
#[doc(hidden)]
pub fn check_meta(dir: &Path) -> Result<u16, StoreError> {
    let path = dir.join("meta");
    let bytes = std::fs::read(&path).map_err(|e| StoreError::io(&path, e))?;
    if bytes.len() < 6 {
        return Err(StoreError::Corrupt("meta too short"));
    }
    if bytes[0..4] != STORE_MAGIC {
        return Err(StoreError::BadMagic);
    }
    let ver = u16::from_le_bytes([bytes[4], bytes[5]]);
    if ver < 22 {
        return Err(StoreError::Corrupt(PRE22_WIPE));
    }
    if !schema_file_openable(ver) {
        return Err(StoreError::BadSchema(ver));
    }
    Ok(ver)
}

/// One wipe-and-IBD line for every store `meta` older than schema 22.
pub const PRE22_WIPE: &str = "schema before 22 refuses this datadir; wipe datadir and redo IBD";
