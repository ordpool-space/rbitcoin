//! Disconnect unlink for one scripthash.
//!
//! Tip creates are a suffix of the key. An extent drops that suffix from the
//! tail pages. The old page image is saved first, then the new tail is written,
//! then the head. A crash before the undo record is cleared restores the old
//! tail and the old head word on open.

use super::{
    sh_page_as_array, sh_page_chunk_ranges, sh_page_extent, sh_page_next,
    sh_page_pack_extent_last_fks, sh_page_pack_fks, write_alloc_header, AllocState, LocatedHome,
    ScriptHashTable, StagedSlabs, StoreError, TableFile, SH_PAGE_SIZE, SH_PAGE_SLAB_CLASS,
};
use crate::file::{BatchSynced, WriteBatch, FILE_HEADER_LEN};
use crate::scripthash_dirty::ShMarked;
use crate::scripthash_layout::ShHeadValue;
use crate::scripthash_pages::{
    sh_page_entries_into, sh_page_extent_creates, sh_page_set_extent_creates, SH_PAGE_DELTA_VER,
    SH_PAGE_EXTENT_VER, SH_PAGE_OFF_VER,
};
use crate::step_proof::HeadsSynced;
use rbitcoin_primitives::{le_u16, le_u64, Fk};
#[cfg(debug_assertions)]
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(debug_assertions)]
thread_local! {
    static WATCH_READABLE: Cell<bool> = const { Cell::new(false) };
    static READABLE_BROKE: Cell<bool> = const { Cell::new(false) };
    static FAIL_NEXT_DEFERRED_FREE: Cell<bool> = const { Cell::new(false) };
}

#[doc(hidden)]
pub const UNDO_AT: usize = 256;
#[doc(hidden)]
pub const UNDO_LEN: usize = 48;
#[doc(hidden)]
pub const UNDO_MAGIC: [u8; 4] = *b"SHUN";

#[doc(hidden)]
pub const HEAD_NONE: u8 = 0;
#[doc(hidden)]
pub const HEAD_MAIN: u8 = 1;
#[doc(hidden)]
pub const HEAD_INGEST: u8 = 2;
#[doc(hidden)]
pub const HEAD_SORTED_OVF: u8 = 3;
#[doc(hidden)]
pub const HEAD_OVF_L1: u8 = 4;

#[doc(hidden)]
pub struct HeadWord {
    pub tag: u8,
    pub index: u16,
    pub off: u64,
    pub old: [u8; 8],
}

#[doc(hidden)]
pub struct UndoRec {
    pub target: u64,
    pub image: u64,
    pub word: Option<HeadWord>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct UnlinkBatch {
    pub rewrites: Vec<DeferredRewrite>,
    pub tails: Vec<DeferredTail>,
    pub main_shards: Vec<usize>,
    pub ovf: bool,
}

#[doc(hidden)]
pub struct DeferredRewrite {
    pub scripthash: [u8; 32],
    pub home: LocatedHome,
    pub new_val: ShHeadValue,
    pub old: ShHeadValue,
    pub removed: u64,
    pub staged: StagedSlabs,
    pub popped: bool,
}

/// A shorter last page for an extent whose head keeps naming that page.
#[doc(hidden)]
pub struct DeferredTail {
    pub scripthash: [u8; 32],
    pub home: LocatedHome,
    pub at: u64,
    pub bytes: Box<[u8; SH_PAGE_SIZE]>,
    pub removed: u64,
}

/// A full-list unlink. The empty head and the page free wait until the
/// confirmed tip shrink is durable.
pub(super) struct PendingEmpty {
    scripthash: [u8; 32],
    home: LocatedHome,
    old: ShHeadValue,
    removed: u64,
    /// Empty head is durable. A retry must not write it again, and a second
    /// defer of this key must not replace the page list.
    head_synced: Option<HeadsSynced>,
    /// Pages still to free. `None` means they have not been read yet.
    pages_left: Option<Vec<(u8, u64)>>,
    /// `live_count` already dropped `removed`. A header retry must not do it again.
    live_applied: bool,
}

pub enum SuffixPlan {
    NotSuffix,
    Absent,
    DropAll {
        removed: u64,
    },
    Rewrite {
        boundary: u64,
        keep: Vec<u64>,
        drop_pages: Vec<u64>,
        base: u64,
        old_n: u32,
        creates: u32,
        removed: u64,
    },
}

impl ScriptHashTable {
    /// Remove `create_tx_fk`s from one scripthash. Duplicate fks count once.
    ///
    /// `Ok(true)` when at least one fk was stored. A pure suffix of an extent
    /// rewrites the tail pages. Any other shape rewrites the key once, and the
    /// previous pages stay readable until the head names the replacement.
    ///
    /// Refused while any empty head is still queued. Disconnect publishes
    /// those through [`Self::commit_deferred_empty_heads`] after the tip flush.
    #[cfg(debug_assertions)]
    pub fn unlink_creates(
        &self,
        scripthash: &[u8; 32],
        create_tx_fks: &[Fk],
    ) -> Result<bool, StoreError> {
        if !self.pending_empty.lock().unwrap().is_empty() {
            return Err(StoreError::Rejected(
                "scripthash unlink while an empty head is still queued",
            ));
        }
        self.dirty_write(|mark| {
            let mut batch = UnlinkBatch::default();
            let changed = self.unlink_one(mark, scripthash, create_tx_fks, &mut batch)?;
            self.finish_unlink_batch(mark, batch)?;
            // The queue was empty on entry, so this publishes only a full drop
            // this call just deferred.
            self.commit_deferred_for(scripthash)?;
            Ok(changed)
        })
    }

    /// Unlink every group, then sync the new chains and heads once before any
    /// replaced page is freed. A full-list drop stays in memory until
    /// [`Self::commit_deferred_empty_heads`]. Groups that name one scripthash
    /// are merged, so each head is rewritten once with every removal.
    pub fn unlink_creates_batch(&self, groups: &[([u8; 32], Vec<Fk>)]) -> Result<(), StoreError> {
        if groups.is_empty() {
            return Ok(());
        }
        let mut merged: BTreeMap<[u8; 32], Vec<Fk>> = BTreeMap::new();
        for (scripthash, fks) in groups {
            merged
                .entry(*scripthash)
                .or_default()
                .extend_from_slice(fks);
        }
        self.dirty_write(|mark| {
            let mut batch = UnlinkBatch::default();
            for (scripthash, fks) in &merged {
                self.unlink_one(mark, scripthash, fks, &mut batch)?;
            }
            self.finish_unlink_batch(mark, batch)
        })
    }

    #[doc(hidden)]
    pub fn unlink_one(
        &self,
        mark: &ShMarked<'_>,
        scripthash: &[u8; 32],
        create_tx_fks: &[Fk],
        batch: &mut UnlinkBatch,
    ) -> Result<bool, StoreError> {
        let mut remove = BTreeSet::new();
        for fk in create_tx_fks {
            if !fk.is_null() {
                remove.insert(fk.0);
            }
        }
        if remove.is_empty() {
            return Ok(false);
        }
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Ok(false);
        };
        if val.is_empty() {
            return Ok(false);
        }
        let ShHeadValue::Extent { last_page } = val else {
            return self.unlink_by_rewrite(scripthash, home, &val, &remove, batch);
        };
        let body = self.body_for(scripthash, super::KeyHome::from(home));
        match plan_extent_suffix(body, last_page, &remove)? {
            SuffixPlan::Absent => Ok(false),
            SuffixPlan::NotSuffix => self.unlink_by_rewrite(scripthash, home, &val, &remove, batch),
            plan => self.apply_suffix_plan(mark, scripthash, home, &val, plan, batch),
        }
    }

    /// Unlink one create_tx_fk. One tx pays a scripthash once, however many
    /// outputs share that script. Disconnect uses [`Self::unlink_creates_batch`].
    #[cfg(debug_assertions)]
    pub fn unlink_create(
        &self,
        scripthash: &[u8; 32],
        create_tx_fk: Fk,
        _vout: u32,
    ) -> Result<bool, StoreError> {
        self.unlink_creates(scripthash, &[create_tx_fk])
    }

    pub fn recover_unlink_undos(&self) -> Result<(), StoreError> {
        for (i, body) in self.bodies.iter().enumerate() {
            self.recover_one_undo(body, &self.allocs[i])?;
        }
        if let (Some(body), Some(mu)) = (&self.ovf_body, &self.ovf_alloc) {
            self.recover_one_undo(body, mu)?;
        }
        Ok(())
    }

    /// Leave a torn last page and an empty head word. Open restores both.
    #[cfg(all(debug_assertions, feature = "testutil"))]
    pub fn test_tear_extent_tail(&self, scripthash: &[u8; 32]) -> Result<(), StoreError> {
        let Some((val, home)) = self.locate_head(scripthash)? else {
            return Err(StoreError::Corrupt("scripthash tear: missing key"));
        };
        let ShHeadValue::Extent { last_page } = val else {
            return Err(StoreError::Corrupt("scripthash tear: not an extent"));
        };
        let body = self.body_for(scripthash, super::KeyHome::from(home));
        let alloc_mu = self.alloc_for(scripthash, super::KeyHome::from(home));
        let mut alloc = alloc_mu.lock().unwrap();
        let word = self.capture_head_word(scripthash, home)?;
        let rec = arm_undo(self, body, &mut alloc, last_page, word)?;
        let mut torn = [0u8; SH_PAGE_SIZE];
        body.read_at(last_page, &mut torn)?;
        torn[0] = 0;
        crate::file::RawWrites::write_at(body, last_page, &torn)?;
        let _ = rec;
        self.unlink_write_home(scripthash, home, &ShHeadValue::Empty)?;
        self.sync_home(home, scripthash)?;
        body.sync_data_only()?;
        Ok(())
    }

    #[cfg(debug_assertions)]
    pub fn watch_readable_during_unlink(&self, on: bool) {
        WATCH_READABLE.with(|c| c.set(on));
        if on {
            READABLE_BROKE.with(|c| c.set(false));
        }
    }

    #[cfg(debug_assertions)]
    pub fn readable_broke(&self) -> bool {
        READABLE_BROKE.with(|c| c.get())
    }

    #[doc(hidden)]
    pub fn unlink_by_rewrite(
        &self,
        scripthash: &[u8; 32],
        home: LocatedHome,
        old: &ShHeadValue,
        remove: &BTreeSet<u64>,
        batch: &mut UnlinkBatch,
    ) -> Result<bool, StoreError> {
        let body = self.body_for(scripthash, super::KeyHome::from(home));
        let mut live = self.collect_entries_from(body, old)?;
        let before = live.len();
        live.retain(|fk| !remove.contains(&fk.0));
        if live.len() == before {
            return Ok(false);
        }
        if live.is_empty() {
            self.defer_full_unlink(scripthash, home, old.clone(), before as u64);
            return Ok(true);
        }
        let alloc_mu = self.alloc_for(scripthash, super::KeyHome::from(home));
        let mut alloc = alloc_mu.lock().unwrap();
        let saved = *alloc;
        let (new_val, staged, popped) = match self.rewrite_entries_for_key(body, &mut alloc, &live)
        {
            Ok(v) => v,
            Err(e) => {
                *alloc = saved;
                return Err(e);
            }
        };
        let removed = (before - live.len()) as u64;
        note_batch_body(self, batch, scripthash, home);
        batch.rewrites.push(DeferredRewrite {
            scripthash: *scripthash,
            home,
            new_val,
            old: old.clone(),
            removed,
            staged,
            popped,
        });
        Ok(true)
    }

    #[doc(hidden)]
    pub fn finish_unlink_batch(
        &self,
        mark: &ShMarked<'_>,
        batch: UnlinkBatch,
    ) -> Result<(), StoreError> {
        self.land_unlink_tails(mark, &batch.tails)?;
        if batch.rewrites.is_empty() {
            return Ok(());
        }
        self.land_unlink_rewrites(mark, &batch)
    }

    /// Write the shorter last pages with one sync per body. No head changes and
    /// no page is freed, so nothing here waits for another key. A crash before
    /// the sync leaves `mark`, and the next open refuses the index.
    fn land_unlink_tails(
        &self,
        mark: &ShMarked<'_>,
        tails: &[DeferredTail],
    ) -> Result<(), StoreError> {
        let mut by_body: BTreeMap<usize, Vec<&DeferredTail>> = BTreeMap::new();
        for tail in tails {
            let body = self.body_for(&tail.scripthash, super::KeyHome::from(tail.home));
            by_body
                .entry(std::ptr::from_ref(body) as usize)
                .or_default()
                .push(tail);
        }
        for group in by_body.values() {
            let home = super::KeyHome::from(group[0].home);
            let body = self.body_for(&group[0].scripthash, home);
            let mut alloc = self.alloc_for(&group[0].scripthash, home).lock().unwrap();
            let mut pages = body.batch();
            for tail in group {
                pages.overwrite(mark, tail.at, &tail.bytes[..])?;
                note_readable(body, tail.at);
            }
            let pages = pages.sync()?;
            let removed = group.iter().map(|tail| tail.removed).sum();
            alloc.live_count = alloc.live_count.saturating_sub(removed);
            write_alloc_header(&pages, &alloc)?;
        }
        Ok(())
    }

    fn land_unlink_rewrites(
        &self,
        mark: &ShMarked<'_>,
        batch: &UnlinkBatch,
    ) -> Result<(), StoreError> {
        let groups = self.rewrite_body_groups(batch);
        let slabs = self.write_rewrite_groups(mark, batch, &groups)?;
        self.stage_unlink_heads(&slabs, batch)?;
        let ingest_synced = batch
            .rewrites
            .iter()
            .any(|job| matches!(job.home, LocatedHome::Main | LocatedHome::Ingest));
        let heads = self.sync_batch_homes(batch)?;
        if ingest_synced {
            if let Some(head) = self.ingest.lock().unwrap().as_ref() {
                head.drop_ahead()?;
            }
        }
        self.free_rewrite_groups(&heads, batch, &groups)
    }

    fn rewrite_body_groups(&self, batch: &UnlinkBatch) -> Vec<(usize, Vec<usize>)> {
        let mut groups: Vec<(usize, Vec<usize>)> = Vec::new();
        for (i, job) in batch.rewrites.iter().enumerate() {
            let body = self.body_for(&job.scripthash, super::KeyHome::from(job.home));
            let key = std::ptr::from_ref(body) as usize;
            if let Some(group) = groups.iter_mut().find(|(id, _)| *id == key) {
                group.1.push(i);
            } else {
                groups.push((key, vec![i]));
            }
        }
        groups
    }

    fn write_rewrite_groups(
        &self,
        mark: &ShMarked<'_>,
        batch: &UnlinkBatch,
        groups: &[(usize, Vec<usize>)],
    ) -> Result<Vec<BatchSynced<'_>>, StoreError> {
        let mut landed = Vec::with_capacity(groups.len());
        for (_, jobs) in groups {
            let first = &batch.rewrites[jobs[0]];
            let body = self.body_for(&first.scripthash, super::KeyHome::from(first.home));
            let popped = jobs.iter().any(|&i| batch.rewrites[i].popped);
            {
                let alloc_mu = self.alloc_for(&first.scripthash, super::KeyHome::from(first.home));
                super::publish_bump(body, &alloc_mu.lock().unwrap())?;
            }
            let slabs = if popped {
                let alloc_mu = self.alloc_for(&first.scripthash, super::KeyHome::from(first.home));
                let alloc = alloc_mu.lock().unwrap();
                let mut header = body.batch();
                header.write_sector(FILE_HEADER_LEN as u64, &super::alloc_header_bytes(&alloc))?;
                drop(alloc);
                let header = header.sync()?;
                let mut writes = body.batch();
                for &i in jobs {
                    batch.rewrites[i]
                        .staged
                        .write_popped(mark, &mut writes, &header)?;
                }
                writes.sync()?
            } else {
                let mut writes = body.batch();
                for &i in jobs {
                    batch.rewrites[i].staged.write_slabs(mark, &mut writes)?;
                }
                let slabs = writes.sync()?;
                let alloc_mu = self.alloc_for(&first.scripthash, super::KeyHome::from(first.home));
                let alloc = alloc_mu.lock().unwrap();
                let header = super::stage_alloc_header(&slabs, &alloc)?;
                drop(alloc);
                header.sync()?
            };
            landed.push(slabs);
        }
        Ok(landed)
    }

    fn stage_unlink_heads(
        &self,
        _slabs: &[BatchSynced<'_>],
        batch: &UnlinkBatch,
    ) -> Result<(), StoreError> {
        let mut ingest_rows = Vec::new();
        for job in &batch.rewrites {
            match job.home {
                LocatedHome::Ingest => {
                    ingest_rows.push((job.scripthash, job.new_val.clone()));
                }
                LocatedHome::Main => {
                    if !self.sorted_main_updated(&job.scripthash, &job.new_val)? {
                        ingest_rows.push((job.scripthash, job.new_val.clone()));
                    }
                }
                LocatedHome::SealedOvf => {
                    self.unlink_write_sealed_ovf(&job.scripthash, &job.new_val)?;
                }
            }
        }
        if ingest_rows.is_empty() {
            return Ok(());
        }
        let g = self.ingest.lock().unwrap();
        let Some(head) = g.as_ref() else {
            return Err(StoreError::Corrupt("scripthash: ingest missing"));
        };
        head.stage_rewrites(&ingest_rows)
    }

    fn free_rewrite_groups(
        &self,
        _heads: &HeadsSynced,
        batch: &UnlinkBatch,
        groups: &[(usize, Vec<usize>)],
    ) -> Result<(), StoreError> {
        for (_, jobs) in groups {
            let first = &batch.rewrites[jobs[0]];
            let body = self.body_for(&first.scripthash, super::KeyHome::from(first.home));
            let alloc_mu = self.alloc_for(&first.scripthash, super::KeyHome::from(first.home));
            let mut alloc = alloc_mu.lock().unwrap();
            let mut links = body.batch();
            for &i in jobs {
                let job = &batch.rewrites[i];
                alloc.live_count = alloc.live_count.saturating_sub(job.removed);
                for &(class, off) in &job.staged.gaps {
                    self.free_slab(&mut links, &mut alloc, class, off)?;
                }
                if let Err(e) = self.free_if_paged(&mut links, &mut alloc, &job.old) {
                    if let Ok(links) = links.sync() {
                        let _ = write_alloc_header(&links, &alloc);
                    }
                    return Err(e);
                }
            }
            write_alloc_header(&links.sync()?, &alloc)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn sync_batch_homes(&self, batch: &UnlinkBatch) -> Result<HeadsSynced, StoreError> {
        let mains = self.flush_main_heads(&batch.main_shards)?;
        let ingest = batch
            .rewrites
            .iter()
            .any(|job| matches!(job.home, LocatedHome::Main | LocatedHome::Ingest));
        let ovf = batch
            .rewrites
            .iter()
            .any(|job| matches!(job.home, LocatedHome::SealedOvf));
        let ingest = if ingest {
            let head = self.ingest.lock().unwrap();
            head.as_ref().map(|h| h.sync_slots()).transpose()?
        } else {
            None
        };
        let sealed = if ovf {
            self.flush_sealed_heads()?
        } else {
            Vec::new()
        };
        Ok(HeadsSynced::new(&mains, ingest.as_slice(), &sealed))
    }

    fn defer_full_unlink(
        &self,
        scripthash: &[u8; 32],
        home: LocatedHome,
        old: ShHeadValue,
        removed: u64,
    ) {
        let mut q = self.pending_empty.lock().unwrap();
        // A retry before the empty head is durable is the same chain. A later
        // chain, queued after that head synced, has to sit beside it or the
        // new pages are never freed.
        if let Some(job) = q
            .iter_mut()
            .find(|job| &job.scripthash == scripthash && job.head_synced.is_none())
        {
            job.home = home;
            job.old = old;
            job.removed = removed;
            job.pages_left = None;
            return;
        }
        q.push(PendingEmpty {
            scripthash: *scripthash,
            home,
            old,
            removed,
            head_synced: None,
            pages_left: None,
            live_applied: false,
        });
    }

    /// True while a full-list unlink is waiting for the tip shrink.
    ///
    /// The disk head may still be the previous value, or it may already be
    /// empty while a free is still queued. Callers that refresh a RAM cache
    /// must treat this as empty.
    pub fn deferred_empty(&self, scripthash: &[u8; 32]) -> bool {
        self.pending_empty
            .lock()
            .unwrap()
            .iter()
            .any(|job| &job.scripthash == scripthash)
    }

    /// Sync empty heads and free their pages. Disconnect calls this after
    /// `flush_confirmed_only` has returned.
    ///
    /// A free that fails after the head sync stays queued. The retry frees
    /// only the pages that are still on the list.
    pub fn commit_deferred_empty_heads(&self) -> Result<(), StoreError> {
        if self.pending_empty.lock().unwrap().is_empty() {
            return Ok(());
        }
        self.dirty_write(|_| self.commit_deferred_empty_heads_marked())
    }

    fn commit_deferred_empty_heads_marked(&self) -> Result<(), StoreError> {
        // Drain the jobs already queued. A failure goes back after that pass,
        // not at the end: the next pop would retry it before any key not yet
        // tried.
        let mut failed = Vec::new();
        let mut first_err = None;
        loop {
            let Some(mut job) = self.pending_empty.lock().unwrap().pop() else {
                break;
            };
            if let Err(e) = self.commit_one_empty(&mut job) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                failed.push(job);
            }
        }
        if !failed.is_empty() {
            let mut q = self.pending_empty.lock().unwrap();
            // Jobs deferred while this pass ran stay at the end, so the next
            // pop sees them before these retries.
            for job in failed.into_iter().rev() {
                q.insert(0, job);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Publish empty heads for `scripthash` only. Jobs for other keys stay queued.
    #[cfg(debug_assertions)]
    fn commit_deferred_for(&self, scripthash: &[u8; 32]) -> Result<(), StoreError> {
        let mine = {
            let mut q = self.pending_empty.lock().unwrap();
            let mut mine = Vec::new();
            let mut keep = Vec::new();
            for job in q.drain(..) {
                if &job.scripthash == scripthash {
                    mine.push(job);
                } else {
                    keep.push(job);
                }
            }
            *q = keep;
            mine
        };
        let mut failed = Vec::new();
        let mut first_err = None;
        for mut job in mine {
            if let Err(e) = self.commit_one_empty(&mut job) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
                failed.push(job);
            }
        }
        if !failed.is_empty() {
            let mut q = self.pending_empty.lock().unwrap();
            for job in failed.into_iter().rev() {
                q.insert(0, job);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn commit_one_empty(&self, job: &mut PendingEmpty) -> Result<(), StoreError> {
        if job.pages_left.is_none() {
            job.pages_left = Some(self.deferred_page_list(job)?);
        }
        self.land_one_empty(job)
    }

    fn land_one_empty(&self, job: &mut PendingEmpty) -> Result<(), StoreError> {
        let body = self.body_for(&job.scripthash, super::KeyHome::from(job.home));
        let heads = match job.head_synced {
            Some(heads) => heads,
            None => {
                self.unlink_write_home(&job.scripthash, job.home, &ShHeadValue::Empty)?;
                *job.head_synced
                    .insert(self.sync_home(job.home, &job.scripthash)?)
            }
        };
        let mut pages = job.pages_left.take().unwrap_or_default();
        let alloc_mu = self.alloc_for(&job.scripthash, super::KeyHome::from(job.home));
        let mut alloc = alloc_mu.lock().unwrap();
        let mut links = body.batch();
        let mut next = 0;
        while next < pages.len() {
            let (class, off) = pages[next];
            if let Err(e) = self.free_deferred_page(&heads, &mut links, &mut alloc, class, off) {
                job.pages_left = Some(pages.split_off(next));
                return Err(e);
            }
            next = next.saturating_add(1);
        }
        job.pages_left = Some(Vec::new());
        if !job.live_applied {
            alloc.live_count = alloc.live_count.saturating_sub(job.removed);
            job.live_applied = true;
        }
        write_alloc_header(&links.sync()?, &alloc)
    }

    /// Page offsets, read before any freelist write. A later free error
    /// retries this list instead of walking a page that is already a freelist link.
    fn deferred_page_list(&self, job: &PendingEmpty) -> Result<Vec<(u8, u64)>, StoreError> {
        let body = self.body_for(&job.scripthash, super::KeyHome::from(job.home));
        match &job.old {
            ShHeadValue::Extent { last_page } => {
                let first = super::paged_first_from_last(body, *last_page)?;
                let mut pages = Vec::new();
                super::follow_page_chain(body, first, super::SH_PAGE_CHAIN_MAX, |_body, off| {
                    pages.push((SH_PAGE_SLAB_CLASS, off));
                    Ok(())
                })?;
                Ok(pages)
            }
            ShHeadValue::Slab { class, off, .. } => Ok(vec![(*class, *off)]),
            _ => Ok(Vec::new()),
        }
    }

    fn free_deferred_page(
        &self,
        _heads: &HeadsSynced,
        links: &mut WriteBatch<'_>,
        alloc: &mut AllocState,
        class: u8,
        off: u64,
    ) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        if FAIL_NEXT_DEFERRED_FREE.with(|c| c.replace(false)) {
            return Err(StoreError::Corrupt("scripthash deferred free failed"));
        }
        self.free_slab(links, alloc, class, off)
    }

    /// The next deferred page free fails once, before the freelist changes.
    #[cfg(debug_assertions)]
    pub fn fail_next_deferred_free() {
        FAIL_NEXT_DEFERRED_FREE.with(|c| c.set(true));
    }

    fn apply_suffix_plan(
        &self,
        mark: &ShMarked<'_>,
        scripthash: &[u8; 32],
        home: LocatedHome,
        old: &ShHeadValue,
        plan: SuffixPlan,
        batch: &mut UnlinkBatch,
    ) -> Result<bool, StoreError> {
        match plan {
            SuffixPlan::DropAll { removed } => {
                self.defer_full_unlink(scripthash, home, old.clone(), removed);
                Ok(removed > 0)
            }
            SuffixPlan::Rewrite {
                boundary,
                keep,
                drop_pages,
                base,
                old_n,
                creates,
                removed,
            } => {
                let body = self.body_for(scripthash, super::KeyHome::from(home));
                let alloc_mu = self.alloc_for(scripthash, super::KeyHome::from(home));
                let mut alloc = alloc_mu.lock().unwrap();
                let old_last = match old {
                    ShHeadValue::Extent { last_page } => *last_page,
                    _ => boundary,
                };
                let extent_n = new_extent_n(base, old_n, boundary);
                let creates = new_creates(creates, removed);
                let pack = BoundaryPack {
                    base,
                    extent_n,
                    boundary,
                    creates,
                };
                let mut gaps = Vec::new();
                let prepared = prepare_boundary(self, body, &mut alloc, &pack, &keep, &mut gaps)?;
                if prepared.new_last == old_last && drop_pages.is_empty() {
                    batch.tails.push(DeferredTail {
                        scripthash: *scripthash,
                        home,
                        at: prepared.at,
                        bytes: Box::new(prepared.bytes),
                        removed,
                    });
                    return Ok(true);
                }
                let new_head = Some(ShHeadValue::extent(prepared.new_last));
                super::publish_bump(body, &alloc)?;
                if boundary != old_last {
                    let page = retired_head_page(&pack)?;
                    self.commit_tail_page(
                        mark,
                        body,
                        &mut alloc,
                        scripthash,
                        home,
                        TailWrite {
                            target: old_last,
                            bytes: &page,
                            new_head: None,
                            head_page: old_last,
                            removed: 0,
                            _extra: None,
                        },
                    )?;
                }
                let extra = match prepared.extra {
                    Some((off, bytes)) => {
                        let mut page = body.batch();
                        page.overwrite(mark, off, &bytes)?;
                        Some(page.sync()?)
                    }
                    None => None,
                };
                let heads = self.commit_tail_page(
                    mark,
                    body,
                    &mut alloc,
                    scripthash,
                    home,
                    TailWrite {
                        target: prepared.at,
                        bytes: &prepared.bytes,
                        new_head,
                        head_page: old_last,
                        removed,
                        _extra: extra.as_ref(),
                    },
                )?;
                let mut links = body.batch();
                for off in drop_pages {
                    self.free_unnamed(&heads, &mut links, &mut alloc, SH_PAGE_SLAB_CLASS, off)?;
                }
                for (class, off) in gaps {
                    self.free_slab(&mut links, &mut alloc, class, off)?;
                }
                write_alloc_header(&links.sync()?, &alloc)?;
                drop(alloc);
                Ok(true)
            }
            SuffixPlan::Absent | SuffixPlan::NotSuffix => Ok(false),
        }
    }

    #[doc(hidden)]
    pub fn commit_tail_page(
        &self,
        mark: &ShMarked<'_>,
        body: &TableFile,
        alloc: &mut AllocState,
        scripthash: &[u8; 32],
        home: LocatedHome,
        write: TailWrite<'_>,
    ) -> Result<HeadsSynced, StoreError> {
        let mut tail = body.batch();
        tail.overwrite(mark, write.target, write.bytes)?;
        let tail = tail.sync()?;
        note_readable(body, write.head_page);
        let heads = match write.new_head {
            Some(val) => {
                let heads = self.name_tail(&tail, scripthash, home, &val)?;
                if let ShHeadValue::Extent { last_page } = val {
                    note_readable(body, last_page);
                }
                heads
            }
            None => HeadsSynced::head_unchanged(),
        };
        alloc.live_count = alloc.live_count.saturating_sub(write.removed);
        Ok(heads)
    }

    fn name_tail(
        &self,
        _tail: &BatchSynced<'_>,
        scripthash: &[u8; 32],
        home: LocatedHome,
        val: &ShHeadValue,
    ) -> Result<HeadsSynced, StoreError> {
        self.unlink_write_home(scripthash, home, val)?;
        self.sync_home(home, scripthash)
    }

    /// Free a page no durable head names any more.
    fn free_unnamed(
        &self,
        _heads: &HeadsSynced,
        links: &mut WriteBatch<'_>,
        alloc: &mut AllocState,
        class: u8,
        off: u64,
    ) -> Result<(), StoreError> {
        self.free_slab(links, alloc, class, off)
    }

    /// Returns the batch that links the image page, for the header that names
    /// it.
    fn rollback_undo<'b>(
        &self,
        body: &'b TableFile,
        alloc: &mut AllocState,
        rec: &UndoRec,
    ) -> Result<WriteBatch<'b>, StoreError> {
        let target = restore_page(body, rec)?;
        if let Some(word) = &rec.word {
            self.restore_head_word(word)?;
        }
        clear_undo_keep_image(&target, alloc)?;
        let mut links = body.batch();
        self.free_slab(&mut links, alloc, SH_PAGE_SLAB_CLASS, rec.image)?;
        Ok(links)
    }

    #[doc(hidden)]
    pub fn recover_one_undo(
        &self,
        body: &TableFile,
        alloc_mu: &std::sync::Mutex<AllocState>,
    ) -> Result<(), StoreError> {
        let Some(rec) = read_undo(body)? else {
            return Ok(());
        };
        let mut alloc = alloc_mu.lock().unwrap();
        let links = self.rollback_undo(body, &mut alloc, &rec)?;
        write_alloc_header(&links.sync()?, &alloc)?;
        body.sync_data_only()?;
        Ok(())
    }

    #[doc(hidden)]
    pub fn capture_head_word(
        &self,
        scripthash: &[u8; 32],
        home: LocatedHome,
    ) -> Result<Option<HeadWord>, StoreError> {
        let hk = super::head_key_from_full(scripthash);
        match home {
            LocatedHome::Main => {
                let si = self.shard_index(scripthash);
                if let Some(slot) = self.sorted_main.get(si) {
                    let g = slot.read().unwrap();
                    if let Some(h) = g.as_ref() {
                        if let Some(off) = h.value_word_offset(&hk)? {
                            let old = h.read_value_word(off)?;
                            return Ok(Some(HeadWord {
                                tag: HEAD_MAIN,
                                index: si as u16,
                                off,
                                old,
                            }));
                        }
                    }
                }
                self.capture_ingest_word(scripthash)
            }
            LocatedHome::Ingest => self.capture_ingest_word(scripthash),
            LocatedHome::SealedOvf => {
                let g = self.sealed_ovf.lock().unwrap();
                for (i, h) in g.iter().enumerate().rev() {
                    if let Some(off) = h.value_word_offset(&hk)? {
                        let old = h.read_value_word(off)?;
                        return Ok(Some(HeadWord {
                            tag: HEAD_SORTED_OVF,
                            index: i as u16,
                            off,
                            old,
                        }));
                    }
                }
                drop(g);
                if let Some(l1) = self.ovf_l1.lock().unwrap().as_ref() {
                    if let Some(off) = l1.head.value_word_offset(&hk)? {
                        let old = l1.head.read_value_word(off)?;
                        return Ok(Some(HeadWord {
                            tag: HEAD_OVF_L1,
                            index: 0,
                            off,
                            old,
                        }));
                    }
                }
                Ok(None)
            }
        }
    }

    #[doc(hidden)]
    pub fn capture_ingest_word(
        &self,
        scripthash: &[u8; 32],
    ) -> Result<Option<HeadWord>, StoreError> {
        let ingest = self.ingest.lock().unwrap();
        let Some(ingest) = ingest.as_ref() else {
            return Ok(None);
        };
        let Some(off) = ingest.value_word_offset(scripthash)? else {
            return Ok(None);
        };
        let old = ingest.read_value_word(off)?;
        Ok(Some(HeadWord {
            tag: HEAD_INGEST,
            index: 0,
            off,
            old,
        }))
    }

    #[doc(hidden)]
    pub fn restore_head_word(&self, word: &HeadWord) -> Result<(), StoreError> {
        match word.tag {
            HEAD_NONE => Ok(()),
            HEAD_MAIN => {
                let si = usize::from(word.index);
                let Some(slot) = self.sorted_main.get(si) else {
                    return Err(StoreError::Corrupt("scripthash undo: main shard missing"));
                };
                let g = slot.read().unwrap();
                let Some(h) = g.as_ref() else {
                    return Err(StoreError::Corrupt("scripthash undo: main head missing"));
                };
                h.write_value_word(word.off, &word.old)?;
                h.flush().map(drop)
            }
            HEAD_INGEST => {
                let ingest = self.ingest.lock().unwrap();
                let Some(ingest) = ingest.as_ref() else {
                    return Err(StoreError::Corrupt("scripthash undo: ingest missing"));
                };
                ingest.write_value_word(word.off, &word.old)?;
                ingest.flush().map(drop)
            }
            HEAD_SORTED_OVF => {
                let g = self.sealed_ovf.lock().unwrap();
                let Some(h) = g.get(usize::from(word.index)) else {
                    return Err(StoreError::Corrupt("scripthash undo: ovf head missing"));
                };
                h.write_value_word(word.off, &word.old)?;
                h.flush().map(drop)
            }
            HEAD_OVF_L1 => {
                let g = self.ovf_l1.lock().unwrap();
                let Some(l1) = g.as_ref() else {
                    return Err(StoreError::Corrupt("scripthash undo: ovf l1 missing"));
                };
                l1.head.write_value_word(word.off, &word.old)?;
                l1.head.flush().map(drop)
            }
            _ => Err(StoreError::Corrupt("scripthash undo: bad head tag")),
        }
    }

    #[doc(hidden)]
    pub fn sync_home(
        &self,
        home: LocatedHome,
        scripthash: &[u8; 32],
    ) -> Result<HeadsSynced, StoreError> {
        match home {
            LocatedHome::Main => {
                let main = self.flush_main_heads(&[self.shard_index(scripthash)])?;
                let ingest = self.ingest.lock().unwrap();
                let ingest = ingest.as_ref().map(|h| h.flush()).transpose()?;
                Ok(HeadsSynced::new(&main, ingest.as_slice(), &[]))
            }
            LocatedHome::Ingest => {
                let g = self.ingest.lock().unwrap();
                let Some(h) = g.as_ref() else {
                    return Err(StoreError::Corrupt("scripthash: ingest missing"));
                };
                Ok(HeadsSynced::new(&[], &[h.flush()?], &[]))
            }
            LocatedHome::SealedOvf => Ok(HeadsSynced::new(&[], &[], &self.flush_sealed_heads()?)),
        }
    }
}

#[doc(hidden)]
pub struct PreparedTail {
    pub at: u64,
    pub bytes: [u8; SH_PAGE_SIZE],
    pub new_last: u64,
    pub extra: Option<(u64, [u8; SH_PAGE_SIZE])>,
}

#[doc(hidden)]
pub struct BoundaryPack {
    pub base: u64,
    pub extent_n: u32,
    pub boundary: u64,
    pub creates: u32,
}

#[doc(hidden)]
pub struct TailWrite<'a> {
    pub target: u64,
    pub bytes: &'a [u8; SH_PAGE_SIZE],
    pub new_head: Option<ShHeadValue>,
    /// Page the head names while `target` is written.
    pub head_page: u64,
    pub removed: u64,
    /// The page `bytes` links to, when this write adds one.
    pub _extra: Option<&'a BatchSynced<'a>>,
}

/// A shorter extent for the page the head already names.
///
/// The page stays `ver=2` and empty. Readers follow the predecessor's
/// `next` onto it and stop, so a later rewrite of that predecessor is
/// not an interior-link break.
fn retired_head_page(pack: &BoundaryPack) -> Result<[u8; SH_PAGE_SIZE], StoreError> {
    let mut page = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut page, &[], pack.base, pack.extent_n, 0)?;
    sh_page_set_extent_creates(&mut page, pack.creates);
    Ok(page)
}

#[doc(hidden)]
pub fn prepare_boundary(
    table: &ScriptHashTable,
    body: &TableFile,
    alloc: &mut AllocState,
    pack: &BoundaryPack,
    keep: &[u64],
    gaps: &mut Vec<(u8, u64)>,
) -> Result<PreparedTail, StoreError> {
    if keep.is_empty() {
        return Err(StoreError::Corrupt("scripthash suffix keep is empty"));
    }
    let fks: Vec<Fk> = keep.iter().copied().map(Fk).collect();
    let chunks = sh_page_chunk_ranges(&fks)?;
    if chunks.len() > 2 {
        return Err(StoreError::Corrupt(
            "scripthash suffix keep exceeds two pages",
        ));
    }
    if chunks.len() == 1 {
        let mut page = [0u8; SH_PAGE_SIZE];
        sh_page_pack_extent_last_fks(&mut page, keep, pack.base, pack.extent_n, 0)?;
        sh_page_set_extent_creates(&mut page, pack.creates);
        return Ok(PreparedTail {
            at: pack.boundary,
            bytes: page,
            new_last: pack.boundary,
            extra: None,
        });
    }
    let (s0, e0) = chunks[0];
    let (s1, e1) = chunks[1];
    let tail_off = table.alloc_page(body, alloc, gaps)?;
    let mut tail = [0u8; SH_PAGE_SIZE];
    sh_page_pack_extent_last_fks(&mut tail, &keep[s1..e1], pack.base, pack.extent_n, 0)?;
    sh_page_set_extent_creates(&mut tail, pack.creates);
    let mut mid = [0u8; SH_PAGE_SIZE];
    sh_page_pack_fks(&mut mid, &keep[s0..e0], tail_off)?;
    Ok(PreparedTail {
        at: pack.boundary,
        bytes: mid,
        new_last: tail_off,
        extra: Some((tail_off, tail)),
    })
}

#[doc(hidden)]
pub fn new_extent_n(base: u64, old_n: u32, boundary: u64) -> u32 {
    if old_n == 0
        || base == 0
        || boundary < base
        || !(boundary - base).is_multiple_of(SH_PAGE_SIZE as u64)
    {
        return old_n;
    }
    let idx = (boundary - base) / SH_PAGE_SIZE as u64;
    let end =
        base.saturating_add(u64::from(old_n.saturating_sub(1)).saturating_mul(SH_PAGE_SIZE as u64));
    if boundary <= end && idx < u64::from(u32::MAX) {
        (idx as u32).saturating_add(1)
    } else {
        old_n
    }
}

#[doc(hidden)]
pub fn new_creates(old: u32, removed: u64) -> u32 {
    old.saturating_sub(u32::try_from(removed).unwrap_or(u32::MAX))
}

#[doc(hidden)]
pub fn plan_extent_suffix(
    body: &TableFile,
    last_page: u64,
    remove: &BTreeSet<u64>,
) -> Result<SuffixPlan, StoreError> {
    if remove.is_empty() {
        return Ok(SuffixPlan::Absent);
    }
    let last = read_page(body, last_page)?;
    let Some((base, old_n)) = sh_page_extent(sh_page_as_array(&last)?)? else {
        return Err(StoreError::Corrupt("scripthash extent last page not ver=2"));
    };
    let creates = sh_page_extent_creates(sh_page_as_array(&last)?);
    let mut off = last_page;
    let mut dropped_pages = Vec::new();
    let mut found = BTreeSet::new();
    let cap = remove.len().saturating_add(2);
    for _ in 0..cap {
        let page = read_page(body, off)?;
        let fks = page_fks(&page)?;
        if fks.is_empty() {
            let Some(pred) = predecessor(body, base, old_n, off)? else {
                return if found.is_empty() {
                    Ok(SuffixPlan::Absent)
                } else {
                    Ok(SuffixPlan::DropAll {
                        removed: found.len() as u64,
                    })
                };
            };
            if pred == off {
                return Err(StoreError::Corrupt("scripthash extent empty tail loops"));
            }
            dropped_pages.push(off);
            off = pred;
            continue;
        }
        let first = fks[0].0;
        let mut keep = Vec::new();
        let mut dropped_here = Vec::new();
        for fk in &fks {
            if remove.contains(&fk.0) {
                dropped_here.push(fk.0);
            } else {
                keep.push(fk.0);
            }
        }
        if let Some(max_keep) = keep.iter().copied().max() {
            if dropped_here.iter().any(|&d| d < max_keep) {
                return Ok(SuffixPlan::NotSuffix);
            }
        }
        found.extend(dropped_here.iter().copied());
        if !keep.is_empty() {
            if remove.iter().any(|r| *r < first && !found.contains(r)) {
                return Ok(SuffixPlan::NotSuffix);
            }
            if found.is_empty() {
                return Ok(SuffixPlan::Absent);
            }
            return Ok(SuffixPlan::Rewrite {
                boundary: off,
                keep,
                drop_pages: dropped_pages,
                base,
                old_n,
                creates,
                removed: found.len() as u64,
            });
        }
        dropped_pages.push(off);
        let more_below = remove.iter().any(|r| *r < first && !found.contains(r));
        if !more_below {
            return finish_dropped_page(
                body,
                base,
                old_n,
                creates,
                off,
                dropped_pages,
                found.len() as u64,
            );
        }
        let Some(pred) = predecessor(body, base, old_n, off)? else {
            return if found.is_empty() {
                Ok(SuffixPlan::Absent)
            } else {
                Ok(SuffixPlan::DropAll {
                    removed: found.len() as u64,
                })
            };
        };
        off = pred;
    }
    Ok(SuffixPlan::NotSuffix)
}

#[doc(hidden)]
pub fn finish_dropped_page(
    body: &TableFile,
    base: u64,
    old_n: u32,
    creates: u32,
    off: u64,
    dropped_pages: Vec<u64>,
    removed: u64,
) -> Result<SuffixPlan, StoreError> {
    let Some(pred) = predecessor(body, base, old_n, off)? else {
        return Ok(SuffixPlan::DropAll { removed });
    };
    let pred_page = read_page(body, pred)?;
    let pred_fks = page_fks(&pred_page)?;
    if pred_fks.is_empty() {
        return Err(StoreError::Corrupt(
            "scripthash extent predecessor page is empty",
        ));
    }
    Ok(SuffixPlan::Rewrite {
        boundary: pred,
        keep: pred_fks.iter().map(|fk| fk.0).collect(),
        drop_pages: dropped_pages,
        base,
        old_n,
        creates,
        removed,
    })
}

/// The page whose `next` names `page` in an extent list, or `None` when
/// `page` is the first page or is not on the list.
///
/// `old_n` is the extent's page count from its last page. A page inside the
/// extent is found by its geometric neighbour. A linked tail page hangs off
/// the extent's last page, so the walk starts there, not at `base`, and
/// costs the tail's length instead of the whole extent. When `extent_n` is
/// inflated (a page glued after a linked tail) the tail is not reachable
/// from that page, and the walk falls back to `base`.
///
/// The neighbour check and the walk from the extent's last page are both
/// shortcuts, and either can land on a freed page. An inflated `extent_n`
/// can outlive the page it names: a suffix unlink frees that page and keeps
/// `extent_n`. Freeing writes an 8-byte freelist link over the page header,
/// and the link reads back as a `next` that can name any page, `page`
/// included. So a shortcut accepts only pages that pass [`live_page_fks`]
/// with create ids rising into `page`; on anything else, or a miss, the walk
/// from `base` decides, and its errors are returned. A false rejection costs
/// that walk, never a wrong predecessor.
#[doc(hidden)]
pub fn predecessor(
    body: &TableFile,
    base: u64,
    old_n: u32,
    page: u64,
) -> Result<Option<u64>, StoreError> {
    let step = SH_PAGE_SIZE as u64;
    if page >= base.saturating_add(step) && (page - base).is_multiple_of(step) {
        let pred = page - step;
        if pred >= base {
            let prev = read_page(body, pred)?;
            if sh_page_next(sh_page_as_array(&prev)?)? == page
                && neighbour_links_live(body, &prev, page)
            {
                return Ok(Some(pred));
            }
        }
    }
    if base == 0 {
        return Ok(None);
    }
    if old_n > 1 {
        let extent_last = base.saturating_add(u64::from(old_n - 1).saturating_mul(step));
        if extent_last != page && extent_last.saturating_add(step) <= body.logical_len() {
            if let Some(pred) = shortcut_walk_to(body, extent_last, page) {
                return Ok(Some(pred));
            }
        }
    }
    Ok(walk_to(body, base, page)?.flatten())
}

/// The entries of a page that can sit on a live list: a current page
/// version (`ver` 1 or 2) whose entries decode. `None` otherwise, as for a
/// freed page: a page-aligned freelist link always puts 0 in `ver`.
fn live_page_fks(bytes: &[u8; SH_PAGE_SIZE]) -> Option<Vec<Fk>> {
    if !matches!(
        bytes[SH_PAGE_OFF_VER],
        SH_PAGE_DELTA_VER | SH_PAGE_EXTENT_VER
    ) {
        return None;
    }
    let mut fks = Vec::new();
    sh_page_entries_into(bytes, &mut fks).ok()?;
    Some(fks)
}

/// Whether the neighbour page `prev`, whose `next` names `page`, is a live
/// list page whose create ids sit below `page`'s, as readers require.
fn neighbour_links_live(body: &TableFile, prev: &[u8; SH_PAGE_SIZE], page: u64) -> bool {
    let Some(prev_fks) = live_page_fks(prev) else {
        return false;
    };
    let Ok(bytes) = read_page(body, page) else {
        return false;
    };
    let mut page_fks = Vec::new();
    if sh_page_entries_into(&bytes, &mut page_fks).is_err() {
        return false;
    }
    match (prev_fks.last(), page_fks.first()) {
        (Some(last), Some(first)) => last.0 < first.0,
        _ => true,
    }
}

/// The shortcut walk from an extent's last page: the page before `page`, or
/// `None` to fall back to the walk from `base`. Every page on the path must
/// pass [`live_page_fks`] and its create ids must rise past the previous
/// page's. Anything else, an error, a loop or a miss returns `None`.
fn shortcut_walk_to(body: &TableFile, from: u64, page: u64) -> Option<u64> {
    let mut prev = None;
    let mut prev_last_fk: Option<u64> = None;
    let mut cur = from;
    let mut seen = std::collections::HashSet::new();
    for _ in 0..super::SH_PAGE_CHAIN_MAX {
        if !seen.insert(cur) {
            return None;
        }
        let bytes = read_page(body, cur).ok()?;
        let fks = live_page_fks(&bytes)?;
        if let (Some(last), Some(first)) = (prev_last_fk, fks.first()) {
            if first.0 <= last {
                return None;
            }
        }
        if let Some(last) = fks.last() {
            prev_last_fk = Some(last.0);
        }
        if cur == page {
            return prev;
        }
        let next = sh_page_next(sh_page_as_array(&bytes).ok()?).ok()?;
        if next == 0 {
            return None;
        }
        prev = Some(cur);
        cur = next;
    }
    None
}

/// Follow `next` from `from` to `page`. `Some(prev)` when `page` is reached
/// (`prev` is `None` when `page == from`), `None` when the list ends first.
fn walk_to(body: &TableFile, from: u64, page: u64) -> Result<Option<Option<u64>>, StoreError> {
    let mut prev = None;
    let mut cur = from;
    let mut seen = std::collections::HashSet::new();
    for _ in 0..super::SH_PAGE_CHAIN_MAX {
        if cur == page {
            return Ok(Some(prev));
        }
        if !seen.insert(cur) {
            return Err(StoreError::Corrupt(
                "scripthash extent predecessor walk loops",
            ));
        }
        let page_bytes = read_page(body, cur)?;
        let next = sh_page_next(sh_page_as_array(&page_bytes)?)?;
        if next == 0 {
            return Ok(None);
        }
        prev = Some(cur);
        cur = next;
    }
    Err(StoreError::Corrupt(
        "scripthash extent predecessor walk ran away",
    ))
}

#[doc(hidden)]
pub fn read_page(body: &TableFile, off: u64) -> Result<[u8; SH_PAGE_SIZE], StoreError> {
    let mut page = [0u8; SH_PAGE_SIZE];
    body.read_at(off, &mut page)?;
    Ok(page)
}

#[doc(hidden)]
pub fn page_fks(page: &[u8; SH_PAGE_SIZE]) -> Result<Vec<Fk>, StoreError> {
    let mut out = Vec::new();
    sh_page_entries_into(page, &mut out)?;
    Ok(out)
}

/// Current builds only recover such a record. This plants one.
#[cfg(all(debug_assertions, feature = "testutil"))]
fn arm_undo(
    table: &ScriptHashTable,
    body: &TableFile,
    alloc: &mut AllocState,
    target: u64,
    word: Option<HeadWord>,
) -> Result<UndoRec, StoreError> {
    let old_page = read_page(body, target)?;
    let mut gaps = Vec::new();
    let image = table.alloc_page(body, alloc, &mut gaps)?;
    super::publish_bump(body, alloc)?;
    // The undo record is in the allocator header, so its sync covers the gap
    // links that header names too.
    let mut writes = body.batch();
    for (class, off) in gaps {
        table.free_slab(&mut writes, alloc, class, off)?;
    }
    crate::file::RawWrites::write_at(body, image, &old_page)?;
    // The image and the header are different blocks. Publish SHUN only after
    // the image is durable, or recovery copies an unwritten page onto the tail.
    let image_synced = writes.sync()?;
    let rec = UndoRec {
        target,
        image,
        word,
    };
    persist_undo(body, alloc, Some((&rec, &image_synced)))?;
    body.sync_data_only()?;
    Ok(rec)
}

#[doc(hidden)]
pub fn restore_page<'f>(body: &'f TableFile, rec: &UndoRec) -> Result<BatchSynced<'f>, StoreError> {
    let image = read_page(body, rec.image)?;
    let mut target = body.batch();
    target.write_replayed(rec.target, &image)?;
    target.sync()
}

#[doc(hidden)]
pub fn clear_undo_keep_image(
    restored: &BatchSynced<'_>,
    alloc: &AllocState,
) -> Result<(), StoreError> {
    let body = restored.file();
    persist_undo(body, alloc, None)?;
    body.sync_data_only()?;
    Ok(())
}

#[doc(hidden)]
pub fn note_batch_body(
    table: &ScriptHashTable,
    batch: &mut UnlinkBatch,
    scripthash: &[u8; 32],
    home: LocatedHome,
) {
    match home {
        LocatedHome::Main => {
            let si = table.shard_index(scripthash);
            if !batch.main_shards.contains(&si) {
                batch.main_shards.push(si);
            }
        }
        LocatedHome::Ingest | LocatedHome::SealedOvf => batch.ovf = true,
    }
}

#[doc(hidden)]
pub fn note_readable(body: &TableFile, last_page: u64) {
    #[cfg(debug_assertions)]
    if WATCH_READABLE.with(|c| c.get()) && super::collect_extent_then_tail(body, last_page).is_err()
    {
        READABLE_BROKE.with(|c| c.set(true));
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = (body, last_page);
    }
}

#[doc(hidden)]
pub fn persist_undo(
    body: &TableFile,
    alloc: &AllocState,
    undo: Option<(&UndoRec, &BatchSynced<'_>)>,
) -> Result<(), StoreError> {
    let mut buf = vec![0u8; UNDO_AT + UNDO_LEN];
    fill_alloc_prefix(&mut buf, alloc);
    if let Some((rec, image)) = undo {
        if !std::ptr::eq(body, image.file()) {
            return Err(StoreError::Corrupt(
                "invariant: scripthash undo image of another body",
            ));
        }
        encode_undo(&mut buf[UNDO_AT..], rec)?;
    }
    body.write_sector(FILE_HEADER_LEN as u64, &buf)
}

#[doc(hidden)]
pub fn fill_alloc_prefix(buf: &mut [u8], state: &AllocState) {
    buf[0..4].copy_from_slice(&super::SH_ALLOC_MAGIC);
    buf[4..6].copy_from_slice(&super::SH_ALLOC_VERSION.to_le_bytes());
    buf[8..16].copy_from_slice(&state.live_count.to_le_bytes());
    buf[16..24].copy_from_slice(&state.bump.to_le_bytes());
    let mut off = 24usize;
    for h in &state.free_head {
        if off + 8 > UNDO_AT {
            break;
        }
        buf[off..off + 8].copy_from_slice(&h.to_le_bytes());
        off += 8;
    }
}

#[doc(hidden)]
pub fn encode_undo(buf: &mut [u8], rec: &UndoRec) -> Result<(), StoreError> {
    if buf.len() < UNDO_LEN {
        return Err(StoreError::Corrupt("scripthash undo record short"));
    }
    buf[..4].copy_from_slice(&UNDO_MAGIC);
    let word = rec.word.as_ref();
    buf[4] = word.map(|w| w.tag).unwrap_or(HEAD_NONE);
    buf[6..8].copy_from_slice(&word.map(|w| w.index).unwrap_or(0).to_le_bytes());
    buf[8..16].copy_from_slice(&rec.target.to_le_bytes());
    buf[16..24].copy_from_slice(&rec.image.to_le_bytes());
    buf[24..32].copy_from_slice(&word.map(|w| w.off).unwrap_or(0).to_le_bytes());
    buf[32..40].copy_from_slice(word.map(|w| &w.old).unwrap_or(&[0u8; 8]));
    Ok(())
}

#[doc(hidden)]
pub fn read_undo(body: &TableFile) -> Result<Option<UndoRec>, StoreError> {
    let mut buf = [0u8; UNDO_LEN];
    let at = FILE_HEADER_LEN as u64 + UNDO_AT as u64;
    if body.logical_len() < at + UNDO_LEN as u64 {
        return Ok(None);
    }
    body.read_at(at, &mut buf)?;
    if buf[..4] != UNDO_MAGIC {
        return Ok(None);
    }
    let tag = buf[4];
    let index = le_u16!(buf, 6);
    let target = le_u64!(buf, 8);
    let image = le_u64!(buf, 16);
    let head_off = le_u64!(buf, 24);
    let mut old = [0u8; 8];
    old.copy_from_slice(&buf[32..40]);
    if target == 0
        || image == 0
        || !target.is_multiple_of(SH_PAGE_SIZE as u64)
        || !image.is_multiple_of(SH_PAGE_SIZE as u64)
        || image >= body.logical_len()
        || target >= body.logical_len()
    {
        return Err(StoreError::Corrupt("scripthash undo record is not a page"));
    }
    let word = if tag == HEAD_NONE {
        None
    } else {
        Some(HeadWord {
            tag,
            index,
            off: head_off,
            old,
        })
    };
    Ok(Some(UndoRec {
        target,
        image,
        word,
    }))
}
