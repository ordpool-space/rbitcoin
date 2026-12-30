# Crash recovery and reorg semantics (store)

Hard kills (`kill -9`) and tip disconnects are normal. **Corrupt Class A / Class C
payloads are not repaired in-process** — reindex / redo IBD. Derived `tx.head` in
the **current** layout that is unreadable (truncated sealed MPHF, empty/short
`meta`, segment files with no `meta`, other open errors) **rebuilds from Class A**
when bodies exist. A crash during that rebuild leaves no `meta`, so the next open
wipes the directory and rebuilds again. Leftover
**prior layouts** (fuse8 v1, flat `tx.head.meta`) still **refuse**.

## Store integrity: what a crash can and cannot do

This is the guarantee the rest of this page implements. It assumes fail-stop
hardware and correct software. A crash is a stop, not a silent hardware fault.
A flipped historical byte is
[`106`](./external_findings/106-historical-bitrot.md), not a crash.

**Authoritative state.** Class A bodies, the Class C tip (`confirmed[]`,
`header_txs_*`, `strong_tx`), and the spend delta plus `spent.body` are the
store's own state. An index that can be rebuilt from Class A is not: `tx.head`
(from `txid.body`), scripthash (from Class A), and silent-payment tweaks (from a
Class A backfill). `header.head` is an index too, but it has no rebuild path
and is listed below. The mempool sidecar is separate: RAM is its source of
truth, open keeps a readable prefix, and Class A cannot restore an unconfirmed
transaction.

**What open trusts.**

- Small markers (`meta`, `tip_seal`, `spend_durable`, `class_a.synced`) are
  whole because each is a synced temp file renamed over the old one.
  `tip_seal` only lowers a tip; it never raises one.
- Class A keeps the highest create a durable `header_txs` range or
  `class_a.synced` names, not the last bytes it finds. An append writes past
  the committed end; under the sector rule the sectors it shares with
  committed rows land unchanged, and the barrier is the stem sync. No release wrote
  `tear_guard/` or `{stem}.kept`, but a pre-0.10 master build did. Open
  refuses such a datadir with `Corrupt` and leaves the images on disk: the
  guard may be the only copy of a page, so this binary must not read the
  stems and call a zero a create. Open the datadir once with 0.10, which
  replays the images and removes them, then open it here.
- Class C `confirmed[]`, `header_txs_*`, and `strong_tx` share one synced
  `store/guard/class_c` mark of the intended 4 KiB pages before an in-place
  write, and open copies its images back before reading those tables. An
  array flush always images page 0, because it rewrites the length there even
  when a shrink writes no slot or empties the table. Open refuses a legacy
  `confirmed.body.ahead` or `header_txs_*.body.ahead` instead of restoring it.
- `header.body` only appends: rows, then length, each synced before the
  head insert. Only the first append arms `store/guard/header.body`, an empty
  flag, because open refuses an empty head beside body rows. One
  `header.head` generation uses `store/guard/header.head`. Its `.mlt` only
  appends, and the rows and length are synced before that mark arms. Open
  copies every named image before reading those files, and refuses a legacy
  `header.head*.ahead`.
- The scripthash ingest head writes its own synced `*.ahead` image, and open
  restores it the same way.
- A `txstat` stamp writes no image (the sector rule, below). Open refuses any
  entry named `txstat.body.ahead`, or one it cannot stat, instead of
  replaying it.
- `confirmed[]` has no null slot below the tip open keeps: the lower of the
  tip and the sealed tip, less a trailing null run. A binary without the
  image rewrote the 4 KiB block that holds that tip on every barrier, so
  Store open cuts the tip below a null in that block. It refuses a null
  anywhere else before it builds the fence: a torn page comes back from its
  image, so such a null is not crash damage. The fix is a reindex. The cut
  stays in RAM until the spend delta has adopted a pre-30 `spent.body`: its
  flush is a mark, which moves `meta` to 31, and a 31 datadir with a
  populated body and no `spent.delta/` refuses. A stop before that flush
  cuts again at the next open.
- The tip window re-reads every height above the durable marker `D`
  (`(D, tip]`) and at least the last six. A missing marker walks from genesis.
  A stored mismatch shrinks the tip to the last good height. An OS or
  completion-session read error stops open at that read and does not treat it
  as a bad block; a preceding trailing-null trim or `tip_seal` clamp may
  already be persisted.
- A fold over a page `spent.body` already holds is not trusted as found: the
  composed page is written to a synced `spent.delta/fold` before `spent.body`,
  and open copies that file again below the published end. The delta's own
  files are append-only and publish by a commit rename.
- `tx.head` rebuilds from `txid.body`; scripthash rebuilds from Class A on a
  detected corrupt read; silent-payment tweaks have a Class A backfill. Block
  filters have no read-triggered rebuild: a corrupt filter read returns an
  error to its caller. Scripthash damage that open cannot parse still refuses
  (see Thin scripthash).

**The guarantee, for the guarded state.** A crash leaves a prefix of a state
that existed: every row open keeps was durable before the crash, and the tip
is never advanced before the Class A bodies, headers, strong bits, and
`header_txs` range it names are written. The tip may be lower than the last
in-process tip; that is lost progress, not a wrong chain. Open does not invent
a height, a tx range, or a spend from a partially written block: it re-reads
the window, rebuilds a derived index from Class A, or cuts the tail.

## Two doors

**The sector rule.** The store assumes the device writes a 512-byte sector
whole or not at all, and that nothing below the filesystem re-encodes data in
larger units (for example dm-crypt with a 4 KiB sector on a 512-byte disk, or
a RAID 5/6 stripe without a write journal). The kernel writes a whole page
back, but a sector whose bytes did not change lands unchanged. A crash can
therefore leave any subset of the changed sectors new. A write needs no mark
when every such subset is a state open accepts. Two shapes always pass:

- An append: every byte is at or past the committed end, including bytes that
  share the committed tail block. It is synced before the length that names
  it is published, so a torn append is bytes open does not read.
- A write inside one sector, such as the 8-byte length at offset 8 or a
  `txstat` cell. It lands old or new. On a file whose commit a mark is
  protecting, it still has to be inside that mark's pages: it may belong to
  that commit, and open would roll the mark back around it.

**The small-write rule.** The sector rule covers a crash. A running process
has a second assumption: a write of a few bytes inside one sector is never
left half applied. `handle_pwrite_all` retries a short `pwrite` for the
bytes it did not write, so a cell can only stay half new if the kernel takes
part of it and the retry then fails, or the process stops between the two
writes. A crash there keeps the half-new cell on the device, so open relies
on this rule as well as the sector rule. The 8-byte length at offset 8 and
the `txstat` cells rely on it, and a half-new `txstat` cell still decodes.
Linux shortens a write at a file-size limit (`RLIMIT_FSIZE`) before it
copies, interior overwrites included, so the one software way to split an
aligned 8- or 16-byte field is a limit set to a byte offset inside it. A
limit in whole KiB, as `ulimit -f` and systemd `LimitFSIZE=` set it, cannot
split such a field, and the node sets none. A copy-on-write filesystem out
of space has not been shown to split one. A drive that tears inside a
sector can, and is outside the device contract below.

This is the assumption storage engines with a single-sector commit record
make and do not guard in software. PostgreSQL keeps `pg_control` within
`PG_CONTROL_MAX_SAFE_SIZE` (512 bytes) so one `write()` updates it, and
reports any short write as an error
([`pg_control.h`](https://doxygen.postgresql.org/pg__control_8h_source.html),
[ENOSPC](https://wiki.postgresql.org/wiki/ENOSPC)). LMDB writes its meta
page in place and relies on 512-byte sector atomicity, placing the txnid last
so a meta page cut short is ignored
([openldap-devel](https://www.openldap.org/lists/openldap-devel/201410/msg00004.html)).
SQLite assumes less: a sector write may be partial but is linear, and it
journals whole sectors instead
([psow](https://sqlite.org/psow.html),
[atomic commit](https://www.sqlite.org/atomiccommit.html)).

**The order is a type.** A write that names bytes needs a sync before it, and
the compiler checks that. A sync of a table file returns `Synced`
(`crates/rbitcoin-store/src/file/synced.rs`). Only the sync functions can make
one, and the write that names the bytes takes it, or a proof made from it: an
append's length, the scripthash free-list header, an undo record, a `txstat`
overflow slot, a shard's pack mark, and a spend delta commit. A step that
syncs several files returns its own proof, and the next step takes that: Class
A and headers before the Class C barrier, the barrier before `tip_seal`, a
spend delta commit before `spend_durable`. Leaving out the sync, or moving it
below the write, does not compile.

The type proves that a sync came first, not that it came after the bytes. A
proof does not expire when the file is written again, so a sync moved above
its last write still compiles. `WriteBatch` closes that where one function
owns the writes and the sync: `commit_appends`, a new scripthash body or head,
scripthash slabs, free-list links, tail pages and undo images, and
`txstat.ovf` blobs. The sync consumes the batch, whatever names its bytes
takes the `BatchSynced` it returns, and a length it publishes is the end the
batch reached. A write that does not go through the batch is still not
checked. A step that syncs several files builds its proof (`HeadsSynced`,
`ClassCSynced`, `MarkCleared`, `ListRowsSynced`, in `step_proof.rs`) from the
result of each sync, so dropping one of those results does not compile. The
proof does not say how many files the step should have synced: an empty list
is accepted, for a commit that wrote no head file of that kind. A step with no
sync or no mark to show uses a named constructor (`head_unchanged`,
`nothing_pending`, `no_mark`, `all_clean`). The tests and the write probe
below still check both.

An overwrite of durable bytes takes proof that a mark is set:
`TableFile::overwrite` takes the `Armed` that `arm_page_guard_group` returns,
or the `ShMarked` that a commit under `scripthash.dirty` is handed. Clearing a
page mark uses up its `Armed`. A `ShMarked` borrows the scope that keeps a
flush or a wipe from clearing `scripthash.dirty`. The proof does not say that
the mark covers the page: the armed-page check and the write probe still do
that. A write with no mark says why it is safe by the function it calls
(`file/write.rs`): `write_unnamed` (nothing durable names the bytes), `append`
(Class A, past the durable end), `write_sector` and `write_cells` (the sector
rule), `write_replayed` (open writes them again from a synced copy),
`write_checked` (every read checks them), `publish_len_unsynced` (open does
not trust the length yet) and `cut_to`. The compiler does not check those
reasons. A debug build checks the sector, the append offset and the cut. The
plain in-place write is private to `file`.

Two marks have no sync to show, because they name state read from disk: the
`tip_seal` open writes after its tip walk, and the
`.packed` marks open adds for shards an older build finished.

**The device the rules need.** Both rules describe an SSD that does two
things: it keeps every write a completed flush acknowledged, and it writes
each logical block whole or not at all when power fails. NVMe states the
second per command. Identify Controller reports the power-fail atomic write
unit as `AWUPF`, counted in logical blocks from zero, and a write of at most
that many blocks lands whole; every controller covers at least one block,
512 bytes or 4 KiB by namespace format
([NVMe atomic writes](https://blogs.oracle.com/linux/nvme-atomic-write-with-qemu),
[FAST '25](https://www.usenix.org/conference/fast25/presentation/jeon)).
The kernel writes dirty pages back in commands of one page or more, so a
command, including an append that shares its tail block with committed rows,
can be larger than that unit. The specification promises nothing for such a
command, and the sector rule then rests on the drive keeping each block it
carries old or new. A 4 KiB format makes each block a whole page; for a
command above `AWUPF` the sector rule still depends on the drive keeping
each block old or new, so the format is not a substitute for that behavior.
Prefer a 4 KiB format where the drive offers one. `nvme id-ctrl` shows `awupf`; `nvme id-ns` lists the formats, and
`nvme format --lbaf` changes it and erases the namespace.

The flush is where consumer drives differ. In a 2022 test that wrote,
flushed, and then cut power, the Samsung 970 EVO Plus 2TB and the WD Red
SN700 1TB kept every flushed write. The SK hynix Gold P31 2TB and the
Sabrent Rocket 512GB lost flushed data
([Tom's Hardware](https://www.tomshardware.com/news/sk-hynix-sabrent-rocket-ssds-data-loss),
[GIGAZINE](https://gigazine.net/gsc_news/en/20220224-ssd-cache-risk-data-loss/)).
A drive that loses flushed data breaks every rule in this file, not only
the sector rule, as it would for any database. Older SATA consumer drives
were also seen to tear a single block on power loss
([Zheng et al., FAST '13](https://www.usenix.org/conference/fast13/understanding-robustness-ssds-under-power-fault)).
Drives with power-loss protection, which most enterprise and data-center
models have, meet both requirements by design.

The spend delta asks less of the device than these rules do. It never
writes a 4 KiB block that holds bytes its commit names, so a block torn to
zeroes loses nothing ([107](./external_findings/107-torn-spend-page.md)).
That margin stays for the delta's I/O shape. The rest of the store does not
rely on it. On a device that can tear a block it did not finish writing, a
torn tail block can change committed rows an append shares it with, not
only cut them. Open catches that for `txid.body` rows in the blocks tip
revalidation rechecks (it recomputes each merkle root) and for header rows
near the tip (rehashed against the parent); elsewhere a changed row can be
served. A torn page 0 is refused only when its magic, schema or kind bytes
tore: a torn length that stays aligned and inside the file is trusted.

Any other write that changes committed bytes in more than one sector goes
through `page_guard`. The writer stores an image of every page that
write will touch, syncs that mark, writes the live bytes, syncs them, then
removes the mark. Open copies the images back while the mark is there, and
accepts the live pages only after the mark is gone. Restore copies each
image verbatim and does not check its kind, so the writer picks the
outcome: a backward mark holds pre-images and a crash rolls the write back;
a forward mark holds the finished pages and a crash completes the write.
Each mark's doc names its kind. The committed end is the durable header
length, not a RAM high-water. Removing or rewriting a mark syncs `guard/`.
When that sync fails, the files the change dropped refuse writes below their
committed end and new arms until the process restarts: a crash can bring the
old mark back, and a later sync that succeeds is not trusted to have made
the change durable.

A live mark owns every byte on the pages it images, appends included.
Restore writes whole pages, so an append that shares an imaged page rolls
back or completes with the mark, and it is durable only once the mark is
cleared. While the mark is live, the length that names such an append has
to sit on a page the same mark images, so it rolls back or completes with
the bytes. A leading header keeps that length at offset 8 on page 0, which
the sector rule above already keeps inside the mark. No length in a file
outside the mark, and no trailing footer past the committed end, may name
it.

**The marks.** `confirmed.body`, `header_txs_*`, and `strong_tx` use
`store/guard/class_c`. `header.body` is an append: rows, then length, each
synced before the head insert. Open indexes the rows the head does not name.
The first append alone arms the empty `store/guard/header.body` flag.
`header.head` uses `store/guard/header.head`. `header.head.mlt` is an append:
rows, then length, each synced before the head mark arms. A new head
generation, its `.mlt`, and their directory are synced at create, before any
mark can arm over them: the first insert keeps the length, so its mark does
not image page 0, and a restore recreates a lost name from the images alone.
`spent.ovf` appends past its durable length and publishes the length only at
a spend checkpoint or flush, after the nodes are synced. Its header and
directory entry are synced at create, before store `meta`. A `spent.ovf`
whose header reads zero (cut before that sync, by an older build) is created
again at open when no `spend_durable` marker exists: `spent.body` names a
spender only through a checkpoint commit, which flushes `spent.ovf` first.
With a marker, open refuses. A scripthash body is created with its alloc
page synced, then its length synced; a body whose length is the bare header
(cut between the two) is set up empty at open, unless `scripthash.dirty`
is present, where open leaves it to the rebuild. A scripthash write, including an
in-place slab and a head word, takes no mark: it runs under
`scripthash.dirty`, and after a crash inside it a start with the index on
refuses until the index is rebuilt. A `txstat` stamp
needs no mark: each cell and block slot sits inside one sector, and the stamp
is synced. Block-filter and silent-payment tweak puts are appends: bytes,
then lengths, body before idx, each synced, with no mark. A new segment
pair's names are synced before any length; Windows cannot sync a directory,
so there NTFS metadata journaling carries them. Open drops a newest pair
missing one file, and the index re-derives those heights. The mempool flush
appends its body the same way, then uses `mempool/guard/flush` for slots and
`meta`.
`tx.head` `*.mlt` is renamed into place, and the segment meta bit says the
file must exist. A strong bit a fence run names is set again by
`restore_strong_from_fence`.

The scripthash index is still gated. An append marks only for its commit
and its seal, then removes `scripthash.dirty` once that commit is synced,
unless an earlier unlink still owes a flush:
payloads, every head word the commit wrote, the free-list links, and the
alloc header that names those frees. The clear syncs `scripthash.body`,
`scripthash.head`, and `scripthash.ovf` before it unlinks the mark. Sorting
and seeding do not mark. A stage that moves a body allocator and then fails
holds the mark until a wipe. A flush waits while that stage has not
published the move or put the words back, so it cannot store those words
with no mark. An unlink or a deferred empty-head commit
still leaves the mark until a full synced `ScriptHashTable::flush`. A later
append or seal does not clear that mark. That flush removes the mark only
when no write started since its sync began, and
never a mark that was present at open or that a failed write left. A clean
shutdown of a dirty index runs that flush. `scripthash.include_hwm` still
advances only after the flush, so a lagging watermark replays a published
append as a no-op. The cold build and pack paths do not mark: an unsealed
shard is untrusted until its pack mark, and its keys stay in ingest or
overflow until then. The seal syncs the shard body (data, length, and alloc
header) before it
writes the mark, so a marked shard never names chains the device lacks. A start with `--sh-index` that finds the file refuses and names the fix:
`RBITCOIN_SH_FORCE_REBUILD=1` (or the `scripthash.rebuild` and degraded
markers) wipes the index at open and removes the file, or start without
`--sh-index`. There is no clean-close gate and no whole-store snapshot, so a
Class B/C decode error after a crash can be crash damage rather than a
hardware fault: the scripthash path marks the index degraded and rebuilds,
while a Class A read error stops open. A design that needs one auditable
"closed cleanly" predicate, or a whole-store restore, needs a snapshot instead.

**The write probe.** CI runs the test suite with the `write-probe` feature
on `rbitcoin-store`. Every TableFile write below a file's durable end
(the bulk body path included), and every length publish the length and
footer writers name as one, is logged by class: a fresh file, pages a mark
images, one sector (or a length that shares sector 0 with every byte it
names), or a length published before or after its bytes were synced. A
payload range counts as unsynced until a sync that began after it landed
returns. A length that does not grow rewrites durable bytes, so it is
classed like an in-place write: a mark's pages, one sector, or several. A
length that names bytes on pages the file's live mark images, when that
mark does not image the length too, is `LEN_ON_MARK`: a restore rewrites
those pages from the mark's images and keeps the length, so whether the
named bytes survive depends on what the mark holds. It is never safe by
structure. A length whose own write (a trailing footer) spans two sectors
with no mark over it is `LEN_MULTI_SECTOR`, even when the bytes it names
are synced: the footer itself can land torn. A trailing table
opened from disk starts from its footer as its durable end. Every length
end a crash can leave counts: the last one a sync covered, each one written
since, and a leading header's end on file. A payload below the longest
overwrites bytes some outcome names, so neither an unsynced shrink nor a
later unsynced length hides an earlier one; a write that failed adds no
end. A length is judged from the longest end too. Only the header of a file
this process created and never synced is `CREATE`; a sync the debug build
skipped records nothing.
Files outside any store are logged as fixtures; a split store's cold
index directories (`blockfilter.*`, `sp_tweaks.*`) and the Class A stems
keep their class. `scripts/write-probe-classify.py` passes the classes that
are safe by structure and fails CI on any other entry without a reviewed reason in
its rule list: a Class A length past the synced floor, the `spent.body`
fold that open replays, a hash-checked filter repair, and the few writes a
dirty flag or a fresh file covers. A new writer that needs a new rule gets
one in the same change, with its reason. A log the probe cannot append to
fails the test that wrote it.

## Tip as commit point

Best-chain views ignore uncommitted Class C state:

| Write order (confirm **write** thread) | Role |
|-------------------------------------------|------|
| 0. Structural spentness / maturity / subsidy | No durable tip write yet |
| 1. `strong_tx` (L2 RAM) | May lead tip after kill **before** barrier |
| 2. Height-fence extend (RAM), then `confirmed[]` tip advance (L2 RAM) | In-process commit |
| 3. **`flush_class_c_tip`** (Class A `sync_data`, then headers, `strong_tx`, `header_txs`, `confirmed[]` last) | **Durability barrier**. IBD runs it on `rbtc-tip-flush` ([Flush](#flush)) |
| 3b. Scripthash write-behind enqueue | After tip. Direct IBD defers SH until tip entry |
| 4. Body-queue dequeue for those heights | Only after confirm-write returns Ok. In IBD the barrier may still be running |
| 5. Spend annotations (Direct) | After tip. A missing slot is unspent until open replays from the marker |

`is_confirmed_strong(tx)` ⇔ strong ∧ height fence contains the fk. Queries that mean “on best chain” use this (or equivalent). Confirmed-tx **API** readers pin that tip (`Query::pin_chain_view` / `still_live`) and retry on disconnect rather than pausing the writer — [`concurrency.md`](./concurrency.md#confirmed-tx-readers-pin--retry-not-a-lock).

On open (in order):

0. Store open restores `store/guard/class_c`, then cuts the tip below a null `confirmed[]` slot in the block that holds the sealed tip, or refuses a null slot anywhere else below it (What open trusts, above). The header table open that follows restores `store/guard/header.head` before it reads the head. A `store/guard/header.body` flag lets an empty head sit beside body rows. Open indexes the rows the head does not name, and removes the flag only after `header.head` durably names them, so an open that stops in between reads it again.
1. Soft `store/tip_seal` (if present): clamp confirmed tip that advanced without a complete barrier seal. This runs before the trailing-null trim, so a null run the clamp leaves on top is trimmed too.
2. **Tip-window revalidate** (Core `-checkblocks`, default 6, `0` = all): first drop any trailing null `confirmed[]` slots (HWM ahead of last real tip), then the last N confirmed heights — `prev_fk`/hash chain, `header_txs` range bounds, merkle root from `txid.body`, and parent edges on `input`. The walk does not reject a height for a missing strong bit: open sets every strong bit a fence run names before the walk, and again after a shrink. The walk logs `store: tip revalidate <lo>..=<tip>` before the first height and a progress line every 10 seconds. For each create in a checked block, `input` must be stamped, the edge count must match the `seqsigwit` input count (skipped under `--prune-seqsigwit`), the first tx must be the only coinbase edge, and every other edge must name an existing create with an in-range vout. A missing `spend_durable` file is the whole chain (`n == 0`): nothing has been device-flushed, and a matching last 6 heights is not a proof. A present marker widens any other window to at least 6 and far enough to cover `(D, tip]`. `checkblocks=0` stays the whole chain. On failure: clear bad Class A association and/or shrink tip to last good height, rebuild the fence, flush confirmed. A read that fails is not a bad block. An OS error or a completion-session fault (anything but a corrupt or missing record, or a stored length past the body read cap) stops open with that error and changes nothing, as Core stops on a block it cannot read. The next start walks the same window. A short new-layout `input` high-water mark is Class A count skew: open truncates the other stems to the stamped input count before this window, so a `header_txs` range past that count shrinks the tip. Open does not stamp `n_in = 0` onto `PREV_ON_INPUTS` creates. A legacy store with no `input` file, or a partial legacy tail whose next record still has an inline prevout, still backfills edges from `seqsigwit`.
3. After that walk, the same clear and restore run again, so a shrink does not leave strong bits off the final fence. `repair_class_c_above_tip` clears bits **not on the fence** via complement ranges (holes + suffix until a zero page) and does **not** walk every set bit. `restore_strong_from_fence` sets a bit a surviving run names. The clear logs `class_c repair cleared= ranges= ms=` even when zero.
4. Replay spend annotations for every height in `(A, tip]` (`spend_durable` annotated-through). A missing file has no device-flushed cursor, so `A = 0` and the chain is rewritten. `finish_post_commit_hashes` is idempotent. Then `sync_data` the replay inputs and publish `A` and durable-through `D` at the surviving tip. The replay logs height progress every 10 seconds.

Between the repair and that replay, open builds the in-process confirmed hash → height map when it is empty. A full `0..=tip` walk logs `query: height index` and a progress line every 10 seconds. Later tip moves extend or shrink that map.

In-process completion-session recover (IBD write/lookup/load/scripts and tip connect) consumes a 1000-height credit and requeues; it does **not** run `repair_class_c_above_tip` (lookup would race the write thread's strong-before-fence window). Abandoned leftover strong is the same as kill-9 and is repaired on the next open. Does **not** truncate Class A. Tip stays the commit point.

Open revalidation runs in `Query::open_or_create` **before** P2P can extend tip.

### L2 write-behind + body queue (phase 6)

- Compact Class C (`confirmed`, `header_txs_*`, `strong_tx`) mutate **RAM only** during the commit batch while a table's body is under the 256 MiB RAM cap. The height fence is RAM-only (derived from those tables).
- A `confirmed` or `header_txs_*` table past that cap is fd-only (`strong_tx` is always in RAM). Its setters write the file during the commit batch, before the connect barrier: each `confirmed[]` `set_many` and each `header_txs` pair put arms its own `guard/class_c` mark, writes, syncs the file, and clears the mark before it returns. A pair put that names new creates goes through `Store::put_header_ranges`, which runs the Class A sync first when the pair is fd-only, so a durable range never names a create the device does not hold.
- **Connect** barrier (`flush_class_c_tip`) writes `strong_tx`, and each RAM-tier `header_txs` column and `confirmed[]`, under one forward `guard/class_c` mark.
  - A kill before the mark is armed leaves those RAM-tier tables old. After it is armed, open restores the imaged pages, so the tip and the other tables move together. A leftover strong bit not on the fence is repaired by `repair_class_c_above_tip`.
  - An fd-only table's values its setter already wrote stay new. A `confirmed[]` entry above `tip_seal` is cut when open clamps the tip to the seal; a strong bit it lacks is set by `restore_strong_from_fence`, and tip revalidation shrinks the tip to the last complete block. A durable fd `header_txs` range above the tip is a Class A body above the tip.
  - Never flush `confirmed` before strong on connect — tip with permanent unstrong txs (repair only clears leftover strong).
- **Disconnect** barrier order (**tip first** — opposite of connect):
  1. SH unlink only (do not unstrong yet).
  2. `confirmed` truncate + fence pop → `flush_confirmed_only` (durable tip shrink).
  3. Then `set_unstrong` → flush strong.
  - Mid-kill after tip shrink: leftover strong is **not on the new fence** → repairable.
  - Never unstrong while tip is still high — permanent unstrong-at-tip.
- Append-only tip extension writes **suffix only**. In-prefix full rewrites residual; tip-last connect + tip-first disconnect + BQ re-drive mitigate. A shrink flush writes a dirty kept prefix, then shortens the file. Disconnect does not store into that prefix, so its flush only shortens.
- Prefer **loss of uncommitted tip progress** over **tip-ahead-of-strong** or **tip-high-with-unstrong**.

## Class A (archive)

- Append-oriented; re-archive is **idempotent** when `header_txs` already present.
- **Never leads tip** on a clean run: Class A is published only on the confirm-write path with tip advance in the same era (no dual-track archive-ahead). A crash between the Class A write and the tip advance can leave bodies above the tip. IBD gets them again through the tip-hole cover.
- Kill mid-archive without a complete body association ⇒ not treated as archived; re-getdata. The locator header length is the create count. Body headers are written in that same commit, and the locator header is last, so a crash can leave a body header ahead of the count. Open truncates that body to the count's stem ends. A body header short of the locator count is the same unpublished tail: the connect barrier syncs Class A before Class C, so no committed row names it. Open keeps the largest create count every body header still covers, and a short `input.body` header cuts `input.loc` to the inputs it covers. The short-input probe runs only inside that covered prefix. An `input` stem whose count passed that prefix is cut to it. Open keeps exactly the creates a durable record names and cuts the rest without reading it. The floor is the highest create a `header_txs` range names, or `class_a.synced`, whichever is higher. Every record that names creates without a `header_txs` range (a spend delta commit, the scripthash `DONE.keys` / `DONE.post` marks, `include_hwm`) goes through `TxTable::sync_class_a_named` first. That call syncs Class A, then publishes `class_a.synced` by synced rename. Each Class A barrier syncs the stems before `class_a.synced`. An append writes past the committed end; under the sector rule the sectors it shares with committed rows land unchanged, so no page image is kept. Open stores and syncs every stem length it changed (the cuts to the floor, the `txstat` fit, and a length clamped to a file shorter than its header) before the first append, so that append writes past the durable end like any other. A still-zero `input.body`, `txstat.*`, `seqsigwit.body`, or `spent.body` tail is data: a coinbase edge, an unstamped txstat cell, an empty seqsigwit pad, and an unspent slot are zero bytes. A failed write in an append (a body, locator, `txid.body`, `txstat`, or `input` row or header) fails that append and sets the latch a failed Class A sync sets: no later append, barrier, or mark runs, and the node stops. A mark therefore never names a create whose header missed, and open fits the archive on restart. Each record names `TxTable::settled_count`, not `count`: an append publishes its bodies and locator before `txid.body`, `txstat`, and `input`, and a spend checkpoint or scripthash pass running beside it must not name that unfinished tail. So every create through the floor is on the device, and nothing durable names one past it. A header can land without its rows, and a zeroed row can still decode (an all-zero input edge is a coinbase edge), so open does not read the tail to decide what to keep. The locators are cut to the floor before any other range read. Open trusts no locator row, overflow row, or checkpoint past the floor: an append writes its rows, then its length in page 0, with no sync between, so a crash can land the length and leave the rows zero or holding what an earlier cut left. The overflow files keep their longest prefix of rows that are non-zero, strictly increasing, and at or below the floor, and cut the rest. A dropped row is read only to decide a refusal; no read serves it, and locator checkpoints past the floor are dropped with their windows. When rows were dropped, open refuses if the prefix lacks a synced row: an overflow slot past the last kept key and at or below the floor, or a dropped row at or below the floor whose key the prefix lacks and whose slot it matches. Neither comes from an unsynced tail, so either means the device lost a synced write. These checks find synced pages the device lost, not synced bytes it changed. A key that reads the next kept row's key keeps the damaged row in that row's place, and the store keeps no checksum to tell the two apart; closing that would read every locator slot below the floor on each open. An overflow file that ends at its prefix gets no slot scan, so a normal open reads no locator slot; a device that lost a synced row together with the length covering it opens, as before this rule, and reads in that create's window report the row missing. The scan runs once, on the open after a crash leaves rows past the prefix, and covers the slots from the last kept key to the floor. `Input::open_through` sizes the body from checkpoints at or below the floor only. A fit below the floor can only come from a binary without this barrier, or a device that lost synced writes. Freeing those numbers would hand them to later transactions under stale spends and scripthash postings, so open refuses and asks for a reindex. The `create.loc` and `seqsigwit.loc` opens refuse before their first cut, and the count repair refuses before it cuts a body, `txid.body`, or `txstat`. Two fits can land before the refusal: the locators cut to the floor, which drops only rows past it, and `input.loc` cut to its own body header. A store with Class C rows and no archive (a fixture) has nothing to refuse over. A `create.loc` count ahead of `seqsigwit.loc`, a short `create.off` / `seqsigwit.off`, a checkpoint longer than its locator, or an overflow row sitting past the overflow header is that unpublished tail and truncates to the last create those files still name. A failed read of the locator slot for a row past the overflow header stops open. `--prune-seqsigwit` stays on the last sealed tip, in tip mode and on the next IBD batch. Disconnecting a block that was never sealed does not move that tip. A short input or locator below a committed create is that same image and refuses. Trailing null `confirmed` slots are not that drop. A Class C image with a tx range and no archive is left in place.

## Spends (v5: annotation on create outputs)

- Sole spender: 8 B slot on **`spent.body`**. Multi: `MULTI_SPENDER` + `spent.ovf` list.
- Class A writes no `spent.body` bytes: an append moves the published end only, and the file is sparse. Every spend is a delta note, and a fold is the only `spent.body` writer; a page no fold wrote is never read and reads zero. A checkpoint seals the open layer under the exclusion confirm and disconnect take (after a disconnect, a note whose spender left the best chain becomes an explicit zero there), appends one record per touched page to the active `spent.delta/seg.<id>`, reclaims the sparsest segments under a live-share threshold of twice the delta's share of `spent.body` (at least 5%; any segment past 50%), folding records that spend at least half their page's unset slots into `spent.body` and carrying the others forward (each page's filled count is in the directory and only a fold changes it, so the decision reads no page), folds a touched page's record that already spends half its unset slots instead of rewriting it, appends its entries as one checksummed batch to `spent.delta/log.<id>` (or writes a new base `idx.<id>` once the log outgrows the old one), and renames `spent.delta/commit` before `spend_durable` advances. No write touches a 4 KiB block holding bytes the commit names: each generation's segment records and log batch start on a fresh block past the segment's header block, a base is never written once named, and no delta table header is rewritten, so a block a crash tears to zeroes loses nothing committed ([107](./external_findings/107-torn-spend-page.md)). A fold composes whole pages over their base, the `spent.body` page a fold wrote or zeroes, never a page the commit does not name, and only takes records sealed at or below the durable marker on pages wholly below the published end, never page 0. A page `spent.body` already holds goes through a synced `spent.delta/fold` first, so a page torn during the copy keeps every slot, including those only `spent.body` held; open copies a leftover `fold` again, below the published end ([107](./external_findings/107-torn-spend-page.md)). A page no fold wrote is written directly: nothing reads it until the commit. Folded segments are unlinked after the commit. RAM changes only after that rename, so a reader sees the sealed notes until the new entries replace them; a rename that landed before an error is installed too, and the next checkpoint syncs the directory again first. A crash before the rename leaves bytes past the committed segment and log ends, and maybe a new base pair the commit does not name; open reads the commit first, ignores the former, deletes the latter and every segment no entry names, and writes nothing to the directory, so nothing a crash left is selected later, even though the next generation reuses the crashed attempt's number. Open trusts the commit's lengths, not the table headers. Readers check the open/sealed maps, one directory entry per page, then `spent.body` only on a page a fold wrote; an explicit zero in the delta hides the body slot. A crash can cut blocks whose spends a commit already holds. Before replay and before any append, even when no block is left, node open runs `keep` over the pages written by generations whose sealed tip is above the recovered tip and lowers that tip, so a create that later takes a cut spender's fk is not read as spending the output. Open also rewrites the page the `spent.body` end straddles as a record over zeroes, so a fold's bytes past a cut end are never read for the creates that take those offsets again. A disconnect drops spenders that left the best chain and lowers the newest ring tip to the new tip, after it releases the utxo view. It does not publish a generation per block. The next checkpoint drops committed spends above that tip. A schema-29 `spent.body` becomes the delta's first generation on open, and the 29 files are removed after that commit; a committed leftover `spend.pages` log is refused (open once with 0.10 to adopt it), and uncommitted images are removed without being read. Superseded delta records are garbage, not read layers.
- Class A writes no spend slot. Every spend, one of an output created earlier in the same block or batch included, is annotated after tip as a delta note; a block connected again from the archive annotates its same-block spends the same way ([116](./external_findings/116-reconnected-in-block-spend.md)). A same-block spend of a parent this batch appended reads nothing: the append gives its range, and its slot is empty because the published end only moves back at open. A parent archived earlier reads its `create.loc` range and its slot, which can hold the note from the block's last connect.
- Annotations may remain after disconnect / for non-strong spenders.
- Best-chain spentness: annotation + `is_confirmed_strong(spender)`.
- Kill-safe for a stale annotation: non-strong fields do not false-positive if the filter is applied.
- A missing annotation is not kill-safe. Open replays `(A, tip]` from the block bodies. When the spend-delta commit's sealed tip is below `A`, replay starts there instead: that commit does not hold the spends between the two, which a copy can leave behind by taking `spent.delta/` before a checkpoint and `spend_durable` after it. A checkpoint with no new notes records that freeze tip on the existing ring entry, so a spend-free tail is not replayed on the next open. An empty checkpoint stays below a pending spend annotate. Notes already in the open map are sealed at the chain tip. Replay then advances `A` only after `sync_data`. `A` never exceeds the in-process tip. After a kill during IBD the file can name every batch committed since the last barrier above the durable tip: a checkpoint publishes `A` up to the in-process tip, and a paced batch leaves that tip unsealed ([Flush](#flush)). Open lowers any marker above the tip (`clamp_spend_durable`). Disconnect below `A` lowers `A`, and lowers the newest ring tip with it, so a copy taken after the disconnect still replays a replacement spend at or below the old tip. The previous ring entry keeps the old height until the next checkpoint drops those spends.
- A confirm write that fails after its tip commit (tip flush, spend annotate) leaves its first height pending in process. The next confirm write replays `[pending, tip]` before structural, and returns the replay error without validating if that fails. The spend snapshot does not advance past the pending heights, a disconnect lowers it to the new tip, and a snapshot note is capped at the confirmed tip it reads in the same atomic update. The checkpoint also never publishes `A` at or above a pending height.
- No `point.head` (v4 open-hash multimap removed).
- Class A is **three stems** (`txout` / `seqsigwit` / `spent`); bare-meta puts are rejected. Packed `tx.body` with creates is refused on open.

## Thin scripthash (Electrum outpoint pointers)

- Schema 18: the head value holds **one** inline create (`SH_INLINE_CAP`), a geometric **slab** (2–256 fks, ULEB128
  deltas), or a megakey **page chain** (≥257). Size-class freelist reuses freed slabs.
  Main heads are sealed MPHF+pack8 (no fuse); new keys go to global ingest OA.
- **No spend columns** — spentness is the `spent.body` annotation plus `is_confirmed_strong`.
- Direct IBD does not enqueue SH creates. Tip write-behind runs after `flush_class_c_tip`. Tip entry bulk-materializes from Class A.
  A block whose tip flush or enqueue failed has no job. The next block queues
  the missing heights before its own, so the watermark never passes a gap.
  If they cannot be read, neither is queued and the block after that tries again.
  With nothing indexed yet, the index is marked degraded and rebuilt.
- **Kill-safe without chain walks:** `scripthash.include_hwm` (and SEAL) advance
  only after the SH tables sync. Open re-queues every height above the highest
  one whose creates are all ≤ that floor. Replay is idempotent: per scripthash,
  forward appends (`min_fk ≥` tail) check only the head or last page and skip
  each `fk ≤` that tail, while a reconnected create below the stored tail skips
  FKs already present and copy-on-write rewrites the sorted list only when a
  lower FK is missing. Hot path only appends + maintains heads in RAM.
- Creates for unstrong / above-tip txs are **invisible** via `is_confirmed_strong`.
- Append: one batch packs every key before it writes a slab. Packing does
  not mark. The commit marks, then writes. A batch that reuses a free
  offset syncs an alloc header that no longer names it before it writes
  that slab, so no durable header names a written slab as free. Otherwise
  the payloads are synced before the header. The heads move last, and every
  head word this commit wrote is synced before the mark drops, including a
  same-class update of a main shard or a sealed overflow. A slab a class
  change replaced joins the free list only after the head that stopped
  naming it is durable. The link is synced, then the header that names it,
  then that header is synced. The header is one sector. A seal this commit
  started returns before the mark drops, and the clear syncs the index
  directories first. A crash before the mark drops leaves the mark, and a
  start with the index on refuses until the index is rebuilt. A crash
  after it is this commit, and a lagging `include_hwm` replays as a no-op.
- Disconnect tip: **one unlink per scripthash**. A megakey drops that block's
  creates from the tail pages. The page the head names is updated before
  any earlier page is rewritten, then the head moves. Old pages are freed
  only after that. Keys that only lose rows of the page their head names keep
  that head and free nothing, so a disconnect writes all those pages with one
  sync per body. A failed unlink marks the index degraded, and the
  disconnect goes on to make the tip shrink durable. The durable tip decides
  whether the chain disconnect runs again: only a crash before the tip
  shrink is durable leaves that block as the tip.
  A non-suffix unlink writes the replacement, syncs those bytes and the new
  heads once for the whole disconnect, then frees the old pages.
  A full-list unlink does not sync the empty head until the tip shrink is durable.
  Once the tip shrink is durable, disconnect clamps `SEAL` (synced with its
  parent directory), `scripthash.include_hwm`, and the in-memory
  `applied_max_fk` down to `min(fence_max_connected_fk, min_unlinked_fk - 1)`
  (`SEAL` first, so a crash at zero cannot fall back to a higher `SEAL`),
  handling both ordinary reorgs and out-of-order archived blocks whose creates
  sit below a surviving ancestor's `create_fk`.
  Watermark reads on the clamp path are fallible: a read or write error holds
  `scripthash.dirty` and marks the index degraded rather than failing the
  disconnect. `recover_sh_writebehind` applies the same clamp at open whenever
  a durable head's watermark sits in `(fence_max_connected_fk, txs.count()]`,
  closing any crash window before or between the clamp writes while still
  leaving watermarks past `txs.count()` for `discard_unproven_scripthash_head`
  to wipe (which checks `max(include_hwm, SEAL, collected) > txs.count()`).
  `recover_sh_indexed_through` queries `HeightFence` for the lowest confirmed
  height with any create above the durable floor so an out-of-order archived
  lower height is never skipped, and `advance_sh_include_hwm` caps published
  watermarks below the lowest `create_fk` still waiting in `sh.pending`.
  Disconnecting with `--sh-index` off while a durable head exists on disk
  persists `scripthash.degraded` before the tip shrink so chain-only restarts
  keep SH files untouched while re-enabling `--sh-index` wipes and rebuilds
  from Class A instead of trusting stale postings or watermarks. Reconnecting an
  archived block with lower create fks therefore remains above the durable
  floor until write-behind applies and syncs it, `put_create_batch_append`
  copy-on-write merges a missing lower create fk below a higher stored tail
  (such as a materialized orphan), `sh_covers_tip` compares that floor against
  the confirmed chain's max `create_fk`, and tip-ready finalization derives
  `sh_indexed_through` from that floor under `sh.appender`.
- A scripthash fault does not stop the chain and does not need a reindex. A `Corrupt` or I/O error from a
  disconnect's unlink batch, from a write-behind append, or from a history, listunspent or count read of a
  torn key marks the index **degraded** (a write-behind error that is not the SH tables', such as the Class C
  read of the job's height, still halts as before). `store/scripthash.degraded` is published like the other
  small durable markers (synced temp file, rename, directory fsync). Connect and disconnect go on with SH
  deferred. Every Electrum and Esplora address route answers 503 `scripthash index rebuilding`, and a read
  that overlapped the fault, or a disconnect's unlink batch (readers are held off for the batch), is refused
  too, because the reader's guard carries a generation that those events bump. A supervisor then waits for
  every in-flight reader (no timeout), wipes the SH tables under the appender lock, rebuilds from Class A, syncs
  the new head's `SEAL` and `scripthash.include_hwm` (files and their directories), re-arms write-behind, and
  only then removes the marker. A restart that finds the marker (or `RBITCOIN_SH_FORCE_REBUILD`) wipes at open,
  before tip entry, and keeps the marker until the cold rebuild at tip entry has sealed a head, so a kill in
  between wipes again. `RBITCOIN_SH_AUTO_REBUILD=0` leaves the index degraded until that restart.
  The in-place rebuild and tip entry's own SH step share one owner lock: tip entry waits for a rebuild that is
  running, takes the rebuilt head, and leaves a still-degraded index to the supervisor, so the two never write
  `scripthash.runs` and `scripthash.unsorted` together. The wipe also clears an unlink undo record left armed by
  a failed unlink, so the next open does not reject it.
  The marker rescues faults that surface after open succeeded: a torn page, a failed write or unlink, a read of a
  torn key. A published `guard/sh-*` mark left by an earlier development build is removed without being copied
  back and writes `scripthash.dirty`, so a start with the index on refuses and the operator chooses the rebuild. When
  `scripthash.dirty` is present and the index open fails with `Corrupt`, a bad magic or a missing file, a crash cut a write and the
  index is untrusted anyway: open writes `scripthash.rebuild`, and the index open then discards the SH files before
  it decodes them, so that start rebuilds from Class A. `RBITCOIN_SH_FORCE_REBUILD` is such a request:
  the node writes `scripthash.rebuild` before the store opens, with or without `--sh-index`. Without
  `scripthash.dirty` or a request, damage that makes the index open fail (a truncated
  `scripthash.head/NN.val`, a torn undo record, or an alloc header whose bump or free head is out of range)
  is decoded before the degraded marker is read, so such a store does not start, with or without
  `RBITCOIN_SH_AUTO_REBUILD`. The fix is to start once with `RBITCOIN_SH_FORCE_REBUILD=1`; tip entry then
  builds the index cold from Class A.

## Flush

Clean shutdown: the node first stops the writers (listeners, write-behind, tip accepts, the last spend checkpoint). An error there is kept as the exit error and the tail goes on. `flush_for_shutdown` then runs its steps costliest-first, and a failed step does not skip the ones after it: a synced flush of a dirty scripthash index (clears `scripthash.dirty`, except a mark present at open or one a failed write left, which stays until a rebuild), headers, the connect barrier (Class A `sync_data`, then Class C, incl. L2 dirty images), async Class A, then one `tx.head` snapshot. The barrier is skipped after a failed header sync, a failed IBD tip flush, or a missing keep-window file, so the next start resumes from the last seal. Each failure is logged, and the first is returned; the node then exits non-zero. That includes a failed `tx.head` snapshot, so a stop on a full disk is not a clean exit. The mempool flush and the `peers` save come after the store. A disconnect unlinks the block's scripthash postings before its tip shrink is durable; if the shrink fails, the mark is held until a rebuild, because a sync would make an index that no longer matches the disk tip look whole.
Steady path: payload pwrite + HWM publish; `sync_data` on flush barriers.
Kill mid-payload before HWM publish: readers never see past previous published length.

Connect barrier (`flush_class_c_tip`): Class A `sync_data` → headers (if dirty) → one forward `guard/class_c` mark over `strong_tx` and each RAM-tier `header_txs` column and `confirmed[]` → soft `tip_seal` (tmp + `sync_all` + rename + parent-directory `fsync`). The height fence is RAM-only and is not flushed. An fd-only `confirmed` or `header_txs_*` table wrote its values before this barrier ([L2 write-behind](#l2-write-behind--body-queue-phase-6)); an fd `header_txs` put ran the Class A sync before its pair. The Class A step is `TxTable::sync_class_a_data`: `txout`, `seqsigwit`, `spent`, both locator families (loc, overflow, checkpoint), `txid.body`, `txstat`, and `input`. Not `tx.head`. The sixteen syncs go to the configured bulk-IO session together (`bulk_io::sync_data_batch`): datasync `IORING_OP_FSYNC` ops in one io_uring submission, the shared `rbtc-io-pool` workers, or IOCP, which has no overlapped flush and flushes inline. In flight together, the filesystem can share journal commits and device flushes between them. With `RBITCOIN_IO=pread`, or for a file the session never submitted, they run one after another. Once a sync is submitted it may have taken the file description's writeback error, and a retry on that fd returns 0, so a failed batch reports every submitted sync it did not hear back from as EIO. The spend checkpoint runs the same Class A sync after it freezes the open notes and before it renames `spent.delta/commit`, so a commit never names a spender whose archive is unsynced (in IBD the spender can be strong on the RAM tip while its barrier is in flight). Class A syncs, and the spend fold's `spent.body` sync on the same fd, run one at a time under the latch's lock, so a sync that returns 0 because a concurrent one took the writeback error cannot commit after that failure. A failed sync fails the barrier before it writes any RAM-tier Class C table, and latches: every later Class A sync (the barrier, the spend checkpoint, a scripthash collect, the table flush at shutdown, the `input` flush of the backfill and the prune release, and a `txstat` stats stamp, whose own failed write or sync latches too) refuses until restart, because a retried fsync can succeed after the kernel dropped the dirty pages. The first failure also stops the node (the hook `node_shutdown` registers): it exits non-zero instead of failing every later block, and the shutdown flush writes no Class C row. An fd-only `confirmed[]` row the connect stored before the barrier is already on disk when that sync fails. It names a header, not a create: the creates come through that header's `header_txs` range, which is either RAM-tier and not written, or fd-only and written only after its put's own Class A sync. Connect appends it above the sealed tip, and only a complete barrier or a disconnect's confirmed flush moves the seal, so open's `tip_seal` clamp ([On open](#tip-as-commit-point), step 1) drops it. A store with no `tip_seal` file keeps the row, which is still safe by the range rule above. So no `confirmed[]`, strong bit, or `header_txs` range on disk names a create the device does not hold, and a Class A tail open finds past those rows is unpublished. `flush_header_archive` runs the same Class A step before its `header_txs` flush, and so does the mutated-body clear (`clear_archived_body_here`), which clears the named header and every descendant on its `prev_fk` chain (`Store::header_body_suffix`) and flushes every dirty range.

IBD runs that barrier on one long-lived `rbtc-tip-flush` thread for the confirm engine, so the next write batch's checks overlap it. The tip flush reads tails already covered by `published_len` and does not lock the append. Its Class A step is the same `TxTable::sync_class_a_data` stem sync as Tip mode. It writes no tear-guard slot and keeps no page image: an append writes past the committed end, and under the sector rule the sectors it shares with committed rows land unchanged ([Store integrity](#store-integrity-what-a-crash-can-and-cannot-do)). Header range puts and the other Class C stores wait until that flush is joined. A structural reject after the body append still stores those header ranges after the join, so a retry sees `header_txs` and does not append the body again. While the confirm writer is attached and every barrier table is RAM-tier, a batch that commits less than 2 s after the last barrier finished (`Query::IBD_TIP_SEAL_PERIOD`) leaves its barrier owed, and the next barrier covers every batch since. The writer runs an owed barrier when a receive brings no batch (200 ms of silence, or a pin, unpin, restore, or archived-body clear) and when it exits. Seqsigwit prune is not paced. Every other `tip_commit` taker joins a running barrier and runs an owed one first: a disconnect or rewind, `Query::flush`, `flush_for_shutdown`, and dropping the `Query`. The order on disk does not change. A kill loses every batch committed since the last barrier finished. That is the batches of one seal period plus the batch being written when the period ran out, because the period is read only when a batch commits. Its body-queue rows are already gone (RAM only, fetched again), and its spend annotations and filter or tweak puts may sit above the durable tip: open replays annotations and trims both indexes to the tip. A failed IBD barrier is not retried, because a failed `fsync` may have dropped the dirty pages. Every later commit fails until restart, so IBD halts after its one engine-fault retry. Tip mode runs the barrier inline.
Disconnect: confirmed truncate + `flush_confirmed_only` (also refreshes `tip_seal`) before unstrong/height clear. If the new tip is below `spend_durable`, that marker is lowered to the tip.

Confirm stores a snapshot height after annotations are written and does not `sync_data` these stems. Historical slots are delta records. The checkpoint writes them into `spent.delta` before the stem sync. `rbtc-spend-sync` does, about every 10 minutes: the spend checkpoint, whose freeze step runs `sync_data` on `spenders` and on Class A (not a high-water rewrite, not `tx.head`) before its commit is renamed, then if the confirmed tip is still at least that snapshot, publish `A = D` at the snapshot. A cookie inside a data file, or a clean page cache, is not this cursor: writeback is not a device flush, and the kernel may reorder data ahead of a later header write. Blocks appended above the snapshot during the barrier are flushed along and are not claimed. A disconnect bumps an in-process generation before it lowers the snapshot and the marker, including when no marker file exists yet. The checkpoint samples that generation before `sync_data` and again under the marker lock; it publishes only when the generation is unchanged, the tip is still at least the snapshot, and no annotate is pending. A disconnect and a reconnect of a different block at the snapshot height during that window leave the previous marker in place. An append strictly above the snapshot does not bump the generation, so the marker still publishes. One still pending caps `A` below its first height. A failed marker publish leaves the previous marker and does not start a new interval. Shutdown wakes the thread for one checkpoint, joins it, then runs `flush_for_shutdown`. The barrier is `File::sync_data` (Linux `fdatasync`, macOS `F_FULLFSYNC`, Windows `FlushFileBuffers`). It is not inside `flush_class_c_tip`, and it is not charged on the confirm thread's `ann_sync` timer. Open replay runs that same `sync_data` on the replay stems and `spenders` before it publishes the marker, including when the rewrite left those files clean.

| Write | Rebuild from durable tip + bodies? | Fsync |
|-------|--------------------------------------|-------|
| Class C barrier (`strong`, `header_txs`, `confirmed`, `tip_seal`) | No. This is the commit point. | Every barrier |
| Spend annotations (`spent.body`, `spent.delta/`, `spenders`) | Yes, from the block body and parent outputs, when those bytes are durable. Replay is `(A, tip]`, or from the commit's sealed tip when that tip is below `A`. Annotate never writes `spent.body`, and reads it only on a page a fold wrote. The checkpoint writes delta records, folds old segments into `spent.body`, and syncs the segments, `spent.body`, and the directory log or new base before `commit` and `A` advance. A schema-29 `spent.body` becomes the delta's first generation on open, and `meta` moves to 30 only after that publish; a committed leftover `spend.pages` log is refused (open once with 0.10 to adopt it), and uncommitted images are removed without being read. A schema-30 store whose `spent.delta/` is gone refuses to open. [046](./external_findings/046-spend-durability.md) fixed the kill-9 gap where the marker advanced without the data sync ([107](./external_findings/107-torn-spend-page.md)) | `rbtc-spend-sync` about every 10 minutes, or early at 2,000,000 open edges, then advance `A` to the pre-sync snapshot |
| Class A bodies the tip window reads (`txid.body` for the merkle root, `input` edges, `seqsigwit` input count unless pruned) plus the strong bits | Class A bodies in the window are not rebuilt from the tip. A strong bit a fence run names is set from that fence; a bit the fence does not name is cleared. Historical bodies outside `(D, tip]` are not revalidated. `store.secret` is an XOR of scripts and witness plus a keyed head mix ([`concurrency.md`](./concurrency.md), [`SCHEMA.md`](../SCHEMA.md)). It is not a MAC of record bodies. Bit-rot of those bodies is an accepted reindex ([106](./external_findings/106-historical-bitrot.md)) | Same `sync_data`, which advances durable-through `D` to that snapshot. Open revalidates `(D, tip]` (at least the last 6) when the marker is present, and from genesis when it is missing. The window does not read `txout` or `txstat` |
| Scripthash heads, `tx.head` | Yes, from Class A | No barrier `fsync`. A corrupt record the write-behind apply reads (a torn slab after a power cut; recovery replays the jobs above `include_hwm`, which are the ones that tore) writes `scripthash.rebuild`. The apply is the single appender under `sh.appender`, so a reader racing an append never writes it. The next start drops the scripthash files before store open decodes them (`discard_index_for_rebuild` in `open_scripthash`), so a torn file cannot stop that start, then treats the mark as `RBITCOIN_SH_FORCE_REBUILD` and removes it after the rebuild finishes; a crash before that rebuilds again. Write-behind runs only in Tip mode, after the inline barrier sealed the block; a failed Class A write latches and fails that barrier, so its postings name sealed creates. The bulk collect (`DONE.keys`, `DONE.post`) and the Class A tail backfill (`include_hwm`) `sync_data` Class A right after they sample the settled create count, so no marker names a create the device does not hold. An older binary did not, so its `include_hwm`, SEAL, or an unfinished collect's `DONE.keys`/`DONE.post` can name creates open then cut. Start, before any append can reuse a cut number, deletes the head and the unsorted collect when any of those marks is past the create count, and recollects from Class A. SH write-behind syncs the SH tables before it advances `scripthash.include_hwm` (a tip block, the end of a catch-up burst, or ≥1 s since the last advance); recovery replays the idempotent appends above that HWM. `sync=` on `tip: accept`. `tx.head` insert keeps the open tail in a private table and does not sync those slots. It writes `meta` only for a segment's first rows. `meta` is also written when a segment rolls or its seal publishes, on a flush, and on a clean shutdown. A clean shutdown writes one dense snapshot of that tail (footer `generation` = the segment count) to a temp beside it and fsyncs the image before it stores `generation`, then fsyncs that generation and renames the temp over the previous image. A failed write (a full disk) removes the temp, keeps the previous image instead of a stub, and skips the `meta` write. Open trusts the previous image when its generation is still the count in `meta`, and backfills the creates after it from `txid.body`; otherwise it rebuilds the tail as after a crash. A snapshot that fails after open rebuilt or backfilled the tail is a warning: the tail is in RAM and the next stop tries again. The fingerprint write of a meta v1 upgrade still fails open, because its slots must be durable before `meta` marks the segment tagged. A rebuild of an untrusted tail clears that segment's in-memory count and deletes the image before inserting, so a snapshot taken midway names only the rows stored. That write is about 1–2 s. A snapshot whose `generation` is 0 or is not the count in `meta` rebuilds the open tail from `txid.body` before probes are served. After a crash `meta` holds the count of its last write, so no snapshot matches it, or the one an earlier flush or clean shutdown wrote still does: open keeps that one and backfills the creates after it from `txid.body`. A full tail is about 10–20 s. An in-flight seal, which open already finishes from `txid.body`, adds about 15 s typical and up to about 30 s, so both together are about 25–50 s. The seal syncs its files before `meta` names it sealed. An IBD missing-parent verdict still scans `txid.body` from the oldest unsealed segment's first fk, read before the head read, and treats such a miss as `Corrupt` ([089](./external_findings/089-missing-parent-verdict.md)) |
| `txstat` fee/size cells, overflow blobs, `txstat.blk` slots | Yes, from the block (`getblockstats`, and a block size, weight or summary read that had to rebuild an active block, stamp it) | The IBD archive writes them as Class A, so the barrier syncs them before Class C names the block. The archive syncs `txstat.ovf` once per batch before it writes any slot. A later stamp writes and syncs the cells, then writes a nonempty blob and syncs `txstat.ovf`, then writes and syncs the slot. A stamped cell whose tail is missing, undecodable, behind a slot past the end of `txstat.ovf`, or on a create with no confirmed block reads as unstamped, so readers fall back and the next stamp writes it again. An IO error still fails the read |
| BIP-352 tweaks (`sp_tweaks.*`) | Yes, backfill from Class A | Each put syncs body, then idx. Open drops heights above the tip and fits the last record to its `n_tx` |
| Mempool sidecar | No. RAM is source of truth. Open keeps an in-range prefix and moves an unreadable image aside | 5 s path and shutdown `flush`: one `guard/flush` mark (see **Order** under Mempool sidecar) |

`tx.head` meta, the spend marker, store `meta`, and `store.secret` use the same parent-directory `fsync` as `tip_seal` after tmp+rename. The `store.secret` temp is created mode 0600 (a stale temp is removed first) and the secret is never replaced. Windows denies that directory handle; the file was already synced. A missing `spend_durable` revalidates and replays from genesis. `checkblocks=0` still walks from genesis when a marker is present.

## Mempool sidecar (`{datadir}/mempool/`)

Private, **not** Class A. RAM graph is source of truth; files may lag.

- **New `meta`:** published by a synced temp file and rename, so a crash leaves no `meta` or a whole one. The unbroadcast list and the private broadcast list (`private_broadcast`, written under the pool lock of each local admit while isolated broadcast is on) are replaced the same way. So is `fee_deltas`, the `prioritisetransaction` deltas, written before the RPC answers and when a block takes a prioritised tx. It ends in a checksum: a damaged file is dropped with a warning, and no file is no deltas.
- **Order:** `persist_due` and shutdown `flush` append the new body records past the durable length, sync, write the body length in page 0 (one sector), and sync again. Only then do they publish one `guard/flush` mark of the slot pages and `meta`, write those pages, sync, and remove the mark. A crash before the slots leaves records past every LIVE slot, which open ignores. The mark holds the new page images, so a crash while it is armed finishes that flush on open. A flush that finds an earlier mark still armed applies it before it reads any live page. Open skips a LIVE row whose `body_off + body_len` sits past the logical body and keeps the in-range prefix. Compact stays tmp+rename of packed images (reclaim). It applies a leftover mark and syncs `guard/` before the renames, so a mark whose clear failed its directory sync cannot come back over the packed files. Every mark publishes `slot_cap` in `meta` only after the slot file at that cap is synced. An admit compacts before it appends when dead payloads reach the live payload bytes, so a full pool that reuses the slot each eviction frees does not grow `tx.body` until a block.
- **5 s admits:** one **Order** commit per dirty interval, from the tip-follow perf tick. Admits that have not reached a published mark can still be lost (relay re-fetch). A lost admit can leave a durable child behind: a reorg re-admits a parent whose child was persisted while the parent was confirmed, and a crash before the next sync keeps the child alone. Tip-mode entry drops every reloaded tx with an input that is neither an unspent output on the active chain nor an output of a live pool tx, with its descendants (Core's reload rejects it as `missing-inputs`). A parent that only `tx.head` lost in the same power loss is still on the connected chain in `txid.body`: its child stays unless a block spent that output. `getblocktemplate`, `generate*` and the SV2 template provider select nothing from the pool until this purge has succeeded. Shutdown `flush` generation-bumps and uses the same commit.
- **Unreadable image:** bad magic, a schema this binary does not accept, an in-range payload that does not decode or whose txid does not match the slot, or a `guard/flush` mark that does not parse. Open moves `meta`, `slots`, `tx.body`, their `.tmp` files, and `guard/flush` under `mempool/torn-<unix>/` and starts empty. `fee_history`, `fee_history.log` and `fee_deltas` stay. An IO error (the mempool path is not a directory, or the open returns IO rather than corrupt, magic, or schema) still fails startup. Class A is untouched.
- **DEAD:** already-durable slots are a `SLOT_DEAD` byte in the same `guard/flush` mark as the flush that publishes them. A removal (a block's confirmed txs and their conflict spends, an RBF, an expiry scan, a lone `remove_txid`) arms that mark immediately. Timed admits wait for the perf tick and use the same mark. Open reloads from slot status and sets `live_count` from that scan. A crash while the mark is armed reapplies those images on open, so a removal whose mark was published stays DEAD. A removal that had not published its mark yet can still resurrect those txs (same class as a lost admit: the body bytes are unchanged and still decode). An admit that never hit disk stays RAM-only (crash loses it). The mark does not dump LIVE rows whose body is still in the unpersisted tail. A queued death names the record it removed: a death sync applies any leftover mark first and stamps a slot only while its disk row still holds that record, so a replacement the mark installed stays LIVE.
- **Leftover schema 1–3:** convert on open (recode LIVE payloads, tmp+rename like compact). Every upgraded record takes the wall-clock second of that open as its accept time. Schema 1 has empty vin aux (SH reindex batch-fills); schema ≤ 2 has unknown sigops until the hub recomputes them; schema 3 keeps its sigop cost. Unknown schema takes the unreadable-image path above.

## Operator

**Reindex.** Corrupt head/spends ⇒ reindex. Direct IBD keeps segmented **`tx.head/`** (archive) and **spend annotations** (confirm) live. Tip entry does **not** re-scan Class A to repair them. An optional manual `backfill_tx_index` rebuilds segmented head mappings from Class A. A monolithic `store/tx.head` file is not opened. With no head meta, open removes that file and creates the segmented head. With head meta still present, open returns `legacy monolithic tx.head present — reindex required`, and that file stays until it is removed.

Open deletes obsolete `tx.head.new`, `tx.head.resize`, `tx.head.bak`, and `tx.head.overflow`, then continues.

**Rebuild from Class A.** A missing open-tail snapshot, or `generation` 0, rebuilds that tail from `txid.body`. An unreadable **current** head with Class A wipes and rebuilds from `txid.body`, at the same cost as a clean wipe:

- empty/truncated `meta`;
- truncated/missing sealed MPHF.

Wipe or empty occupancy plus Class A rebuilds **MPHF+fuse8 directly** from `txid.body` in parallel (default **2²⁵** keys/range, `RBITCOIN_TX_HEAD_REBUILD_WORKERS`), with no historical OA. The scripthash index rebuilds from Class A.

Two unsealed non-tail segments is **Corrupt** (`tx.head multiple unsealed non-tail segments`). When Class A bodies exist, open wipes that head and rebuilds it. With no Class A bodies, startup returns the error.

**Refuse.** These layouts do not auto-rebuild. Flat `store/tx.head.meta` refuses on open. That file is a sibling of the `store/tx.head` directory. Deleting only the directory leaves the sibling, and the next open refuses again. Remove the directory and `store/tx.head.meta` (Class A kept), then restart. Leftover fuse8 v1 refuses (`Query::open`). Wipe `store/tx.head` and `store/scripthash*`, then restart. Class A is kept. `tx.head` rebuilds. The scripthash index rematerializes with `--sh-index`. A schema-14 page-era durable index is refused. Wipe `store/scripthash*` and rematerialize.

**Leave Class A.** A `tx.head` wipe keeps Class A. A scripthash wipe rematerializes from Class A.

### `tx.head` conditions

**Layout.** The directory is `tx.head/` with `meta` plus a shutdown snapshot `NNNNNN` of each dirty unsealed segment (`generation` = that segment's count), and sealed `NNNNNN.mphf` + `.fuse8`. Packed BDZ `g` is FdOnly (4 KiB page stream). MPHF output is `rel−1`.

**Writes and seals.** Roll allocates the next private table and does not write it. A roll writes `meta` before it installs that table, so a failed write leaves the head as it was and the retried batch rolls again. Seal runs on a sidecar and publishes later. A seal that fails is logged; the segment keeps serving from its table, and the next roll seals it before opening another. Shutdown writes each dirty unsealed table once. Seal/install of `meta` / `.mphf` is sibling tmp + `sync_all` then rename; an empty truncate of the live name is not a seal. Publish persists sealed `meta` before unlinking that segment's snapshot. A leftover file next to a sealed `.mphf` is discarded on open.

**Kill mid-seal.** A kill mid-seal leaves **at most one** unsealed non-tail and no snapshot (the private table died with the process). Open collects fuse keys once from `txid.body` and seals it; it does not retain `open_keys`. A process exit after sealed meta failed to persist writes that table. The next open loads it when `generation` equals the count. Two unsealed non-tails is **Corrupt**. When Class A bodies exist, open wipes that head and rebuilds it.

**Meta v1.** A meta v1 head gets its slot fingerprints written on open. The tags are flushed before meta v2 is persisted. A slot still at fingerprint 0 matches every key. A kill during the fill retries the fill on the next open rather than rebuilding.

### Scripthash conditions

**Ingest.** Direct IBD **defers** SH (no memtable, no confirm enqueue). After the horizon, two Class A `txout` scans run. Each worker owns a contiguous create-fk span and unsized maps (1.5 GiB estimate cap; spill the largest shard map while over budget; one writer, 1-slot queue) into `scripthash.unsorted/keys/NN/`. Those are `SHKSP02` files, first-fk delta singles. They are tmp+rename, not a kill-9 barrier: no `DONE.keys` still wipes unsorted.

Merge folds those spills into one map, one walk to `scripthash.head/NN` + `multi/NN.fuse8`, and unlinks `keys/NN/`. Then fuse-hit `post` (`SHPST01` spills under `post/NN/`), through the last create `DONE.keys` names. The tail indexes the creates after it. Pack folds those spills then 2+ bodies. It unlinks each shard's extract as it seals.

**Durable head on restart.** A **durable head** stays Tip when an include mark or SEAL names a prefix. Write-behind / `recover_sh_writebehind` fills the lag above that floor. Leftover `scripthash.runs` are discarded (not WarmOnly-merged). A pack-complete head with neither mark and Class A creates still on disk is deleted and bulk-materialized. A height walk from 0 is not that rebuild.

**Full cold.** **Full cold** runs when head is empty. **`RBITCOIN_SH_FORCE_REBUILD=1`** wipes head, runs the full two-scan collect, and packs. Empty collect after Class A creates remain is fatal.

**Cold resume.** The pack commit is `scripthash.head/NN.packed` (sibling of the MPHF base; holes stay). Open loads a shard's MPHF only when that mark exists. `MphfHead::exists` after pass-1 BDZ is **not** pack-done.

A complete unmarked head is soft-migrated when every shard has `.mphf`+`.val` and `scripthash.unsorted` has no `DONE.keys` / `DONE.post` / `keys/` / `post/`. The marks are written, and a missing `include_hwm` is set from the create count. An extract still on disk never gets a mark, even if `include_hwm` already names the tip.

No valid `DONE.keys` deletes unsorted and restarts pass 1. That includes:

- leftover `SHUNSRT3` / 24 B `NN`;
- `keys/NN` / `post/NN` as a file.

A spill whose first 8 B are not `SHKSP02` is **Corrupt** — wipe unsorted; do not parse or migrate. `DONE.keys` / `DONE.post` record the inclusive Class A `create_fk` scanned (`SHKEYS02` last_fk marker / `SHPOST02`). Missing current `keys/NN/` spills with unsealed shards finishes BDZ from those files.

Head files present and no `DONE.post` restarts pass 2 from fk 1 (partial `post/` spills are deleted and recollected). Packing a shard soft-clears ingest keys that packed main now owns, so a tip append that landed on ingest while the shard was unsealed cannot hide that chain.

A `post/NN` **file**, or a spill whose first 8 B are not `SHPST01`, is **Corrupt** (wipe unsorted). If Class A grew after `DONE.post` and **no** shards are packed, append postings. If any shard is already pack-marked, pack remaining unsealed `post/NN/`, then Class A tail-append onto the durable head (Direct write-behind no-ops). After all shards seal, the unsorted dir is removed.

**Empty head, leftover catalog.** Empty head plus leftover catalog: wipe leftover runs + SEAL, then Class A collect (not k-way from `scripthash.runs`). For a durable head, leftover runs are discarded and `SEAL` kept. A missing `include_hwm` bootstraps from SEAL. Inclusion HWM is `scripthash.include_hwm`.

**Leftover live OA.** **Leftover live OA** at `scripthash.head` with no packed main shard, and a readable non-`SHSR` `ovf/NNNNNN`, are removed on open. A six-digit segment this open cannot read stays, and the next seal takes the id after the highest six-digit name, with or without `.mphf`. The body and a packed main index stay. `--sh-index` materializes the removed head.

**First create and partial directory.** A first `create` writes `store.secret` first and `meta` last. `open_or_create` replaces a partial directory only when it is the node's own: it holds `store.secret`, its tmp, or a readable `meta`. A directory with other files and none of these is refused, and nothing in it changes. The replacement removes `store.secret` last, so a kill partway leaves a directory that is still the node's own.

None of these may already hold payload:

- `txid.body`;
- `txout.body`;
- `header.body`;
- `confirmed.body`;
- `spent.body`;
- `input.body`;
- `seqsigwit.body`.

That holds on the hot directory, or on the cold directory when the store is split. A file this open cannot parse still counts when any byte past its header is non-zero, or when that file cannot be read.

Zeros past the header are empty-create slack. A missing `meta` next to that payload is `Corrupt` and is not wiped. An unreadable table (`EACCES`, `ENOSPC`) is not treated as an incomplete create.

**SH head open.** A **main** shard with `NN.packed` loads its BDZ `NN.mphf` (`g` in RAM; tags stay on disk) and opens `NN.val` (no fuse, no `.idx`). **L0** `SHSR` ovf loads `.idx` (one entry per 170-record page) + `.fuse8` (BF8R). **L1** promoted ovf (newest `NNNNNN.mphf`) loads `.mphf` + `.val` + `.fuse8`. Occupancy scan is not used on those files. A schema-14 page-era durable index is **refused** (wipe `store/scripthash*` and rematerialize). Ingest OA still uses `{ingest}.occ`.

**Ingest file.** A missing ingest file is empty. Open deletes a large ingest whose sidecar is 0 and whose slots are empty, so a later start does not scan that hole.

**Scripthash `ver=3` cold build and schema `<= 31 -> 32` upgrade.** Fresh cold builds emit `ver=3` history extents and optional `scripthash.utxo` checkpoints inline during Pass 2 + Pack (with `mega/NN.stats` recording the scanned `(through_height, last_fk, reorg_lag)` so a crash mid-Pack never mixes heights on resume). Upgrading a schema `<= 31` store with a durable index writes `store/scripthash.v3_upgrade` (`SHV3UPG1`) before bumping `meta` to 32. On first `--sh-index` startup inside `Phase::Indexing` (Electrum/Esplora stay unbound and `/readyz` stays `503`), the node runs a postings-only upgrade that keeps `scripthash.head/NN` (BDZ MPHF) and every `< 257`-create key untouched, scans only remaining `ver=2` megakeys into `store/scripthash.v3_upgrade.work/`, and installs them in chunked `install_history_batch` commits (up to 256 keys per sync). Cancel or crash at any point leaves `scripthash.v3_upgrade` on disk so restart discovers only the remaining `ver=2` megakeys and resumes; `discard_index_for_rebuild` and `reinit_empty_for_cold_materialize` clear the marker on full wipe/rebuild.
