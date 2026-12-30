# IBD memory: intentional caches vs process leaks

`Invalidated` is not capped. Each entry is a validated header or an operator
`invalidateblock`. Dropping one would make that block acceptable again.
`fork_tips` keeps 64 insertion-ordered hashes and drops the oldest. Those
are dial and reconsider hints, not a validity set.

This document is the developer/AI contract for **process-owned** memory on the
IBD path. It is **not** about kernel page cache under FdOnly store tables
(those count in RSS when faulted but are not Rust heap leaks). Sealed `.fuse8`
sidecars and SH BDZ3 occupancy prefixes are **read-only mmap** exceptions
([`io-modality.md`](./io-modality.md)); mapped RSS is `file=`. Heap meters
`fuse8=` and `mphf_occ=` are 0 / supers after open.

## Primary IBD wire path (current)

| Structure | Cap / bound | Production clear / evict |
|-----------|-------------|---------------------------|
| **In-RAM body queue** | Soft densify assign (no hysteresis): under ~100 MiB free densify ahead; over ~100 MiB only heights confirm will consume in the next ~1 min at tip rate; at the 1 GiB assign-stop (`RBITCOIN_BLOCK_QUEUE_GB` / `RBITCOIN_BLOCK_QUEUE_BYTES`, `0` = unlimited) no new getdata is issued. **Intake budget:** body-queue `bytes()` plus outstanding getdata hashes × the per-hash charge must fit in that same assign-stop before a **new** getdata hash is issued. The charge is 4 MiB until 8 requested bodies have been recorded, then the maximum wire length among the most recent 32, and never above 4 MiB. A hash already requested is never refused for budget (undecodable wire is still dropped; see below). A frame whose hash is not in inflight, or is already queued, is dropped before the payload copy. `bytes()` is **raw only** | Height lookup is a slot in the window from the lowest queued height. One hash keeps a single height until a second height is queued. Peer **BlockFramed** enqueues **raw** frame payload and stamps Σ `tx.input` via a CompactSize walk (no `Block` decode). Lookup packs/holds on that count; it **takes** a load batch (moves `lookup_taken_hi`, then dequeues) and then sends it. A take that loses to a re-arm leaves its rows queued and is not sent. Decoded `Arc<Block>` + `TxPrecompute` live on **loadq** (cap 14), then scriptq/writeq. **Have-body** (hole / densify / receive) is confirmed ∨ BQ hash ∨ `H ≤ lookup_taken_hi`. Raw and decoded are both held only inside one lookup wave (see **Why RAM**). **RAM-only by design**. Restart empties BQ+loadq. Logs: `bq soft=n/win RAM=` (`bytes()`). `loadq=n/14`. The 5 s status tick counts confirm-ready rows under the queue lock and does not copy a metadata row per body. The promoted-row count is kept on the queue, so a sizes snapshot does not walk those rows. A header rewind drops every queued height above the cut under one queue lock. Queue ids are a window from the oldest live id. A dropped prefix is not kept as slots. |
| **Body densify height horizon** | `CONTIG_DENSIFY_AHEAD` (64 k past tip) | Safety max walk/receive; primary gate is soft assign (100 MiB free / 1 min confirm window). A walk records which heights in its span already have a body. An empty height stays empty. A listed height is read again, so a body confirm removed is not still in hand. |
| **Confirm feed** | readiness (height/hash), no wire retain | Load pack / lookup-wave caps: [`concurrency.md`](./concurrency.md). Requeue / finish on outcome |

## Soft budgets (unified body-queue path)

Peers enqueue **raw** framed block payloads into the **in-RAM** body queue and
stamp Σ `tx.input` (`block_wire_input_count`; CompactSize walk, not a `Block`).
The walk refuses exactly the payloads `decode_block_precomputes` refuses. Offer
drops such a body before the copy, the sender is disconnected, and the hash
stays fetchable: a queued hash counts as in hand, so an undecodable row would
block the honest copy. Lookup decodes Core's flag-0 tx (an empty vin, then
flag 0, then the locktime) as a tx with no inputs and no outputs, so a block
holding one is consensus-invalid, as in Core, not undecodable.
Lookup packs and **holds** on that stamped count (no clone, no decode). The first
full decode is lookup emit: `decode_block_precomputes` (payload-slice wtxid;
stripped txid; `from_tx_wire` skips the second SHA engine when `wtxid==txid`;
sighash midstates only when scripts run) then **`take_raw`** (row gone),
`ResolvedWire` on loadq. Load stamp takes
that same `pres` Arc (no second `from_tx`; do not re-stash on the BQ).
Confirm commit is the sole Class A appender (**no** dual-track archive-job /
ContigPark pipeline).

**Why RAM (not disk):** writing peer wire to a durable queue and again into Class
A would **double disk write every block**. Process memory + redownload on restart
is the deliberate tradeoff. Accept stores raw wire only (block hash already known
from framing). After lookup promotes a height we hold the decoded `Block` +
pres and **not** the raw bytes. Lookup promotes each height as it decodes it,
before the wave's TipOnly read, so a block holds both forms only during its own
decode. Reorg gather that wants wire re-encodes.

| Structure | Cap / bound | Production clear / evict |
|-----------|-------------|---------------------------|
| **Load-batch parent skeleton** | Wave `txid → (fk, body_range)` + spent ranges on the `LoadBatch`, one shared copy per wave | Drop with the batch. Lookup TipOnly only. Not a process FIFO. |
| **Lookup undrained creates** | One lookup-thread table of the txids of the blocks lookup has decoded above its last prune floor (`drain_and_fence_hi` lowered by load's published retain window, clamped monotonically within a re-arm generation): 2^20 slots of 8 B (a 40-bit txid tag and the height that created it) in 64 B buckets of 8, **8 MiB**, allocated with the first block lookup records. A slot whose height the floor has reached is dead and is reused. A create that finds its bucket full overwrites the lowest height there, so the oldest creates give way and spends of them are read from `tx.head`. RAM spent to skip a probe of every sealed `tx.head` segment per txid, including spends hitting the retained in-flight band. Lookup reports the table's heap after each wave (`conf_pipe.undrained_bytes`), and it counts toward the 1 GiB accounted heap, so the in-flight pin window gives way to it | Fixed while the confirm engine runs. A re-arm zeroes it and resets the floor in one pass, and a height decoded again below the highest one recorded clears from there up. |
| **Pipeline pins (no process FIFO)** | Plan `batch_pin` / `BatchParents` only | Drop with batch. Cold **outs** for ancient parents use `txout.body` into `BatchParents` (stamped range). Recent-window first spend uses stamp-carried in-flight CreatePin until load drops the pack below the wave's pre-TipOnly drain+fence snapshot. Class A `set_loc` on that Arc; later-wave stamp reads pin loc (creates above the wave's snapshot are omitted from the skeleton, the wave's own and earlier waves'; pin loc or write TLS loc covers those) |
| **IBD ciphertext scratch** | One 4 MiB buffer on each IBD reader, allocated when that read task starts and dropped when the task ends. Decrypt writes a buffer sized to the packet; the body queue takes that buffer. Tip-follow readers allocate ciphertext per packet and do not keep the 4 MiB buffer. | Dropped with the IBD reader. |
| **In-flight CreatePin map** | identity + full create outs + loc `OnceLock` after Class A; one load-thread txid map and a dense out vec from the lowest id, holes included; lookup snapshots `drain_and_fence_hi` before TipOnly, computes the wave's monotone prune floor (lowered by load's published retain window, clamped non-decreasing within the re-arm generation), and passes both on the last load batch; load steps the extra window against `drain_and_fence_hi - extra`, drops pack height below `min(floor, drain_and_fence_hi - extra)` after the in-flight read, and shrinks oversized `creates` and out-window allocations back toward live occupancy (floor 4,096). Each such drop steps the extra window by 64 blocks around a 1 GiB sizes-line accounted heap (body queue + in-flight CreatePins + write-loc packs + hash→height map + height fence + confirm-queue wire + fuse/MPHF/Class C heap + lookup undrained creates) and publishes it for subsequent lookup waves. The allowance is the larger of 50 MiB and the room left under 1 GiB after every accounted byte except the pins. Under that allowance, the window grows one step only when the drop would remove packs. Over it, the window shrinks one step. Exactly on the allowance, it holds. When the rest of the heap is under 1 GiB but the room left is under 50 MiB, the floor still applies and the accounted total can pass 1 GiB. Queue depth is not an input. A wire pin shares the decoded block until Class A commit finishes, then keeps one packed output blob for that block (value and script) and drops the block. | Load notes after stamp; write sets loc on the same Arc and then drops the decoded block; disconnect `drop_from` on pack height still drops the reorged suffix immediately and shrinks oversized tables. The sizes line does not print CreatePin occupancy. Retain still adds the live pin snapshot to the accounted heap. A dropped pack takes the next minimum from each surviving pack's lowest id. A pack is walked only when that id is already gone. Not a coins cache / spend FIFO |
| **Write loc packs** | Class A append `CreateLocPair`s on the **write thread** (TLS, no `Query` mutex); height-tagged like InFlight. `keep_until` = last height lookup has TipOnly'd at note (`lookup_started_hi`, ≥ pack height). Never bumped. No count cap | Write notes after append **and** `CreatePin::set_loc`. Prune when that last-started height has finished write (`written_hi ≥ keep_until`) and the pack is not the one just written (fill of that write already ran). Disconnect is polled on the write thread (`take_disconnect`) and `drop_from` on pack height (clamps remaining keep-until). A read takes the lowest pack whose create range covers that id. Sizes: `wloc=` (atomics) |
| **ConfirmParentCache header plans** | tip-GC window | Always on — required for multi-block wire MTP. A time or bits read shares the cached plan and does not copy its transaction ids. |
| **Confirm plans / headers** | offer-ahead window | `ConfirmParentCache::advance_tip` from write `post_commit` |
| **SH catalog runs** | leftover `scripthash.runs` discarded at tip (unsorted collect does not write them) | write-behind / discard; not during Direct confirm |
| **SH unsorted collect / pack** | Two `txout` scans. All extract phases share `sh_extract_workers()` = min(CPUs, max(1, free RAM / 1.5 GiB)); `RBITCOIN_SH_MERGE_WORKERS` override. **Keys collect maps** use that same 1.5 GiB **per worker** as a cap (not a prefault): each worker owns a contiguous create-fk span and `n_shards` unsized keyed SipHash-2-4 maps (`HashMap<key16,u64>`, bit 63 = multi with saturating count capped at 257; 64 B/key estimate). After each 64 k-fk loc/body batch, spill the largest shard map while `sum(estimate) >= 1.5 GiB`. Status `scanned=` is finished fks (not max fk). Spills, including the end flush, go through one writer and a 1-slot queue so encode+tmp+rename is serial. Fuse8 mmap on pass 2 is process-wide, not subtracted from the cap. `keys/NN/` is a **directory** of `SHKSP02` spill files (`000000`, …; n_multi `(key16, u16 count)`, then first-fk-sorted uleb(delta)‖key16 singles; tmp+rename, no `sync_all`). Merge folds those spill files only into one keyed map, one walk to `scripthash.head/NN` pack8 and `multi/NN.fuse8` (file, not kept resident for other shards), unlinks `keys/NN/`. The folded map is consumed into the pack8 records and dropped before fuse8 and BDZ. A previous `DONE` / 24 B `NN` layout, or `keys/NN` as a file, with no valid `DONE.keys` is deleted and pass 1 restarts. A spill whose magic is not `SHKSP02` is Corrupt. Pass 2 keeps fuse8 mmap only (no BDZ). Same static fk spans; fuse-hit creates append a 24 B `(key16, fk)` record to the worker's buffer for that shard. The buffers are allocated once, do not grow, hold at most 16 MiB each, and with one encoded spill fit in 1 GiB **per worker**; when inline `ver=3` megakey collection is active, `PostBufs` and `MegaPostBufs` split that 1 GiB evenly (`SH_POST_BUF_BYTES / 2` each), plus per-megakey scalar `stats_maps`; the rest of its 1.5 GiB is for reads, spills in the writer, and the node. A full buffer is sorted, deduplicated and encoded by its worker, then reused. `post/NN/` is a **directory** of `SHPST01` spill files (`000000`, …; `u32 n_keys` then `key16 ‖ uleb(n) ‖ n × uleb(fk − prev)`; tmp+rename, no `sync_all`). A `post/NN` file, or a spill whose magic is not `SHPST01`, is Corrupt. **Pack fold** (named, after the collect buffers drop): one shard ~1.2 M multi keys × ~30 fks ≈ 0.3–0.5 GiB; 8 pack workers a few GiB. Fold spills into one map, then `MphfHead::open` + `slot_for_key16` + 2+ body + `rewrite_val_slots`; `len == 1` after fold is `fp_singles` (pass-1 `inline_one` stays). Unlink `post/NN/`. Packed 2-bit `g` ~8 MiB per pack worker + 16 MiB `body_buf`. Inner loc/body batch 65 536 fks inside each worker span (not a steal grain); body IO 16 MiB | Tip finalize. Extract under `scripthash.unsorted/{keys,multi,post,mega,mega_post}` |
| **`tx.head` wipe-rebuild workers** | min(CPUs, free RAM / 1 GiB, range count); floor 1. Same free-RAM probe as SH: Linux `MemAvailable`, capped by the same figure for the whole machine (`/proc/vmstat` and `/proc/zoneinfo`, because lxcfs `MemAvailable` in an LXC container leaves out RAM used outside it) and by cgroup v2 headroom (`min(memory.max, memory.high) − memory.current` over the node cgroup and each ancestor, with that level's reclaimable `active_file` + `inactive_file` from `memory.stat` added back), so `MemoryMax=` or `docker --memory` bounds the pool. Matches BDZ peel+keys+g peak at default 2²⁵. **Not** the SH extract 1.5 GiB cap. Env `RBITCOIN_TX_HEAD_REBUILD_WORKERS` override (`1` = serial) | Empty/wipe `tx.head` rebuild from `txid.body`. Logs `workers=` `free_GiB=` |
| **Per-peer chain record** | `PeerChain` per IBD slot: the newest announced run above the confirmed tip, at most 2,000 hashes; at most 1,024 `notfound` answers to blocks the peer was asked for, each kept 30 s or until the peer announces that block, in answer order with at most 2,048 entries (a full record ignores a new `notfound`, and that block stays owed); one split, one chain end, one path block the peer showed after a probe, and the height a rewind left the record stale from. Header-walk `invalid_tips` (tips of chains refused for building on a rejected block): 1,024, oldest first out | Dropped with the slot or IBD state. Not written to disk |
| **Ordered work path** | `MAX_ORDERED_HEADERS` | `IbdWorkState::hygiene` (ghosts and occupants at or below the queue tail, ≤1 s; the indexed header walk above the queue is not visited) + `IbdWorkState::deep_hygiene` (follower maps, only when a map is past its keep set, ≤60 s) |
| **Resume header index** | One pass over every stored header on IBD start, a hard path reset, and a reseed: `nBits`, `prev_fk`, and hash per fk, plus children as a counting sort over `prev_fk` (52 B/header, ~48 MiB at ~962k). The score memo covers the subtree the walk visits | Dropped when the resume walk returns |
| **IBD eviction strike history** | Addresses retained in addrman or with an unexpired cooldown | Peer-slow cadence expires cooldowns and removes strikes for addresses no longer in either set. Successful redials retain strike history while addrman retains the address. |
| **Header-walk checkpoints** | One checkpoint per accepted 2,000-header reply, and those headers are written. The ordered queue is a window of at most 64,000 over headers already stored. One peer, the lowest time to a first block byte among peers that have not failed the walk, is asked only when the next header is not in the store. While the queue has room the locator starts at the stored tip, then a lighter fork still being weighed when it is taller than the confirmed tip, then the proved points under an unproved queue (the confirmed tip, then the anchor), so the reply can be enqueued; the candidate, that fork, the checkpoints, and the confirmed chain follow by descending height. A full queue starts with those. Block download uses the other peers, each asked only for blocks its chain showed (see **Per-peer chain record**); the header peer takes a block no other peer shows. Below the work floor a full 2,000-header batch extends the walk. A shorter batch extends only when the work after that batch meets the floor; a shorter batch that is still under the floor drops that peer. A walk longer than six headers per second since genesis does not extend, and that peer leaves. That cap is armed when the walk starts and when a saved walk is restored. A clock more than two hours behind the starting median time does not start the walk and does not store headers. The same check runs again later, and headers are stored once the clock is close enough. Headers past the ordered-queue soft cap stay checkpoints in memory and are not `header.body` rows. While the walk is unproved, confirm may run through the height a second peer has matched and 65,536 blocks past it, stopping early only when Class A above that height reaches 1 GiB; a later match moves that line, the matched blocks stay offerable, and blocks already written stay on disk. The match is the peer address, not the connection, and it is not saved. A restart, or an older unproved `header.adopt`, measures a new lead from the confirmed tip. A proved short batch advances the in-memory tip. `header.adopt` is written when the walk first proves the floor and when the tip is 2,000 headers past the last checkpoint. An unproved walk still does not rewrite the file. Above the work floor a short reply that does not extend the candidate moves the reservation; a full 2,000-header window does not, so a lighter fork can still catch up. A block inv from another peer is one challenge, asked even when that peer's connect-time start height is below the walk: if the reply beats the candidate they become the header peer, and if it does not they leave the walk and the previous peer stays. An inv from a session with no header slot does not retire the reserved peer. One missed ask moves the reservation; a second miss disconnects. Less work does not disconnect. Each checkpoint holds hash, height, work, that reply's last 80-byte header, up to 11 timestamps, and the difficulty period (one period-start header plus the last non-limit `nBits`) so a fork or rewind can retarget. One competing chain is kept the same way until it loses or replaces the candidate. Mainnet stays under about 250 KB. Queue maps stay capped with the queue. Side headers below the work floor are one hash per peer. More than 4,000 disconnects that peer. Abandoned look-ahead tips are capped at 1,024, and the oldest is dropped past the cap; the whole set is cleared when a heavier chain is adopted. | Dropped with IBD state. `header.adopt` is the sidecar, not a resident copy. The file is deleted once the confirmed chain proves the anchor |

Tests that need a clean process must call these **same** entry points (or drop the
owning `Query` / pipeline), not a secret test-only free-all that masks production
leaks.

## Tip-follow / P2P serve (process heap)

Not page cache. Caps on **decoded `Block` objects and live outbound sessions**:

| Structure | Cap / bound | Production clear / evict |
|-----------|-------------|---------------------------|
| **Hopeless advertised tip** | Connecting headers with `header_branch_vs_tip` **Less** and announced height **+ 288 < our tip** | `request_disconnect` (no ban). `noban` keeps the session. |
| **`follow_live`** | ≤ `max_outbound` | Stale extra at cap **rotates** one random outbound full-relay (not `noban`) then dials a replacement. |
| **GetData serve inflight** | **16** getdata bodies or `getblocktxn` replies per session writer | A getdata `block`/`cmpctblock` and a `getblocktxn` reply (`blocktxn` or the deep full block) each take a slot. The queued item holds that slot and its bytes, and frees both when the writer drops it. A compact tip announce takes none. `blocktxn` bytes are the serialized payload. Past 16 bodies or 4 MiB, the rest of the `getdata` and the next `getblocktxn` stay on the session (Core `fPauseSend`); none is dropped. |
| **Paused getdata tail** | One inbound `getdata`: ≤ `MAX_INV_SIZE` (50,000) items, about 2 MB per session. One parked `getblocktxn`. One parked compact-filter range: up to 1,000 built `cfilter` messages (tens of MB on recent mainnet), plus the decoded requests queued behind it, a few bytes each, whose replies are not read from the store yet | The session reads no frame until the tail is served, so a second request cannot stack. A decoded compact-filter request queued behind a parked range has its replies read from the store only once that range is sent. Cleared as items are served, or with the session. Heartbeat still runs, so a peer that does not read hits the ping timeout. |
| **Tip-follow catch-up getdata** | **16** (`MAX_SERVE_BLOCKS`) hashes per ask | `requested` tracks inflight; after those bodies connect, drain asks the next window. A peer serves the whole path, but at most 16 bodies sit in its queue at once, so a larger ask only waits there. |
| **`from_this_peer`** / **`TxInvState::announced`** | **50_000** txids / wtxids per session | Insertion-order FIFO at cap (re-insert is a no-op; oldest dropped). ~32 B extra deque RAM per peer at full. |
| **Tx announcement tracker** (`parent_req`) | **5,000** rows per session (`MAX_PARENT_ANN_PER_PEER`, Core `MAX_PEER_TX_ANNOUNCEMENTS`); no process-wide cap, so one peer's rows never refuse another's. About 310 B per row plus about 80 B per in-flight hash in `inflight_exp_by_peer` (~390 B worst-case, ~2.0 MB per session, and ~440 MB with 200 inbound and 25 other sessions all at the cap) | `forget_peer` on `unregister` drops every row of that session. A peer forgotten while still on the live list takes no further row as another transaction's announcer. A row also leaves when its transaction is admitted, already had, or every announcer failed. |
| **`pending_blocks`** | **128** decoded bodies / session | Insert evicts the **oldest** hash (FIFO). Unsolicited BIP130 window still 16. |
| **Hub `BlockCache` bodies** | **16** decoded (`DEFAULT_BODY_DEPTH`) | Hashes kept for locators. Compact/`getblocktxn` serve is depth 5/10; IBD does not `push_best`. Reconstruct from store past the window. |
| **Hub `held_bodies`** | **320** count + **288** height window | Side-branch hold for most-work apply. After a successful tip connect, drop bodies whose connected height is more than **288** below tip (Core unrequested window). Do not hold `IgnoredWeaker` already that far behind. Consensus-invalid held tips are dropped and skipped by `try_apply_held`. Operator `invalidateblock` of a side block keeps the body and skips it by the invalid mark, so `reconsiderblock` can still find it. Count cap evicts the oldest unasked hash at 320 (in-flight getdata hashes stay). |
| **getheaders continuation** | full 2000-header reply locates from last hash | Next batch after that hash, not a replay from our tip. |
| **headers poll** | skip if `best_known` cannot beat our tip | 120s `getheaders` only for peers that can still add work. |
| **Chainwork prefix** | `Vec<Work>` `prefix[h] = work through h` (~32 B × tip; ≈28–32 MiB at 900k) | Process cache. Extend/truncate to `query.tip_height()`. Not durable. Restart fills it with one sequential read of `header.body` (`nBits` only), then one height at a time. |
| **Block index windows** | ≤ 3 windows (one being read, ≤2 queued) of ≤64 heights / ≤50k creates: block outputs, input edges, P2TR-output witnesses, spent parents (tens of MiB each at mainnet sizes) | Only while `rbtc-idx-wb` builds a watermark that is behind the tip. A committed window is dropped. |
| **Confirm-batch index bytes** | One confirm batch of BIP158 filter bytes and BIP-352 tweak vecs while `index_live` is set | Drop with the batch at write. Not a cache. |
| **Fee history** | ≤1008 `(height, p10)` entries (~16 KiB) | Read from the chain per connected block; backfilled over the newest 1008 blocks when relay turns on (`txstat` + `spent` span reads, no bodies). Not a cache: every entry is a chain fact. |
| **Mempool fee snapshot** | Published Arc (chunks + live count/vsize/total_fee) | Dirty/singleflight ≤~1 s. Admit only marks dirty. `GET /mempool` Arc-loads; no graph walk, no body clones. |
| **Mempool tx-body snapshot** | Lazy; ≤ one extra live-pool of `Arc<Transaction>` + JSON `OnceLock` after first unix `/internal` mempool-tx page | Dirty/singleflight. Not FIFO/LRU. Operators who never hit unix `/internal` do not keep this. |

## Soft budgets: request-limited only (invariant)

**We never stop accepting block data a peer sends for a block we already
requested** just because body-queue soft depth (or any other soft meter)
is over target.

| Allowed | Forbidden |
|---------|-----------|
| Limit **densify getdata assign** when BQ payload is over ~100 MiB to heights confirm will consume in the next ~1 min at tip rate | Await a soft gate **before** the next TCP read on a peer |
| At the assign-stop, issue no new getdata. Between ~100 MiB and that stop, densify only the ~1 min confirm window | Drop a body we already **requested** solely for soft budget |
| Do not issue a new getdata hash when `bytes()` + (`inflight` + 1) × the per-hash charge would pass assign-stop. The charge is 4 MiB until 8 requested bodies are recorded, then the max of the most recent 32 wire lengths, capped at 4 MiB | Count outstanding getdata by scanning payloads |
| Drop an unsolicited or already-queued frame before copying it into the queue | Refuse `block_queue_offer` for a hash that is still in inflight |
| Free densify ahead while BQ payload is under ~100 MiB | Make healthy peers look stalled by parking the reader on soft backpressure |
| Overshoot soft limits while in-flight requests complete; accept those bodies via `block_queue_offer` | Bound process RAM by refusing peer bytes already requested |

**Why this is safe:** when soft assign restricts densify to the confirm-time
window, outstanding requests remain finite (per-peer in-flight window).
Each outstanding hash keeps its holders in one list.
Enqueueing those bodies cannot create a truly unbounded leak; the backlog
drains as confirm dequeues. Bound queue size by **not requesting**, not by
**not reading**. A tight slow pack keeps half the per-peer count cap of
densify getdata (32 at the 64-block ceiling, and never past 16 MiB of
estimated block payload on that peer) and is allowed to finish them. While
`hole=` is open, assign issues **no new**
densify (existing in-flight requests may complete).

Do not add a second Class A path, or a large process-resident archive cache
(FIFO, LRU, or sticky residency), for unknown-height bodies.
Historical regression (example, do not reintroduce the names as a design):
bounded arch_job Full-drop and reader-side decode-permit wait before the next
frame made peers look dead while TCP buffers filled. Dual-track `ArchiveJob` +
ContigPark charge/release is **retired**.

## Process RSS vs true leak

| Observation | Interpretation |
|-------------|----------------|
| `bq RAM=` climbs while tip lags, falls as confirm dequeues | Working in-RAM queue (counts toward RSS/anon) |
| `conf_plans=` grows with tip-ahead headers | Intentional ConfirmParentCache Arc header plans (tip GC) |
| `conf … parents=` | Sum of `BatchParents` entries in scriptq + writeq (pipeline meter only; no writeq parent budget) |
| `sh_runs` grows during Direct IBD | On-disk runs; bulk materialize at tip |
| High `RssFile` with stable anon heap | File page cache (FdOnly tables + mapped `.fuse8` + mapped SH occ) — not a Rust leak |
| `fuse8=` | Heap-owned sealed fuse fingerprints; **0** after mmap open/seal. Idle fuse RSS is `file=` (kernel may drop pages; cheaper than swapping anon) |
| `mphf_g=` | Sealed BDZ `g` heap; **0** after FdOnly open (pages are `RssFile`) |
| `mphf_occ=` | Compact BDZ occupancy heap: superblock table after mmap; occ bits are `file=` |
| `class_c_l2=` ≈ creates/8 | Strong-tx bit image under the Class C in-RAM cap (process `Vec`; not mapped) |

Host check / in-process:

Every ~5s IBD emits a compact DEBUG **`ibd: perf`** JSON object (category
`ibd`). Every ~30s, or when a confirm phase is slow, it emits
**`ibd: perf_full`** with the full `IbdPerfSample`. RSS and retain occupancy
are on both (`rss_kb`, `rss_anon_kb`, `rss_file_kb`, `vm_hwm_kb`; the full line
also has `work`, `owned`, `conf_pipe`). The 5s read takes `VmRSS` / `VmHWM`
and `RssAnon` / `RssFile` from `/proc/status`; the `smaps_rollup` fallback
(and `Locked`) refreshes at most every 30s. Tip-follow emits **`tip:
perf`** (DEBUG, category `tip`) as JSON with `rss.rss_kb` / `rss.anon_kb` /
`rss.file_kb` / `rss.hwm_kb` plus `cache_bodies`, `held_bodies`, `mp_live`.
`rss_anon_kb` growth is process heap; `rss_file_kb` growth is mmap page cache.

```bash
grep 'ibd: perf {' mainnet.log | sed 's/.*ibd: perf //' | jq -c '{ts, rss_kb, rss_anon_kb, rss_file_kb, vm_hwm_kb}'
grep 'ibd: perf_full {' mainnet.log | sed 's/.*ibd: perf_full //' | jq -c '{ts, rss_kb, rss_anon_kb, work, owned}'
grep 'tip: perf {' mainnet.log | sed 's/.*tip: perf //' | jq -c '{ts, rss, cache_bodies, held_bodies, mp_live}'
# Anon heap no meter names, MiB: anon less the body queue, the open tx.head
# table, Class C L2, the write loc packs, the height map, the heap meters and
# the work maps. The queues' wire is left out: `decoded` covers those bodies.
grep 'ibd: perf_full {' mainnet.log | sed 's/.*ibd: perf_full //' | jq -c '{ts, n: .owned.head.class_a_n, anon: (.rss_anon_kb / 1024 | floor), heap: (.owned.heap | del(.decoded_blocks) | map_values(. / 1048576 | floor)), decoded_blocks: .owned.heap.decoded_blocks, work_maps: (.work.map_bytes / 1048576 | floor), unmetered: ((.rss_anon_kb * 1024 - .bq_bytes - .owned.head.head_map_bytes - .owned.head.class_c_l2_bytes - .owned.wloc_bytes - .owned.h2h_keys * 48 - .owned.heap.pin_est - .owned.heap.pin_maps - .owned.heap.decoded - .owned.heap.spend_notes - .owned.heap.spend_dir - .owned.heap.conf_plans - .work.map_bytes) / 1048576 | floor)}'
```

| Token group | What it meters |
|-------------|----------------|
| `rss=` `anon=` `file=` `hwm=` | `/proc` process RSS (anon vs mmap file pages) |
| `work` / `body` | IBD maps + body-presence sets. `work.map_bytes`: their heap from `capacity()`, a lower bound (a hash map that removed keeps buckets `capacity()` stops counting) |
| `owned.heap` | Bytes of IBD structures outside `accounted` or charged there at less than they hold. `pin_est`: the in-flight pin estimate the retain governor charges; `pin_maps`: the in-flight maps at their capacity since the last shrink, less the 40 B per txid entry and per pin that `pin_est` already charges (both published by load after each prune, disconnect drop and clear). `decoded_blocks` / `decoded`: decoded bodies alive in the confirm pipeline and their heap (a struct per transaction, input and output, each script and witness, and the precompute rows), charged when lookup decodes, carried by the load batch through `scriptq` and `writeq`, and given back when `ibd-confirm-drop` frees the written batch (at most one batch waits there behind the one being freed). It includes promoted body-queue rows, whose wire size `bq_bytes` also charges, so the `jq` line above counts those bytes twice. IBD pins share the batch's block until Class A commits it, so from load to the write `pin_est` also counts its output scripts (24 B plus the script per output), and the `jq` line counts those twice too. A pin that still shares the block after the write is not in it. `spend_notes` / `spend_dir`: spend-delta notes and page directory. `conf_plans`: confirm header plans and their maps |
| `bq soft=n/win RAM=` | In-RAM body-queue count vs 1-min confirm window at tip rate + heap MiB (**raw only**) |
| `conf_plans` / `plans=` / bq / conf pipe | Header plans + body-queue + confirm pipeline sizes (no process pin FIFO). Sizes does not print parent-cache `load thru=` / `bodies=` (those snapshot slots were always 0) |
| `conf loadq=` / `scriptq` / `writeq` | Real queue contents (loadq cap **14**) + pipeline-wide `parents=` + feed ready/inflight. A batch whose sender is parked on a full queue counts, so a depth can read one past its cap (`scriptq=5/4`) |
| `txhead` | Segmented `tx.head.*` (open head + sealed heads/fuses; logical sizes) |
| `sh` | SH catalog runs / tip heads |
| `heap … wloc= h2h= fence= fuse8= mphf_g= mphf_occ= class_c_l2= accounted= residual=` | Approx process **heap**: BQ + write loc packs (`wloc=`) + `height_by_hash` + height fence (`Arc` snapshot for leftover TipOnly; a confirm extend while that snapshot is live copies the whole run vec, ~15 MiB at tip) + confirm wire + sealed fuse **heap** (`fuse8=`, 0 after mmap) + FdOnly BDZ `g` heap (`mphf_g=`, 0 after open) + compact occ supers (`mphf_occ=`) + Class C L2 images; residual = anon − accounted. Mapped `.fuse8` / occ are `file=`. Load-ahead CreatePins stay in the retain sum from the live snapshot and are not a sizes token. |

## Residual heap audit (872k / ~1.42 B creates)

A 2026-08-13 `ibd: sizes` snapshot at `class_a≈1.416B` (mainnet.log) showed
`anon≈2.2 GiB` vs `accounted≈13 MiB` (`residual≈2.2 GiB`). That gap was a
**meter hole**, not an unbounded leak. The missing retain is almost all
intentional:

| Retain | Approx at 1.42 B creates | Notes |
|--------|-------------------------:|-------|
| **Sealed `tx.head` fuse8** | **0 heap**; ~1.5–1.6 GiB `file=` | Read-only mmap of every sealed `.fuse8` (~9 bits/key). Kernel may drop hot fuse under pressure; next `contains` faults the file. |
| **Open `tx.head` table** | **128 MiB anonymous RSS** per unsealed segment (one; 256 MiB while a seal is in flight) | Private slot array. Probes and inserts hop it, so a probe costs no syscall. It is not a file and the kernel cannot reclaim it as page cache. A meta v1 head gets its slot fingerprints written from `txid.body` on first open (one mix per row, `rebuild_workers` threads, once). `head_map_bytes` in the sizes line is this RSS. |
| **Sealed BDZ `g`** | **0 heap** | Header only; 4 KiB `g` pages via uring stream (`KIND_MPHF_G`). Hot pages are kernel `RssFile`. FdOnly because a mapped miss serializes one fault per lookup thread; the ring keeps 128 pages in flight. Do not mmap packed `g`. |
| **SH BDZ3 occupancy** | **supers heap** (`mphf_occ=`); ~150 MiB `file=` at ~1 B SH keys | Read-only map of the `NN.mphf` prefix through occ (not tags). Rank popcounts mapped bytes. |
| **Class C L2 `strong_tx`** | **~177 MiB** logical; RSS is that prefix rounded up to pages | 1 bit/create. One anonymous 1 GiB address reservation (16 MiB on the test layout), commit the used prefix. No retired copy. Open reads `strong_tx.body` into the reservation in 16 MiB chunks, not through a whole-body buffer. `class_c_l2=` stays the logical body. Not a map of `strong_tx.body`: `MAP_SHARED` would write before the tip barrier, and `MAP_PRIVATE` of the file would COW each `set_bit`. |
| **Mempool schema 4** | Slot table ~6 MiB at 128k + body weight, up to twice the live payload bytes | InRam `slots`/`body` Vecs + `pwrite`. An admit compacts before it appends when dead payloads reach the live payload bytes, so a full pool that reuses the slot each eviction frees cannot grow the body without bound. Live set is also the graph. Not mapped. |
| **`height_by_hash`** | **~74 MiB** at ~962k (hashbrown doubles to 2²¹ buckets past 917,504 hashes; `h2h=` charges 48 B/key, ~46 MiB) | In-process confirmed hash→height map, keyed by the block hash's own first eight bytes. `has_block` and `is_connected` both read it; there is no second best-chain hash set. Incremental on tip extend/shrink; full `0..=tip` walk on open / invalidate only. |
| **Milestone header path** | 33 B × (live heights + retained prefix) | Tagged slots. The dropped prefix stays until it is as long as the live tail, so a long lead holds about two ranges, then the tail is moved once. While the vec is non-empty, a missing height in the live range is not an ancestor of the milestone. Each load pack drops heights at or below the confirmed tip. An empty path reads the confirmed chain. |
| **Spend-delta notes** | **~68 MiB** open in IBD + 16 B per sealed note (~32 MiB at the cap, plus a directory of 256 KiB, 512 KiB past 2²¹ notes); **~170 MiB** peak while a checkpoint at the cap sorts; a few hundred KiB at the tip | Open notes are one hash map keyed by slot index (`abs / 8`). Each checkpoint allocates the next window's map before the freeze, sized from the window it closes plus a quarter, capped at 2²² buckets: a window at the 2,000,000-note cap gets the full map, which holds the cap plus a full write phase (a `writeq` of runs, about 450,000 notes) without a rehash. The freeze only swaps maps; a window with no notes keeps its map. The checkpoint then sorts the frozen notes into a slot-ordered array with a key-range directory and drops the map; that array lives until the commit installs. During the sort, the next window's map (~68 MiB), the frozen map (~68 MiB, read until the array replaces it) and the new array (~32 MiB) are all live: about 170 MiB at the cap, plus the prior array when a failed checkpoint left one. After the sort, about 100 MiB while the next window fills. With a disconnect since the last freeze, the freeze also copies every note (~32 MiB at the cap) under the confirm exclusion to judge it. `notes_ram=` on the `store: spend delta` lines is logged after the commit and misses the sort peak. The merge streams in chunks capped by `Policy::merge_chunk_bytes` (8 MiB default), reading each chunk's committed records into a chunk-sized buffer, merging into a second chunk-sized buffer, and appending straight to the active segment before moving on, so the full `merge_read_bytes=` (~70 MB at the median of a 2026-11-19 mainnet IBD, ~200 MB at the most) and `new_record_bytes=` are no longer held in RAM all at once. Records reclaim carries still go into their own buffer (`carried_bytes=`), dropped when the commit installs; none is a map or an allocation per page. Fold rounds add one page image, one `fold` buffer and one buffer of pages over zeroes, together up to 4,096 pages (~16 MiB) a round, all kept across rounds. Not in `accounted`. |
| **mimalloc arenas** | **anon − accounted** after IBD | Product bins are global mimalloc. IBD allocates/frees GiB-class transients; `free` is not `munmap`. After tip catch-up, `anon=` can stay fat while `accounted=` collapses. The 2026-08-13 measurement read that as allocator residue. The 2026-11-19 harness linked `libmimalloc-sys` 0.1.49 (mimalloc v3.3.2, default `purge_delay` 1,000 ms). Product bins now link `mimalloc` 3.7.3 (the crate version is the mimalloc version, secure mode off). Purge runs when a thread allocates, or when the node calls `mi_collect(true)` every 30 s from startup until shutdown (`alloc_purge`). That harness kept freed memory, large blocks and small objects alike, in `RssAnon` for 5–6 s while another thread allocated and indefinitely when none did, and `MIMALLOC_PURGE_DELAY=0` returned it at once. On that day's mainnet IBD, anon stayed ~220 MiB higher for 3–12 s after each spend checkpoint. A quiet tip after that peak left the unpurged pages committed, and the kernel swapped them. The 30 s collect decommits slices already freed, including ones sitting in swap. Fuse mmap does not mean RSS equals fuse. Do not `malloc_trim` a mimalloc process. Optional operator: `MIMALLOC_PURGE_DELAY=0` decommits on the free itself. |
| **Process baseline** | **~90 MiB** | Visible at genesis (`class_a=476`, `residual≈93`). Allocator arenas, rustc runtime, net. |

Meters `fuse8=` / `mphf_g=` / `mphf_occ=` / `class_c_l2=` enter `accounted`.
`accounted` (`AccountedHeap::bytes`) does **not** include the spend-delta open
and sealed notes or a checkpoint's merge, the `tx.head` seal build, or the IBD
work-path maps (`work` is its own token). Those land in `residual`, and the
in-flight pin allowance (1 GiB less `accounted`) does not see them. The
The `owned.heap` meters and `work.map_bytes` print most of them on each full
`ibd: perf_full` line; they are meters only and do not enter `accounted`. The
compact 5s line prints only the RSS summary. A checkpoint's merge buffers and
the `tx.head` seal build are transient and not metered.
`fuse8=` / `mphf_g=` are **0** after open (mmap / FdOnly). `mphf_occ=` is
supers only (mapped occ is `file=`).
Mapped fuse / occ RSS is `file=`, not a fake leak.

The same JSON fields (`owned.head.class_a_n`, `rss_anon_kb`, `owned.head.fuse8_bytes`) are on each full `ibd: perf_full` line. The jq above selects them.

## Hard RAM (page-cache working set)

Process heap (BQ + L2 Class C + pins + mempool) is **a few GiB**. The
**hard** requirement is kernel page cache for the files each mode actually
touches. Census: [`SCHEMA.md`](../SCHEMA.md) (tip 962298, 1.42 B creates).

| Mode | Must stay hot | Approx | Cold (fault OK) |
|------|---------------|--------|-----------------|
| **Tip follow / Electrum serve** | Open `tx.head` + recent `txout`/`spent`/`txid` tails + SH main idx + mempool | **8–16 GiB** page cache + **~2–3 GiB** process | `seqsigwit` (except `getrawtransaction`), `txstat`, `input` (except a served block), sealed `tx.head` older than fuse-skip, archive `txout` |
| **Comfortable serve** (busy wallets, Electrum tweaks, RPC reconstruct) | Above + more `txout` + SH body slabs + `txid.body` | **16–32 GiB** | `seqsigwit` except rawtx; `txstat` except fee history / `getblockstats`; block filters and `sp_tweaks` except a serve of those indexes |
| **IBD pin+annotate (no thrash)** | **All** `txout` + **all** `spent` + `create.loc` (~3 GiB) + `txid.body` + `tx.head` | **~221 GiB** | **`seqsigwit` (~486 GiB)**, **`txstat` (~11 GiB)**, **`input` (~29 GiB)** — wire still holds witness. Optional `blockfilter` / `sp_tweaks` append here and are not read back |
| **IBD + reconstruct/getdata** | Previous + `seqsigwit` + `input` | **~740 GiB** | `txstat`, block filters, `sp_tweaks` |
| **SH tip materialize** | Two `txout` scans (16 MiB libc `pread` spans + 1 MiB write buffers); extract workers min(CPUs, free RAM / 1.5 GiB); ingest OA **~768 MiB** (2²⁵×24 B) | **~1.5 GiB** heap per extract worker (BDZ `g` + fuse + maps, or 1 GiB of postings buffers); pack ~8 MiB packed `g` + 16 MiB `body_buf` | No catalog k-way pages; no 64 × `.val` random-read set on the scan |

Packed schema 13/14 needed the whole **`tx.body` (~663 GiB)** hot for the same
pin/annotate work. Split Class A drops that to **~161 GiB** (`txout`+`spent`)
plus loc/identity. A **16 GiB** host can tip-follow (OPERATOR §16 GiB) but IBD
parent pin will be **disk-bound** on `txout`/`spent`.
