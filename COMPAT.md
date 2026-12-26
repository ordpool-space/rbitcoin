# Compatibility with Bitcoin Core

Pinned reference version: **Bitcoin Core v32.1** (the release nightly fuzz
runs).
Core's tests run from master `f3136990`, after v32.1
([`docs/core-functional.md`](./docs/core-functional.md)).

BIP324 v2 interop.
Package wire tracks BIP331 when rust-bitcoin exposes the messages
(**Q-48** / RB-007).

**0.x** is not a full Bitcoin Core RPC clone.
It is not Fulcrum.
A consensus split on mainnet is vanishingly unlikely.
Design contrasts: [`docs/architecture.md`](./docs/architecture.md).
The runbook is [`docs/operator/mainnet.md`](./docs/operator/mainnet.md).

A Core, Electrum, or Esplora difference that looks like a bug is often
**intentional**.
Read this file before changing shipped behavior.
Name the row you are changing.
Do not mix unrelated dialect work into the same step.

## Reference order for the Esplora dialect

By default an Esplora REST route answers as the first of these that defines the answer:

1. Bitcoin Core, for a value Core defines.
2. mempool/electrs, pinned at `e55bd2a`.
3. Blockstream/electrs, pinned at `a5e1bd6`, for a route mempool/electrs does not have.

A row in this file wins over that default, including where copying a reference would copy a bug. Such a row states its reason and is pinned by a test. Later entries cite these rules by number.

`vsize` in `/mempool` and `/mempool/recent` follows BIP141, `ceil(weight / 4)`, as Bitcoin Core rounds it (rule 1); `/mempool` sums it per tx. mempool/electrs `e55bd2a` floors it (`src/util/fees.rs:16`, `tx.weight().to_wu() / 4`, summed for `/mempool` at `src/new_index/mempool.rs:728-731`). Blockstream/electrs `a5e1bd6` rounds up (`src/util/fees.rs:26`).

## Active product track

Full **P2P participant** (blocks + tip-mode tx relay) and **wallet-client
backends**.

Those backends are in-process **Electrum** (confirmed + unconfirmed, libre-relay-class
admission) and optional **Esplora-compatible REST** for the same role (history,
UTXO, broadcast, block/tx fetch by id). Optional **Core-class JSON-RPC subset**
(see [`docs/rpc.md`](./docs/rpc.md)) — not full Core wallet / mining parity.

**Scripthash index (`--sh-index`) defaults off**. Electrum/Esplora **start without it**; address/scripthash methods fail closed (`scripthash index disabled`). Txid/outpoint/block/broadcast/fees work. Which wallets use that surface: [`docs/wallets.md`](./docs/wallets.md). Lightning chain sources: [`docs/lightning.md`](./docs/lightning.md).

On/off costs and start/IBD/tip behavior: [`docs/operator/storage.md`](./docs/operator/storage.md)
(Scripthash index). Disable later leaves SH files on disk; follow does not
wait on SH materialize.

**Scripthash index availability.** Address and scripthash reads can be refused with two more 503 bodies.
Both mean "ask again". The spend index's own refusals follow them.

### scripthash index rebuilding

`scripthash index rebuilding`: the index hit a fault and is being rebuilt from the chain in the background.

A fault is one of:

- a torn page after ENOSPC
- a failed unlink or append
- a history read that tripped over a torn key

Every address and scripthash route answers it, for every script, until the replacement index is published (minutes on a small store, longer on a large one).
Blocks keep connecting meanwhile.
The txid, outpoint, block, broadcast and fee routes are unaffected.
Electrum returns the same text as a JSON-RPC error, and sends no `blockchain.scripthash.subscribe` notifications while it lasts.
`blockchain.scripthash.unsubscribe` still works.
When it ends every subscribed script is read again.
Retry with backoff.
`RBITCOIN_SH_AUTO_REBUILD=0` leaves it in place until a restart ([`docs/crash-recovery.md`](./docs/crash-recovery.md)).

### scripthash index updating

`scripthash index updating`: a disconnect (a reorg) is rewriting the index for the block it removes, or a read overlapped one.

It is answered while that rewrite runs, once per disconnected block.
A reorg of N blocks can refuse requests N times, each for the length of that block's unlink and flush.
A request already running when the rewrite starts is refused after it finishes rather than answered from the half-rewritten index.
Retry at once, or after a short pause.

Neither body means the data is wrong, and neither is a reason to rescan the wallet.

### scripthash spend index

With `--sh-spend-index`, an Esplora read of a script above `--max-sh-creates` that the spend index cannot answer is **503** `text/plain` with one of three fixed bodies. Each starts with `scripthash spend index: `, so a client detects the class from that prefix and the cause from the rest.

| Body | Cause | `Retry-After` |
|---|---|---|
| `scripthash spend index: building` | the script is not tracked yet, its spend history is not complete, or the index has no applied height yet | `60` |
| `scripthash spend index: page read budget exceeded` | a page read more than `--max-sh-creates × 3` store pages, or `/utxo` or the stats would read more than `--max-sh-creates × 3 × 10 / 13` creates plus spending transactions, or that many outputs paying the script plus spending transactions | none: asking again gives the same answer |
| `scripthash spend index: view too far ahead` | the page's view is more than 8 blocks above the index's applied height, or those blocks alone read more than a page may | `10` |

They are answered on the paged routes in both orders, on `/utxo` and on the stats, for an address and for a scripthash. The multi-script routes (`POST /addresses/txs`, `POST /scripthashes/txs` and their `/summary`) and Electrum do not read the index: there the cap answers as without it. A cursor that is not in the script's history is **422** `after_txid not found` before any of them, unless looking for the script in its inputs and outputs already takes the page's budget: then it is `page read budget exceeded`. Without `--sh-spend-index` the cap answers as it does otherwise (`scripthash join exceeds --max-sh-creates`).

An answer the spend index serves decodes the transactions that pay the script, and two bodies of the cap bound that. Both are **503** without `Retry-After`: asking again gives the same answer.

| Body | Cause |
|---|---|
| `scripthash join exceeds --max-sh-creates (a transaction paying the script has <outputs> outputs, cap <N>)` | a transaction the answer has to decode has more than `N × 3 × 10 / 13` outputs in total. It pays the script, or it pays another script with the same create list and is no row of the answer |
| `scripthash join exceeds --max-sh-creates (at least <outputs> outputs, cap <N>)` | the transactions of a page pay the script more than `N × 3 × 10 / 13` times beyond once each |

A page above a transaction of the first kind that pays the script ends before it with a small enough `limit`, and the rows below it are read with it as the cursor or in the other order. One that pays only another script is no cursor, and a smaller `limit` can still meet it: the rows below it are read in the other order. A transaction that only spends from the script is listed whatever its output count.

### Query surface intent: wallet clients, plus 0.8 electrs drop-in

**Goal:** serve **wallet software** (Electrum, Sparrow, custom wallets, light
clients that already know their addresses/scripthashes or exact txids/block
ids).

**0.8:** drop-in **mempool/electrs or Blockstream electrs HTTP** so nginx
`/api/` can retire electrs. Where the two differ, the
[reference order](#reference-order-for-the-esplora-dialect) decides.

Core JSON-RPC for that stack is TCP plus an
opt-in Core cookie (`--rpc-cookie-file`), which stock mempool `CORE_RPC`
uses unpatched; a unix-socket patch (filesystem auth) stays optional.

mempool.space **Node `/api/v1/`** (MariaDB, cubes, mining, lightning) stays
their process. Address-prefix
search is **not** in 0.8 (**404**). Surface table below.

**Non-goal (stays):** address-prefix autocomplete, Liquid/assets, in-binary
mempool.space catalogue UI (`/api/v1/`).

Opt-in `GET /block-template`
is GBT (same JSON as RPC), not explorer search.

Block/tx **by full id** and
address/**exact** scripthash history exist so wallets, APIs, and (after 0.8)
electrs-shaped explorers can verify and sync.

`--max-sh-creates N` (default **10000**; **0** = unlimited) refuses unpaged Electrum/Esplora SH
joins with more than N creates (transactions paying the script). Outputs have their own bound,
`N × 3 × 10 / 13`: a create can pay the script more than once and can carry more outputs than N, so
a join the create count admits is refused only past that many outputs paying the script, or for one
transaction paying the script with more outputs than that in total. Esplora answers HTTP **503**. Electrum answers the JSON-RPC error
`scripthash join exceeds --max-sh-creates`. Stats stay full when under the cap.

`--heavy-sh-creates N` (default **10000**; **0** = off) runs SH joins, paged
history reads, and streaming history walks whose creates or accumulated decoded
outputs (`create.loc` `n_out`) pass N one at a time across the node; lighter
reads stay parallel. Outspends replies over 10,000 entries share that one turn
whatever the flag says (see the Tx row).

A create is a transaction that pays the script, not an output. The unix-socket
`/internal/address/:address` and `/internal/scripthash/:hash` stats skip
`--max-sh-creates` (still under `--heavy-sh-creates`), and so do their
`/history` lists; see the `/internal/*` row.

`--sh-spend-index` (default **off**, needs `--sh-index` and a cap above 0) keeps the spending transactions of every script above `--max-sh-creates`.
The index keeps the cap it was first built with: after a start with a lower one, a script between the two is not tracked and gets the cap's **503**.
A background scan after catch-up finds the scripts already above it, and a script that crosses it later is tracked from that block.
A background backfill fills each tracked script's history, at the read budget `--sh-spend-backfill-read-kib-s`.
Health `GET /progress` carries its state as `sh_spend_index` ([`docs/operator/operations.md`](./docs/operator/operations.md#scripthash-spend-index)).

Once a script's history in the index is complete, the Esplora `/address/:address` and `/scripthash/:hash` pages (`/txs`, `/txs/chain`, `/txs/summary`, every cursor, both orders) answer above the cap with the body the uncapped join gives.
Until then they answer one of the bodies under [scripthash spend index](#scripthash-spend-index).
The index must hold every block up to at most 8 blocks below the page's view; those are read from the blocks, with a read budget of their own of the size of a page's.
A page may read `N * 3` store pages of 4 KiB (30000 at the default cap), what a join of N creates reads at 3 pages each.
It reads the create list and the spend lists from the cursor's block on, except that pages appended to a list one at a time are read from the first of them.
The outputs its cursor spends count against the same budget, and on `/txs/summary` those its rows spend.
Its rows take the output bounds of a page of a short list above, with the same two bodies.
A page that reads more is refused.
Above `--heavy-sh-creates` creates plus spending transactions a page takes the heavy turn.
Electrum and the multi-script `POST` routes keep the cap.

`/utxo` and the stats of the same script are answered from the index as well, under the same 8-block gap and heavy turn.
They read every create and every spending transaction, so their bound is on entries: at most `N * 3 * 10 / 13` creates plus spending transactions (23076 at the default cap).
A transaction can pay the script more than once: the outputs paying it plus the spending transactions keep to the same bound, checked while the creates are read.
Above it they are `page read budget exceeded`, before any spending transaction is read, except the stats that `--sh-totals` keeps and the sets that `--sh-unspent` keeps.

`--sh-totals` (default **off**, needs `--sh-spend-index`) keeps the chain stats of the scripts the spend index tracks, so Esplora `/address/:address` and `/scripthash/:hash` answer them above the cap, whatever the size of the script, with the body of an uncapped join.
No request computes them: one background thread seeds them at the backfill's read budget, once a script's spend history is complete.
Without being asked it goes over every tracked script, one after another; a script a read asks for goes first.
A read of a script before its seed is answered from the spend index when the script is within its bound.
Above it the read is **503** `scripthash totals not yet kept, seeding` with `Retry-After: 60`.
Either way the script is seeded next.
The kept totals then move with the chain, and catch up with blocks they missed.
A read at most 8 blocks from the kept height adds or subtracts those blocks, holding the heavy turn. The first block is read whatever it costs, each further one only while the reads so far are within a page's read budget; past it the answer is `page read budget exceeded` below the kept height and `view too far ahead` above it.
A farther `?asof=` view is answered as without the flag.
`mempool_stats` of a script the spend index does not answer count the confirmed coins a pooled tx spends from that tx's prevouts, under the heavy turn when they are of more than `--heavy-sh-creates` transactions.
At most 65536 scripts are kept; beyond that the stats are refused with the cap's 503.
A script electrs does not index gets no kept totals.

`--sh-unspent` (default **off**, needs `--sh-spend-index`) answers `/utxo` of a tracked script from a kept unspent set, so its cost is bounded by the unspent outputs and the blocks since the set's anchor, not by the script's history.
Each tracked script has one set, its unspent outputs as of a block at least 6 below the scripthash view it was seeded at.
A read starts from the set, adds the blocks above it, and lays the mempool over the result.
One background thread seeds the set of every tracked script at the backfill's read budget and moves it forward once its anchor is more than 144 blocks behind the block 6 below the view.
A script without a set, whose set's block a reorg took out of the best chain, or whose set is more than 6 blocks below the view and whose added blocks read more than a page's budget, is **503** `scripthash totals not yet kept, seeding` with `Retry-After: 60`, and is seeded next.
Of a script above `--utxos-limit` the set holds the oldest N + 1 outputs; when the blocks above the set spent so many of them that the read has to look for others past its budget, it stays that 503 until those blocks are 6 deep.
A view below the set's block (`?asof=`) is answered as without the flag: from the spend index within its bound, else `page read budget exceeded`.
A read from a set of more than `--heavy-sh-creates` outputs holds the heavy turn, and so does one whose at most 6 added blocks read more than a page's budget.
At most 65536 set files and `--sh-unspent-max-bytes` bytes (default 2147483648) are kept; a new set removes the ones a request read least recently.
A byte cap below the largest set `--utxos-limit N` allows, 137 + 56 × N bytes, is refused at start.
Without room for one more set of that size, only a read has a script that lacks a set seeded.

`--utxos-limit N` (default **500**) refuses a `/utxo` above the cap with more than N unspent outputs at the view, before or after the mempool is laid over it: **400** `Too many unspent transaction outputs (>N). Contact support to raise limits.`
With `--sh-totals` holding the script at the view's block, its confirmed unspent count is checked before the lists are read.
Flag, default, status and text are electrs' (`TooManyUtxos`).
Two differences are deliberate.
electrs checks every script; here a script at or below `--max-sh-creates` is bounded by the cap and answers whatever its count.
electrs refuses once the running set exceeds the limit at any point of the history; here the limit judges the outputs unspent at the view, because those are what `/utxo` returns.
A set with more than the limit is kept as a marker holding the limit and one of its coins, the oldest.
A read from a marker goes on over the script's outputs after them: the **400** while more than the limit are unspent, and the outputs once they are not.
A read that passes a page's budget on the way is the **503** above, and its script is seeded next.

**Coins only.** Scripthash balance, Electrum `listunspent`, Esplora `/utxo`,
the funded and spent counts in Esplora `chain_stats` and `mempool_stats`,
and the `/txs/summary` `value` skip an output Core never adds to the coins view.

That output is a script that starts with
`OP_RETURN` (the witness commitment too), or one longer than 10,000 bytes.

**Outputs electrs does not index.** Every scripthash view, confirmed and
mempool, Esplora and Electrum, leaves out an output whose script starts
with an opcode of class `ReturnOp` or `IllegalOp` in legacy script
(`OP_RETURN`, `OP_RESERVED`, `OP_VER`, `OP_VERIF`, `OP_VERNOTIF`,
`OP_RESERVED1`, `OP_RESERVED2`, the disabled opcodes, `0xba` to `0xff`), as
mempool/electrs run without `--index-unspendables` does (`is_spendable`
through `is_provably_unspendable_`). Such a scripthash has no history,
`tx_count` 0, and zero stats. That holds for a transaction spending such
an output too: electrs writes a spend row for every prevout, but its
bitcoind never admits such a spend, because the script fails. Here a script
fault from the trusted peer is warn-and-applied, so the spend can reach the
mempool, and it stays out of that scripthash's views, also after a restart
over a saved pool. Blockstream/electrs `new-index` skips only a script that
starts with `OP_RETURN` (`is_spendable` through
`is_op_return`), so there a script starting with another of those opcodes
keeps its history.

**Deviation from electrs: `scriptpubkey_type`.** Three rare kinds of script
have another type here than in mempool/electrs (`TxOutValue` in
`src/rest.rs`). `multisig` is what Core's `Solver` matches as a bare multisig,
with up to 20 keys. electrs stops at 15, so one with 16 to 20 keys is
`unknown` there. Up to 15 it looks only at the length (37 bytes or more), the
first opcode and the last two, so a script with other bytes in between, or
with more or fewer keys than it names, is `multisig` there and `unknown` here.
A script that starts with an opcode of the list above other than `OP_RETURN`
is `unknown` here and `op_return` there.

**Deviation from electrs: scripts longer than 10,000 bytes.** electrs'
`is_spendable` has no size rule, so it counts such an output as funded and
unspent. Here the transaction that paid it stays in that script's history
and `tx_count`, as in electrs, but it funds no coin: no balance, no UTXO,
no funded count or sum, summary `value` 0. Consensus never lets it be
spent (Core's `IsUnspendable`, `MAX_SCRIPT_SIZE`), so a balance for it
would be value nobody can move.

The genesis coinbase is in no scripthash view: no history row, balance, or
UTXO. It cannot be spent, and Electrum height `0` means mempool.

**Replaced blocks.** `chain_stats` count only the active chain. A disconnect
removes the block's rows from the scripthash join, so a transaction that the
replacing block confirms again counts once, and an output only the replaced
block paid counts never.

electrs (`mempool/electrs@e55bd2a`, `src/new_index/schema.rs`) keeps a
history row per indexed block, keyed by height and position in the block
(`:1916-1922`). `stats_delta` keeps a row when the block that confirms its
txid on the best chain has the row's height, not when it is the row's own
block (`:1062-1078`). `reorg` deletes the rows of the blocks that the header
list it holds rolls back (`:288-320`, called from `update` at `:351`).
Until the first sync writes its tip (`:387`) that list starts empty on every
start (`:67-78`), and once the rollback tip is written a failed deletion is
not retried (`:336-351`). A row left from such a block, whose transaction the
active chain confirms at the same height, counts a second time in
`funded_txo_count` and `funded_txo_sum` (and, for an input spending the
script, in `spent_txo_count` and `spent_txo_sum`). Funded less spent then
differs from the script's unspent value by the duplicated outputs that pay
the script less the duplicated inputs that spend it: a duplicated spend
offsets only the input it spends, not change the same transaction pays back
to the script. `tx_count` is unchanged, because rows of one block count each
txid once (`:1080-1090`). Regtest:
`a_replaced_block_leaves_no_output_in_the_chain_stats`
(`crates/rbitcoin-esplora/tests/esplora_sh_journey.rs`).

`GET …/txs/summary` is a **dialect** route (not Blockstream Esplora `API.md`).
Shape and owner row: [Esplora REST surface](#esplora-rest-surface).

**Product:** `/tx/:txid/outspend/:vout` and `/outspends` emit Blockstream
`vin` (spending input index) from the schema-22 spent slot. Mempool overlay
uses the hub tx’s input index. Unspent remains `{spent:false}` with no `vin`.

Full `/tx/:txid` JSON still has `vin[]`. Electrum has no outspend-vin surface.

## Intentional differences

When a Core functional script is red, whether the node or the harness
changes is [When a script is red](./docs/core-functional.md#when-a-script-is-red).

| Area | This node | Bitcoin Core |
|------|-----------|--------------|
| Datadir per network | One `--datadir` per network; the node never derives a subdirectory. `{datadir}/network` records the network and its message start, and a start on another network or signet challenge is refused | `-datadir` holds `testnet3/`, `testnet4/`, `signet/`, `signet_<message start>/` (custom `-signetchallenge`), `regtest/` |
| Chainstore | Relational archive (fd tables; [`docs/io-modality.md`](./docs/io-modality.md)) | blocks/undo + LevelDB chainstate |
| Historical blocks | Reconstruct from archive; tip via body queue + peer wire | `blocks/` blk*.dat |
| Transport | **BIP324 v2**; v1 only on a `--net-permission-bind v1@` listener for a local wallet indexer (own port, loopback or private address) | v1 + v2 |
| CJDNS peer reporting | With `--cjdns-reachable`, an accepted `fc00::/8` peer reports `cjdns` in `getpeerinfo` and `rbitcoin_peers{network}` even when `--only-net` excludes CJDNS. The label describes the connection; outbound eligibility and `getnetworkinfo` reachability still follow `--only-net` | v32.1 and master `e3a72a3` report that inbound peer as `not_publicly_routable` when `-onlynet` excludes CJDNS: [the IPv6-to-CJDNS conversion requires CJDNS in the reachable-network set](https://github.com/bitcoin/bitcoin/blob/e3a72a374435ad3266c8931846bbcdb7b0e5e7c2/src/netbase.cpp#L910-L916) |
| Mempool structure | Cluster graph + chunks. Each cluster is linearized by ancestor-set feerate, then Core's `PostLinearize`, then chunked with Core's rule (a chunk absorbs the one before it only at a strictly higher feerate, so equal feerates stay separate chunks). No spanning-forest search: a cluster whose best chunk is a union of overlapping ancestor sets can get a lower chunk feerate than Core, so `fees.chunk` / `chunkweight`, `getmempoolcluster`, `getmempoolfeeratediagram`, template order and eviction rank can differ for it. On random clusters of up to 16 transactions under 1% of transactions got a different chunk feerate than the optimal diagram | Cluster mempool: spanning-forest linearization (SFL) under a cost budget, optimal with minimal chunks when the budget allows |
| Admission policy | **Libre-relay-class** (0.1 sat/vB, no dust, full RBF). P2P admits any nVersion. RPC-submit (`sendrawtransaction` / `testmempoolaccept` / `submitpackage`) rejects `"version"` outside 1–3, as Core does. That check runs before admission, so a tx that also fails `CheckTransaction` or is a coinbase says `version`, where Core, which asks version in `IsStandardTx`, gives the other reason. Version 3 follows BIP 431 TRUC as Core does (one unconfirmed parent and one unconfirmed child, both version 3; at most 10,000 vB, or 1,000 vB with an unconfirmed parent). A second child that pays its own fee floor evicts the first when it pays Core's replacement fee, which Libre's replace-by-feerate does not relax (sibling eviction, Core `insufficient fee (including sibling eviction)` otherwise), sent alone or as a package member, as Core's per-transaction pass does. A package member that needs the package feerate and a 1p1c pair get `TRUC-violation`, as in Core. A multi-tx `testmempoolaccept` member that breaks TRUC with another member gets `reject-reason` `TRUC-violation` on its own row, as every member gets its own row there; Core stops at that failure and gives every row `package-error` with its detail text. A 0-value spendable output is still dust, with Core's ephemeral-dust exception: a tx may carry one when it pays no fee (base or modified), and any child of that tx must spend it (`missing-ephemeral-spends`). Alone such a tx is only a low-fee parent, so it enters through `submitpackage` or 1p1c beside the child that pays for it. 1p1c from a peer follows Core's reconsiderable-rejects and orphan-and-refetch model: a peer-originated parent that fails only on fee (below the rolling floor `mempool min fee` or static `min relay fee`, or `insufficient fee` for the pool txs it replaces) is recorded in `recent_rejects_reconsiderable` (cleared on new tip; as an rbitcoin extension beyond Core, a positive `prioritisetransaction` delta bypasses the reconsiderable fast path on direct tx receipt, while `inv` classification stays suppressed until the next tip; resetting a negative delta back to `0` also stays suppressed until the next tip) and, when it is under the fee floor, also retained in `extra_compact` solely for BIP152 compact-block fill (never for 1p1c lookup). Local `sendrawtransaction` does not pair a child with a fee-rejected peer parent (matching Core; use `submitpackage`). Announcements for a reconsiderable parent are ignored (`WTx` invs, and `Tx` invs when `txid == wtxid`, matching Core), while an arriving child missing that parent parks in the orphanage and requests the missing parent(s) by txid from the child's peer; an orphan missing more than one reconsiderable non-segwit parent (`txid == wtxid`, matching Core) or any parent txid in hard `recent_rejects` (non-segwit hard rejects; segwit hard rejects key only `wtxid` to avoid witness-malleation censorship, matching Core) is neither parked nor requested and is recorded in hard `recent_rejects` by both txid and wtxid. When a reconsiderable parent is resent by a peer with no waiting orphan, revalidation is skipped; when that peer has a waiting orphan, `Find1P1CPackage` erases already-pooled orphans, pairs the parent with that peer's newest announced waiting child (skipping in-flight promotions, hard-rejected child txids, and any child that fails to spend the parent's dust; walking by per-peer announcement sequence without Core's separate `reconsiderable` sub-key in `ByPeer`), and evaluates the pair once on combined modified fee (`prioritisetransaction` deltas included, resolving live mempool prevouts) over the sum of the members' sigop-adjusted vsizes against the rolling floor and static min relay feerate, as Core's package `CheckFeeRate`. If a paired dust-free parent that failed on the fee floor now clears it, it enters on its own first and promotes orphans normally. If package validation fails on the child, fee floor, or trim (other than an unresolved prevout, concurrent duplicate, durable store fault, or `mempool full`), the `(parent, child)` package hash enters `recent_rejects_reconsiderable`; for non-hard package/pool failures (fee, trim, cluster limit, RBF) nothing else is recorded and the child stays parked for every announcer, as Core since #36506, so a stuffed-witness parent cannot censor it, whereas a hard child-specific failure removes the child globally. A parent script/commit failure, unresolved prevout, or `mempool full` leaves the child parked without caching the package hash (a parent failing scripts inside a 1p1c pair adds ban score 10 to its sender, whereas Core's package path assigns none). The pair replaces a pool conflict as Core's 1-parent-1-child package RBF, priced by the pair together, including a pair whose parent failed only on the fee floor. Libre's replace-by-feerate does not apply to a pair, and neither member may spend a pool tx while the pair replaces, as in Core. A pair that fails it caches only the package hash and leaves the child parked. Another witness of a pooled tx (as Core since #36506), sibling eviction (`insufficient fee (including sibling eviction)`), `mempool full`, and `ClusterTooLarge` enter neither `recent_rejects` nor `recent_rejects_reconsiderable` (unlike Core, which places sibling eviction and `mempool full` in `recent_rejects_reconsiderable` and `too-large-cluster` in hard `recent_rejects`), so those are fetched again from other announcers. Orphanage caps unique orphans at 3,000 / 10.1M WU (404 kWU per-peer reserve) and global announcement latency score at 3,000 (`1` per announcement plus `vin.len() / 10` per unique orphan), evicting the oldest announcement (`seq`) from the highest DoS-score peer (`max(memory/reserve, latency/(3000/peer_count))`) across the latency, count, and weight caps. Not a pay-to-anchor special case. Feerate, RBF, min relay and `-blockmintxfee` use Core's sigop-adjusted size `max(weight, sigop_cost × 20)` (`--bytes-per-sigop`, `0` disables). Cluster and package count/size limits and the block weight budget count raw weight, unlike Core, so the adjustment never becomes a per-tx sigop cap. No 16,000 sigop-cost standardness cap; admission and template selection share a strict 80,000 minus `--block-reserved-sigops` budget (default reserve 400). P2P `accept_tx` has the minimum relay feerate and no absurd-fee or `-maxtxfee` cap; RPC submit keeps Core's default `maxfeerate` of 0.10 BTC/kvB (`0` unlimited). That split is intentional: the signer chose the fee. Admission runs Core `CheckTransaction` before its other checks, as block validation does for each transaction, so a negative output, an output above `MAX_MONEY`, and an output sum above it carry Core's reasons. Then, as in Core `PreChecks`, the checks that need only the tx and the tip (Libre shape, locktime finality) come before the mempool and coin lookups, so a non-final tx with a missing parent is `non-final`, not an orphan, and BIP68 comes before coinbase maturity. Admission keeps a constant scriptCode, as Core standardness does (a legacy `OP_CODESEPARATOR` or a signature inside scriptCode is a policy reject and adds no ban score). It also bounds the legacy sighash work of one transaction at 32,000,000 bytes in all (`MAX_UNCONFIRMED_LEGACY_SIGHASH_BYTES`): each base hash is charged the bytes its preimage serializes (the transaction with every other scriptSig blank, plus the scriptCode and the hash type), a P2PKH input's one hash included, and an input that hashes nothing, such as a bare `OP_TRUE` or a witness input, adds nothing to it. A repeated (hash type, scriptCode) of one input is hashed and charged once. A P2PKH-only spend at the 400,000 weight limit serializes about 23.4 MB (467 inputs and 3,000 outputs), and a P2SH multisig spend with a hash type per signature stays near that, so a standard spend of any input count and any mix of hash types fits. A transaction that asks for more is refused with `legacy sighash work`. At the pinned Core this work is bounded by `MAX_TX_LEGACY_SIGOPS` (2,500 non-witness sigops per transaction, `CheckSigopsBIP54`), `MAX_P2SH_SIGOPS` (15 per redeem script) and the standard-prevout check, all in `ValidateInputsStandardness`. Admission has no counterpart of those three, so it bounds the hashed bytes directly instead. Block validation applies neither check. | Standardness + policy knobs (nVersion 1–3, `MAX_STANDARD_TX_SIGOPS_COST` 16,000, `-bytespersigop`) |
| Compact blocks | BIP152 **v2** receive + reconstruct + `getblocktxn` serve. Fill is live mempool + orphanage + `extra_compact` (cap 100). Outbound extra prefill is **on** unless `--prefill-compact=0` (10 KiB cap, extra-pool last; generate / submit / NewPoWValid pack txs not in the live mempool without delaying forward) | v1/v2 high-bandwidth + `extra_txn` cache (`-blockreconstructionextratxn`); Core #35558 prefill still unmerged |
| WTx inventory | BIP339 when peer also sends `wtxidrelay` | BIP339 |
| Peer mempool reply | BIP35 `mempool` is answered only for a peer with the `mempool` permission (`--net-permission mempool@<addr>`), from the session heartbeat: every live tx the peer's `feefilter` lets through, best chunk first, parents before children, in `inv` messages of at most 1,000 entries, and as far as the send budget allows at a time. A request during initial block download, or before the pool is purged after it, waits. A block-relay-only session gets no reply. A local tx in isolated broadcast is left out. Any other requester is disconnected unless it has `noban` | Same permission rule. Core also answers any peer when it advertises `NODE_BLOOM` (never here), sends up to 50,000 entries per `inv`, and does not wait for initial block download |
| Peer mempool request | `--peer-mempool-sync` (default off): once tx relay is on, BIP35 `mempool` goes to each `--connect` or `--trust-peer` peer that relays transactions, and five times more, 1, 2, 4, 8 and 16 minutes after the request before, because a Core that has just started lists only what it has loaded from `mempool.dat` and does not announce the rest. The same starts over when tx relay returns after a pause (IBD or the work floor), which discards the reply backlog. A repeat waits until the backlog is empty. Addrman, `addnode`-only, block-relay-only, feeler and inbound peers are never asked. Core answers a requester that has `whitelist=mempool@<addr>` (or when Core advertises `NODE_BLOOM`) and disconnects any other without `noban`, so only a peer the operator named can be expected to grant it. A tx announcement over the per-peer tracker cap (5,000) disconnects the peer, except from a peer this node sent `mempool`: there the excess waits in a per-session backlog of 33-byte entries, capped at the most transactions a 64-bit Core mempool of `--peer-mempool-max-mb` (default 300, Core's `-maxmempool` default) can hold: 513,698 by default, from at least 584 bytes per transaction in Core's `DynamicMemoryUsage`, so at most 16,952,034 bytes per session. Entries over that cap are dropped; entries inside it enter the tracker in arrival order as its rows are answered | Core never sends `mempool`. An announcement over `MAX_PEER_TX_ANNOUNCEMENTS` (5,000) from a peer without relay permission is dropped, not punished |
| Core mempool removals | `--core-zmq-sequence ADDR` (default off) subscribes to a Core node's `-zmqpubsequence=tcp://ADDR`. Core tells P2P peers about new transactions but never about dropped ones (size limit, expiry, a dropped parent). A report waits at most 60 s, and only the last one about a tx counts. Then an `R` tx leaves this pool with its descendants, unless it or one of them is unbroadcast or in isolated broadcast here. The wait lets a replacement arrive first, which Core reports as `R` and `A` before it announces it, so the pool records `replaced`. What replaces a tx, a single one or a package, follows the `R` as `A` at once. So once 1 s has passed, an `R` applies as soon as every `A` tx reported within that second is in this pool and the `R` tx still is too. With no `A` in that second it waits the 60 s. A tx Core took again after that is out until its `A` has waited. Core also does not announce a tx it dropped and took again to a peer it announced it to before, so an `A` tx the pool still lacks after the wait is asked of each `--connect` or `--trust-peer` peer that relays transactions. At most 100,000 reports wait; past that an `R` applies at once and an `A` is not checked. Not covered without `--peer-mempool-sync`, which compares the pools after such a gap (next row): what Core removed while no subscription was up, including before this node started, reports still waiting when this node stops, and messages Core discarded for a slow subscriber, which are logged. An `A` missed that way leaves a tx Core dropped and took again out of this pool until it confirms. The topic has no authentication. This is a subscriber only; the node publishes nothing over ZMQ. |
| Pool check against the peer | With `--peer-mempool-sync`, while one `--connect` or `--trust-peer` peer is the only peer this node takes transactions from, its reply to `mempool` is compared with the pool 60 s after the request, and besides the five repeats the request goes out every 600 s for that. While `--core-zmq-sequence` delivers messages it repeats only for a reason: a new subscription, lost messages, more than 100,000 waiting reports, or a comparison that did not run to its end, still at least 600 s after the last request, and otherwise once a day. Then a tx taken from elsewhere than a peer that Core has not reported after 600 s is asked for on its own, by the same two `notfound` answers, once it is no longer unbroadcast. A pooled tx older than the request that the reply did not list is asked for with `getdata` (500 per message, one message in flight), also one below the feefilter sent to that peer, such as a parent its child pays for: Core leaves it out of the reply but serves it on `getdata`. Never asked: a local tx in isolated broadcast, and a tx in the unbroadcast set, which no peer has requested yet (`sendrawtransaction`, `submitpackage`, Esplora `POST /txs/package`, or marked by a mempool import); a single tx from an Esplora or Electrum client is not in that set and is asked for. The first `notfound` only marks the tx, because Core also answers it for a tx it took after its last `inv` round to this peer; a second one at least 120 s later removes the tx with its descendants, `/mempool/removed` reason `peerdropped`. An ask with no answer marks nothing and clears an earlier mark. A reply that lists more txs than `--peer-mempool-max-mb` allows is not compared. A reply that leaves out more than 500 txs and more than half of the pool, both counted at or above that feefilter, is taken as partial, as from a Core still loading `mempool.dat`: nothing is asked. A `notfound` removes nothing when it comes from any other peer, when a second tx source is connected, or while the peer's best header is not on this node's active chain. | Core removes a tx (expiry, size limit, reorg) without telling its peers and never asks a peer whether it still has one |
| External P2P endpoints | `--external-ip` accepts literal IPs and Tor v3 onions with optional public ports. Omitted ports use the P2P listen port. With Tor-only listening, an omitted onion port uses the network default. An external onion is reported by RPC and eligible for Tor self-announcement with discovery and listening enabled, including on a marked inbound listener. With an external onion and no explicit marked listener, ordinary inbound loopback peers skip self-announcements | [Registers `-externalip` independently of peer permissions](https://github.com/bitcoin/bitcoin/blob/f0de87f040621468b956f01f526a43a010310501/src/init.cpp#L1861-L1867), uses the listen port when the port is omitted, and can resolve DNS |
| Tor listener permissions | `--listen=ADDR:PORT=onion` explicitly marks the Tor forwarding target. `--listen-onion` opens a dedicated marked loopback listener when no explicit mark is supplied. Both skip source-IP grants. With an external onion and no explicit marked listener, ordinary inbound loopback peers also skip source-IP grants. Explicit bind grants still apply | [`-bind=ADDR:PORT=onion` marks a Tor listener](https://github.com/bitcoin/bitcoin/blob/f0de87f040621468b956f01f526a43a010310501/src/init.cpp#L2237-L2245). [Core skips source-IP whitelist matching on onion binds and applies it normally on unmarked loopback](https://github.com/bitcoin/bitcoin/blob/f0de87f040621468b956f01f526a43a010310501/src/net.cpp#L1778-L1799) |
| I2P P2P | Native SAM acceptance, SAM 3.1-only negotiation and rejection of nonzero I2P peer ports align with the [Core reference](https://github.com/bitcoin/bitcoin/blob/cc27c50e87f348c154512a15f53cd552d4cd8844/src/i2p.cpp#L222-L232). Bare valid I2P peer targets default to port 0, following Core's network-specific default selection. Incoming is explicitly opt-in and requires positive inbound capacity. Ready I2P self-announcements work with `listen=0`. Electrum/Esplora forwarding retains SAM 3.1–3.3 negotiation; [operator behavior](./docs/operator/operations.md) | SAM 3.1 and port 0 only. Incoming defaults on with SAM configured; `-listen=0` disables it unless explicitly overridden. Self-announcement selection is gated by global listening |
| GetAddr | Core `MAX_ADDR_TO_SEND` / `MAX_PCT_ADDR_TO_SEND` (**1000** / **23%**), 24h per-bind cache. Each reply row carries the time it was learned: a gossiped `addrv2` time inside Core's window, discounted two hours, else five days back fixed at first serve; a catch-up reply keeps the same time. A full outbound session refreshes it after 20 minutes when it ends, never while live; newer gossip after Core's 1h/1d interval. A catch-up book flush merges only the time and keeps a session's cleared flags. A stored time more than 10 minutes ahead is backdated. Gossiped `addrv2` relay follows Core `ProcessAddrs`: it forwards a row only when the incoming message carries at most 10 addresses and the sanitized timestamp is strictly within the last 10 minutes (`> now - 600`); larger messages and older or backdated rows still enter `AddrMan`. As Core `RelayAddress`, each address goes to one or two peers chosen by a keyed hash that is fixed for 24 hours, never to a peer known to have it (the last 5,000 addresses it sent or was sent; Core keeps a rolling filter of the same size), and to an inbound peer only after it has sent `addr`, `addrv2` or `getaddr`. The one-or-two choice does not depend on whether this node can reach the address's network. Named copies in `rbitcoin-net` — do not “improve” without a named reason to diverge. `MAX_ADDR_MAN` (8192) is **our** HashMap DoS cap and must stay above `1000/0.23`. DNS and fixed inject, IBD and steady-state addr gossip, getaddr replies, and peers-file load ignore unroutable clearnet (loopback, private, `0.0.0.0/8`, CGNAT, link-local, documentation including `3fff::/20`, benchmarking (`198.18.0.0/15` and `2001:2::/48`), class E, and the matching IPv6 ranges). 6to4, well-known NAT64 `64:ff9b::/96`, local NAT64 `64:ff9b:1::/48`, IPv4-compatible `::/96`, and SIIT `::ffff:0:0:0/96` stay only when the embedded IPv4 is routable and the non-IPv4 bits are zero. Teredo `2001::/32` is dropped. Addr gossip also drops port 0 except I2P (advertised with port 0), Tor v2, and CJDNS addresses outside `fc00::/8`. Unknown BIP155 network ids are still relayed. `addpeeraddress` and `--connect` do not. Onion, I2P, and CJDNS are not IP bogons | Core new/tried buckets (~80k); same 1000 / 23% |
| Address book eviction | One capped book (`MAX_ADDR_MAN`). A learned address that finds it full evicts an incompatible row, else a row that has never connected and failed its last dial, else the oldest row without `HAS_CONNECTED`, else a connected row that failed its last dial. Steady-state dials and feelers record their result as catch-up does; an unreachable address counts as failed only while another outbound session is up. In a full book a source netgroup (the sending peer's IPv4 `/16`, IPv6 `/32`, ASN under `--asmap`, or overlay group; `addpeeraddress` uses the address itself, as Core) that already taught `MAX_ROWS_PER_SOURCE_GROUP` (512, 1/16) of the rows cannot evict another; its addresses are dropped. Rows it taught while the book had room count toward that share, so one peer can still fill an empty book and its rows stay. Not stopped: about 16 groups can still replace every untried row, 512 each. The source lives in RAM and survives copies between live books, but rows from the `peers` file have none, so after a restart their groups start uncharged. Every Tor inbound arrives from `127.0.0.1` and shares one group, as in Core | New buckets keyed by (address group, source group): one source group reaches at most 64 of 1,024 new buckets (6.25%). An occupied slot is overwritten only when its entry is terrible, or when it has several references and the incoming address has none (that drops one reference, not the address), so an untried address with one reference stays whatever the number of source groups. The source is kept in `peers.dat` |
| Package submit | RPC `submitpackage` / Esplora `POST /txs/package` (no P2P package command). `submitpackage` skips Core's `IsChildWithParentsTree` `-25` unless `RBITCOIN_RPC_PACKAGE_DIALECT` is on, so a 3-generation chain or unrelated transactions are evaluated. When package evaluation fails, a member that was missing inputs alone keeps `bad-txns-inputs-missingorspent` ([`docs/rpc.md`](./docs/rpc.md)). `package_msg` is Core's bare `unspent-dust` or `too-large-cluster` when that evaluation fails one of those rules alone (an unspent ephemeral anchor, or the cluster cap). A package replacement is Core's 1-parent-1-child package RBF, and its refusal is Core's `package RBF failed: …` reason without the detail Core appends (txids, fees, feerates). Core's TRUC reasons carry detail text, so those stay `transaction failed`. Check order differs: members are admitted one at a time (scripts, TRUC, ephemeral, RBF, cluster cap), while Core checks the package as a whole (TRUC, feerate, package RBF, cluster cap, ephemeral, then scripts), so a package that fails several rules, or a script, may report a different reason | BIP331 wire. `submitpackage` rejects any other topology with `-25`, and a failed package evaluation names the member that failed and its reason |
| Pruning / GUI | Unpruned: `seqsigwit.body`. `--prune-seqsigwit`: witness only in the keep-window height files under `store/seqsigwit.keep/` (`--prune-seqsigwit-keep-heights`, default and floor 288) plus a RAM cap (`--prune-seqsigwit-ram-threshold-bytes`, `0` = files only); pinned heights are kept below that window until `unpinseqsigwit` or a reorg disconnect (`getblockfrompeer`). `seqsigwit.body` stays a header, and enabling the flag on an archive copies that window out and cuts the stem. `txout`, `input`, `txstat`, and filters stay. `--sp-tweaks` is allowed when enabled before taproot; sealed rows serve from `sp_tweaks` plus `txout`, and a restart gap still inside the keep window is repaired from those height files. A later enable is allowed before taproot, and after taproot once every height from that origin through the dropped range is sealed or still inside that keep window. It is refused when the index does not cover every dropped height. Prune can be turned on after the index is built when that index covers every height the cut will drop; sealed rows still serve from `sp_tweaks` plus `txout`. Not a rolling stem. Not Core `-prune` of headers/txout | Supported |
| Mining template RPC | `getblocktemplate` / `getmininginfo` / `prioritisetransaction` (selector; no stratum) | GBT + stratum / pool stack |
| SV2 Template Distribution | In-process TDP v2 server over Noise NX (`--sv2-tp-listen`, default off): `NewTemplate` / `SetNewPrevHash` per tip, `NewTemplate` on a same-tip fee gain (`--sv2-tp-fee-delta`, `--sv2-tp-template-interval`, sv2-tp defaults), `RequestTransactionData`, `SubmitSolution` → block accept. No templates during IBD; every template on the tip kept, up to 64 per session. No plaintext, no pool / JD roles | No TDP in Core; sv2-apps `bitcoin-core-sv2` bridges Core's IPC mining interface to TDP |
| Wallets | Electrum clients (requires `--sh-index`) | Descriptor + legacy |
| Scripthash index | Optional (`--sh-index`, default **off**); bulk at tip when on | External ElectrumX / Fulcrum; Core `-txindex` is different (txid→block) |
| JSON-RPC | Documented **subset** ([`docs/rpc.md`](./docs/rpc.md)); Bearer token or opt-in Core cookie (`--rpc-cookie-file`), no `--rpcuser` / `--rpcpassword`; `rbitcoin-cli`. `--rpc-work-queue` defaults to **16** (HTTP occupancy, 503 when full; **0** is that default); a JSON-RPC array is one POST. `rbitcoin-cli` refuses a negative `--rpcclienttimeout` or `--rpcwaittimeout`, and `--rpcwaittimeout` defaults to 30 s. `--rest` replies not yet written share a 64 MiB budget; a new REST request waits up to 30 s for it, then is 503 | Full Core RPC; `-rpcworkqueue` is in-flight HTTP jobs (503); REST replies have no byte budget; `bitcoin-cli` reads a negative `-rpcclienttimeout` or `-rpcwaittimeout` as no limit, and waits forever by default |
| GetData serve | Every hash is served in order. While **16** (`MAX_SERVE_BLOCKS`) getdata bodies or 4 MiB sit in the peer's queue (RAM cap), the rest waits on the session and no new message is read; none is dropped. Pings and the ping timeout still run | Core `ProcessGetData` pauses on `fPauseSend` and serves the rest before the next message |
| Automatic outbound netgroups | At most one automatic outbound peer (full-relay, IBD catch-up, stale-tip replacement) per IPv4 `/16`, IPv6 `/32` (Hurricane Electric `2001:470::/32` by `/36`), or asmap ASN. An IPv6 address that carries an IPv4 (IPv4-mapped, NAT64 `64:ff9b::/96`, SIIT, 6to4, Teredo) is grouped and asmap-mapped as that IPv4; an unmapped address keeps its prefix group. Live full-relay, block-relay, and manual peers hold their group, an `addnode` peer during IBD too; inbound, addr-fetch, and feeler peers do not. A book with fewer groups than `--max-outbound` leaves slots empty. Tor, I2P, CJDNS, and `--connect` peers are exempt. Loopback and other unroutable rows (only `addpeeraddress` and `--connect` can add them) are exempt too, so a local test network fills. A dial still in flight holds its group | Core `ThreadOpenConnections` `outbound_ipv46_peer_netgroups`, same groups and exemptions; Core never stores an unroutable address, and dials one at a time |
| Full-block GetData of a recent stale block | Served only by the process that disconnected it. After a restart the answer is `notfound` | Served while the body is on disk and the block is recent |
| Automatic outbound network diversity | IPv4, IPv6, onion, I2P and CJDNS have separate full-relay/manual representation; inbound and block-only peers do not satisfy it. Normal filling preserves tiers, cooldown and netgroups. At configured targets of at least 16, steady tip-follow uses a five-minute-mean exponential timer for at most one temporary extra full-relay to an eligible missing network. Only successful handshakes justify surplus pruning, checked every 45 seconds, protecting sole network representatives and manual peers. Active headers requests are protected; the least useful candidate must be older than 30 seconds with no blocks in flight, otherwise pruning defers within target + 1. Pinned connect, trust-peer and noban hubs skip extras. IBD keeps its separate scheduler without periodic full-table maintenance. Details: [Outbound diversity](docs/operator/operations.md) | Core v32.1 uses 8 normal full-relay peers plus a shared transient allowance; small effective connection budgets can prevent extras. Its shuffled missing-network selection and successful-handshake-first pruning are the reference. Core also allocates persistent chain-sync protection to up to four peers; rbitcoin protects its existing active headers requests instead |
| Inbound eviction victim | Core `SelectNodeToEvict`: protect 4 by keyed netgroup (a per-process secret SipHash key), the 8 lowest min-pings, the 4 latest txs, up to 8 non-tx-relay peers with the wanted services by latest block, the 4 latest blocks, then half of the rest by uptime with up to half of that for onion, local, I2P and CJDNS peers. Disconnect the **newest** inbound in the largest remaining netgroup; a tie goes to the group with the newest member. A fully protected set rejects the new inbound. No bloom-filter tie-break and no `prefer_evict` (no bloom serving; a discouraged inbound is refused). Netgroups are the outbound groups (ASNs under `--asmap`), and each unroutable `/16` (IPv6 `/32`) is its own group. For IP peers, an address prefix (also under `--asmap`) that loses a slot waits 10 minutes to refill it. Native I2P groups peers by destination prefix for victim selection, but applies the refill wait only to the evicted destination; other destinations in the same group remain eligible | Core `GetGroup` uses the asmap and puts every local and unroutable address in one group; Core has no refill wait |
| Tx-relaying inbound share | Peers whose `version.relay` is set hold at most half of `--max-inbound` (fixed; no `-inboundrelaypercent`). The check runs once the handshake completes: past half, the new peer evicts another tx-relaying inbound under the same protection, or is closed after VERACK | Core #28463: `-inboundrelaypercent` (default 50). The check runs on VERSION, so a closed peer never gets VERACK |
| `--sp-tweaks-dust` | Serve-time floor default **1000** sat (omit P2TR outs `value <=` floor). **545** matches Cake electrs at its 546 floor, which keeps `value >= 546`. Not Cake/Electrum protocol | n/a (Electrum tweaks are not Core) |
| IBD empty-headers EOF | Empty `headers` to **our locator** + idle path latches `headers_done` even if a peer advertises a taller less-work height / junk `version.start_height`. A proven header walk at the tip that every taller peer failed to extend also ends IBD | Core header sync follows most-work; advertised `start_height` is not a remaining header count |
| BIP94 | Enforced on `--network testnet4`: a retarget multiplies the `nBits` of the period's first block (that parent may be a min-difficulty exception), and a period's first header more than 600 seconds before its parent is `time-timewarp-attack` on every header path (confirm, header sync, branch accept, IBD lookahead, block proposal). Regtest enforces it only with `--test bip94` (conf `test=bip94`). Mainnet, testnet3, testnet5, and signet do not enforce it. `--test` takes only `bip94`, and another option or another network fails start (Core warns about an unknown option and refuses `-test` off regtest) | On testnet4, and on regtest only with `-test=bip94`, a retarget multiplies the first block of the period (that parent may be a min-difficulty exception) and a difficulty-boundary timestamp more than 600 seconds before its parent is `time-timewarp-attack` |
| BIP 95 (Testnet 5) | `--network testnet5`: the genesis block mined at mainnet height 975,744 (`00000000000008c1637e7d3252dc1c333d4546fd6fff6a474b200d674a91d497`), pow limit `0x1a0fffff`, no minimum-difficulty blocks, no BIP94, buried deployments at height 1, message start `FIVE`, P2P port 18353, RPC port 18352, `tb` addresses, `getblockchaininfo.chain` `testnet5`. Milestone 0, no minimum chain work, and no DNS or fixed seeds, so a node needs `--connect` or the `addnode` RPC | Not in Core v32.1. Bitcoin Core #35861 (open) adds `-testnet5` with these parameters and likewise ships no seeds |
| BIP 54 | Enforced on `--network testnet5` from block 1, and on no other network. A period's first header more than two hours before its parent is `time-timewarp-attack`, and a period's last header before the period's first is `time-negative-interval`, on every header path (confirm, header sync, branch accept, IBD lookahead, block proposal). A block is invalid with a transaction whose witness-stripped size is 64 bytes (`bad-txns-size`), a coinbase whose `nLockTime` is not the height before the block's (`bad-cb-locktime`) or whose `nSequence` is final (`bad-cb-sequence`), or a transaction whose inputs carry more than 2,500 signature operations (`bad-txns-legacy-sigops`). The mempool refuses the 64-byte transaction (`txn-size-64`) and the sigop count there, and admits both elsewhere. `getblocktemplate` lists `!consensuscleanup` and needs the `consensuscleanup` client rule, and an SV2 template carries the timelocked coinbase fields. `--trust-peer` applies `time-timewarp-attack` with a warning as on testnet4; the other BIP 54 rejects stay rejects. `getdeploymentinfo` has no `consensuscleanup` row, and regtest does not enforce BIP 54: its miner builds the untimelocked coinbase | Not in Core v32.1. Bitcoin Core #35793 and #35861 (open) add a `consensuscleanup` deployment that is always active on testnet5 and regtest and never active elsewhere, list it in `getdeploymentinfo`, and reject a 64-byte transaction from the mempool on every network |
| Hashstone drafts: P2MR (BIP 360) and leaf version 0xc2 | One buried deployment, `hashstone`. **Regtest enforces it from height 1 by default**, so a default regtest node can reject a block that spends a 32-byte witness v2 output or a 0xc2 Taproot leaf and that Core accepts. `--test-activation-height hashstone@H` moves it there, and turns it on for any other network but mainnet. Where hashstone has a height, the mempool applies the rules at every height, before activation too. Without one (mainnet, testnets, signet by default) both stay unknown witness and leaf versions, and spends of them are valid. `getdeploymentinfo` lists `hashstone` only where it has a height | Not in Core. Both are unknown versions on every network: valid in a block, refused by default policy |
| `--regtest-pow-bits` | Regtest only. Without retargeting, every block at height 1 and above expects the given compact bits, except that a block more than two spacings after its parent may still use the pow-limit bits and a retarget height keeps the parent's bits, including the pow limit; a chain that already carries harder bits keeps them whatever the flag says, so a new value needs a fresh chain. With `--regtest-block-time` or `--regtest-retarget-interval`, heights 1 through the first retarget height expect the given bits, on a new chain or an existing one, and later heights retarget; none of those exceptions applies. Setting the field on another network does not change that network's next-work bits | Core has no such option; regtest difficulty is the fixed pow limit |
| `--regtest-block-time`, `--regtest-retarget-interval` | Regtest only. Mainnet retargeting (Core `CalculateNextWorkRequired`, no min-difficulty blocks) toward the given block time every given number of blocks. The clamp is Core's integer arithmetic: the measured timespan is held between a quarter of the target timespan, rounded down, and four times it. A target timespan under 4 seconds is refused, since its lower bound would be zero. The rounding lets a period rise more than 4x when the target timespan is not a multiple of 4 (7x at 7 seconds, 4.2x at 42), and the excess shrinks as the timespan grows. Heights 1 through the first retarget height keep the start bits, since that period would be measured from the 2011 genesis. A retarget never goes harder than a floor, the smallest target whose hardest step stays above zero (Core's integer arithmetic rounds the hardest step from any smaller target to zero), and never easier than a ceiling below the regtest pow limit, so the retarget product stays inside 256 bits. Start bits outside those bounds are refused. Turned on over an existing chain, heights through the first retarget height expect the start bits, whatever bits the chain carries; above it, a block keeps its parent's bits until the next retarget height, which brings them between the floor and the ceiling | Core regtest never retargets (`fPowNoRetargeting`) and has no option for it |
| `--version-bits-params` | Core `-vbparams` under an rbitcoin name (conf `version_bits_params=`): `deployment:start:end[:min_activation_height]` with Core's parse errors, `-1` always active and `-2` never active, the last value per deployment winning. Refused on mainnet with `--version-bits-params may not be used on mainnet`. The functional harness maps `-vbparams` to it. A minimum activation height must fit `u32` | `-vbparams`, refused on mainnet; the minimum activation height is read as an `int64` and stored in an `int` |
| `--block-version` | Core `-blockversion` under an rbitcoin name (conf `block_version=`): the version of `generate*` blocks and `getblocktemplate` in place of `ComputeBlockVersion`. Other networks refuse to start with `block-version is regtest only`, so a leftover flag cannot stop a miner signalling | `-blockversion`, read only when the chain mines blocks on demand (regtest) and ignored without a word elsewhere |
| Milestone script skip | A height-only `--milestone HEIGHT` skips scripts at and below that height with no anchor hash, including when the header lookup is empty. The default anchor skips once two height-to-hash lookups match: this block, and the anchor hash at the anchor height. It does not walk parents, does not read `min_work_be`, and does not require two weeks of burial. Prevouts, double spends, maturity, and fees still run. An output whose script starts with `OP_RETURN`, or is longer than 10,000 bytes, is still not a coin under the skip | Core runs scripts unless the assumevalid block is an ancestor, the best header is on that chain, chain work meets `nMinimumChainWork`, and the proof-equivalent time from the assumevalid block to the best header is more than two weeks |
| Invalid marks across restart | A block that failed connect on a consensus rule stays invalid across restart (`store/block.invalid`, the newest 4096). An operator `invalidateblock` does not: it lasts until the process exits | Both live in the block index (`BLOCK_FAILED_VALID`) and survive restart |
| `getchaintips` side tips across restart | Side tips (`valid-fork`, held `valid-headers`, header-only) live in process memory. After a restart `getchaintips` does not list a side branch until its blocks or headers arrive again. A block from a branch that connected and lost before the restart is `valid-headers` when it arrives again, because the store does not record that it connected: a Class A body can also be left by a connect that failed after the archive write | The block index keeps `BLOCK_VALID_SCRIPTS` and every side tip across restart, so that branch stays `valid-fork` |
| `--trust-peer ADDR` | Default off. One peer (see [`docs/operator/operations.md`](./docs/operator/operations.md)). Checks still run; this is not a faster script skip. The waiver applies only to a block or transaction from that peer's current session. A warn-and-apply fault logs `trust-peer: applied block <hash> height <h>: <reason>` or `trust-peer: applied tx <txid>: <reason>` (the same reason text as today's reject). A script fault's applied line, and a lookup or load structural warn, are written only after that block connects. A header fault's applied line is written when that header check is kept. The fault is kept: script failure where scripts run; header median time, future time, version, and the BIP94 or BIP 54 period-start time (`time-timewarp-attack`); BIP34; signet solution, including a signet block that does not parse (`signet: no witness commitment` or a malformed solution; encoding a signet commitment stays a hard error); non-final locktime; sigop limit; subsidy mismatch; BIP68; immature coinbase; BIP30 overwrite (the new outputs are the ones a later spend resolves). Mempool script, immature, non-final, and BIP68 faults from that session stay through reorg eviction and a replacement that does not commit. Opening with the mode off removes those transactions. If a marked body or a descendant of it cannot be removed, open fails and the mark stays. The mark is loaded again only while the mode stays on. A block template skips a marked transaction, and a locally submitted block rechecks that transaction's script. A local non-final transaction is rejected. Two warnable faults in one block are two lines and one connect. The trusted session is not selected as a BIP152 high-bandwidth peer. A hostname used as `--trust-peer` or `--connect` keeps one current socket: a later resolution replaces it and disconnects the previous socket when no other current target still uses it. Proof-of-work (`high-hash`, `bad-diffbits`, a target above the pow limit) is not applied: the header is not stored and chain work does not move. A body that does not match its header (merkle root, witness commitment, witness nonce, or witness bytes before segwit) is not applied, stays refetchable, and is not marked permanently failed. Other hard rejects are unchanged: undecodable bytes; empty or mis-shaped block; duplicate txid; oversize weight; missing or already-spent prevout; duplicate input; same-block future spend; unspendable or genesis-coinbase spend; a value that does not fit a u64 fee. A missing confirmed mempool parent still leaves the pool. Local submit, `submitblock`, `getblocktemplate` proposals, SV2 block submission, `sendrawtransaction`, Electrum broadcast, and Esplora `POST /tx` stay strict and do not log a `trust-peer:` line. A wrong proposal prev stays `inconclusive-not-best-prevblk`. With `--proxy` or `--onion`, this node's own transactions are still announced on that one session. Isolated broadcast stays off, so no other peer is dialed and no other peer's transactions are waived. Standardness, dust, minimum relay fee, replace-by-fee, package limits, negative fee, and a missing parent stay policy rejects and are not `trust-peer:` lines. Flag off: those faults still reject, high-bandwidth selection is unchanged, and the log has no `trust-peer:` substring. `getnetworkinfo.warnings` and `getblockchaininfo.warnings` contain one string naming this peer while the mode is on, and omit that string when the mode is off. That string does not run `-alertnotify`. The template `warnings` key holds that string while the mode is on, and is absent when the array would be empty. The node will store and serve a chain it considers invalid | Core has no single-peer warn-and-apply mode |
| Equal-work fork choice | A connected tip is replaced only by strictly greater chain work, or by `preciousblock` at equal work. After `invalidateblock`, equal work prefers precious, then the earlier held tip. When two equal-work siblings for the same parent are both in hand, this node runs both script phases and connects the first that fully validates; the other is parked and stays a `valid-headers` side tip. With no sibling in hand, the earlier held tip still wins. Header ranking before either chain is connected also stays with the chain already chosen when work is equal ([`docs/architecture.md`](./docs/architecture.md) layer 1). A block that was stored earlier but was not yet connectable does not take the tip later | When work is equal, Core prefers the block seen first (`nSequenceId`). Core validates one block at a time, so it does not race two equal-work siblings. A block stored earlier but not yet connectable becomes the tip once it can be connected, even if a later equal-work block is already the tip. Neither rule makes a block valid on one side and invalid on the other |

Compact reconstruct fills short-ids from the live mempool graph, the orphanage,
and a small `extra_compact` ring (cap 100).

The ring holds RBF-replaced and min-relay-rejected bodies, mempool removals
(confirm/evict), inbound `cmpctblock` prefills, and `blocktxn` bodies. Coinbase
is skipped.

That is still not Core’s full `-blockreconstructionextratxn` cache of every
recently seen wire tx.

Libre admission (0.1 sat/vB, no dust, full RBF) keeps more bodies live than
Core standardness, so a larger extra-txn ring would hit less often than on
Core — not never.

Eviction still misses the short-id map and costs a `getblocktxn` when the ring
has already rolled off. Growing the ring to Core’s extra-txn shape is worth
later; not scheduled (no Open Q-id).

Inbound `tx` whose prevouts are spent or missing on a confirmed create is
`MissingPrevout`, not an orphan park.

INV AlreadyHave is live mempool + orphanage + a recent-confirmed txid/wtxid
ring (filled at tip connect and IBD write) + Class A `tx_fk_by_txid_tip`.

Re-delivery of an already-parked orphan still GETDATAs missing parents (TTL)
but does not log a second `txrelay: park`.

Inbound `cmpctblock` may prefill any well-formed indexes (BIP152).

A `cmpctblock` that fails Core `InitData` disconnects, requested or not: no
txs, a null prefilled tx, or a prefilled index that is out of range.

The `cmpctblock` decoder follows Core's deserializer, not rust-bitcoin's. It
reads a prefilled tx of version, empty vin, flags 0, and locktime as a null tx.
It refuses flag 1 followed by an empty vin (superfluous witness record). It
fails on more than 65,535 txs; an absolute prefill index past that is then out
of range and scored.

A failed decode is dropped with no score, as Core swallows the exception. So
`InitData`'s `MAX_BLOCK_TX_COUNT` (100,000) cap is never reached from the wire
here either.

RPC raw transactions and blocks read prefilled-tx bytes with that same decoder
([`docs/rpc.md`](./docs/rpc.md)). P2P `tx`, `block`, and `blocktxn` still use
rust-bitcoin's. A null tx there does not decode, and a flag-1 tx with an empty
vin decodes and fails `bad-txns-vin-empty`. Both are invalid either way.

We always log reconstruct fill sources and `fetched=` `blocktxn` bytes, and
outbound `cmpct announce … prefill=N/bytes` when we send `cmpctblock` (tip
announce or `MSG_CMPCT_BLOCK` getdata).

**Sending** extra prefills (beyond coinbase) is on unless
`--prefill-compact=0`. A pending compact owns the first-pass slot bodies
(mempool / extra / orphan hits). `blocktxn` overlays only the missing indexes;
apply does not re-walk a live short-id map.

As in Core ([bitcoin/bitcoin#32606](https://github.com/bitcoin/bitcoin/pull/32606)),
a `cmpctblock` is ignored before its header is read under `-blocksonly` or
from a peer that never sent `sendcmpct` version 2.

An unsolicited one is reconstructed only from a peer we sent `sendcmpct(1)`.
From any other peer it is a header announcement. On that path the header path
is stored, the bodies that path makes fetchable (a path with more work than the
tip, not yet held or asked by any session) are a full-block `getdata`, and no
`getblocktxn` is sent. A header below the anti-DoS work floor is dropped.

"Unsolicited" means this session did not ask for the block. Neither case is
misbehavior.

## Core-class JSON-RPC (subset)

Per-method notes, auth, and the shindex matrix live in
**[`docs/rpc.md`](./docs/rpc.md)**. Group status (intentional scope):

| Method group | Status |
|--------------|--------|
| Control (`help`, `uptime`, `stop`, `getrpcinfo`, `echo`) | done (`syncwithvalidationinterfacequeue` omitted; functional proxy no-op for Core `sync_mempools`) |
| Blockchain (`getblockchaininfo`, `getblockcount`, `getbestblockhash`, `getblockhash`, `getblock`/`header`, `getdifficulty`, `getblockstats`) | done (`getblockstats` from `txstat` when stamped; size and count fields match Core, including `utxo_increase_actual` and `utxo_size_inc` / `utxo_size_inc_actual`). `getblockchaininfo` also returns `seqsigwit_keep_heights` (configured keep depth, default 288) and `seqsigwit_pins` (how many heights are pinned) on every chain, including when prune is off. Core does not send either key. `listseqsigwitpins` and `unpinseqsigwit` are rbitcoin methods. |
| Network (`getnetworkinfo`, `getconnectioncount`, `getpeerinfo`, `addnode`, `disconnectnode`, `addconnection`) | done (BIP324 v2, v1 on a `v1@` listener, `getpeerinfo.transport_protocol_type` per peer, and `bytesrecv_per_msg` / `bytessent_per_msg` count a v2 message as its BIP324 contents plus the 20-byte cipher expansion, as Core does; `getnetworkinfo.version` defaults to the Core 0.19 client integer `190000` and `--rpc-client-version N` sets it in `1..=1000000` without changing response shapes, semver stays in `subversion`, `protocolversion` is `70016`; peer `version` / `conntime` / `lastsend` / `lastrecv` / `timeoffset` / `synced_*` from session state; hostname `addnode` / `--connect` resolve at dial and retry until live) |
| `getblockfrompeer` | done for a block whose header is known and whose body is not stored (Core's errors, `-1`; rbitcoin's queue/restore caps are also `-1`, and `-8` `Block is not on the active chain` refuses a stored body off the active chain). Under `--prune-seqsigwit` it is how a height is pinned: an in-window height pins its keep file, a below-window best-chain height is fetched and its witness restored and pinned until `unpinseqsigwit` (Core instead keeps the fetched block only until the next prune). See [`docs/rpc.md`](./docs/rpc.md) |
| Mempool / rawtx (`getmempool*`, `getrawtransaction`, `sendrawtransaction`, `testmempoolaccept`, `savemempool`, `importmempool`) | The mempool and raw-transaction RPCs are done. Details follow. |
| Coin / MiniWallet (`gettxout`) | done |
| Index / tips (`getindexinfo`, `getchaintips`, `waitforblock*`) | done (`txindex` = Class A reconstruct; `basic block filter index` with `--block-filter-index`; `scripthashindex`, our own, with `--sh-index`) |
| Fee (`estimatesmartfee`) | done (**10-minute inclusion** — not Core historical; target 1 answers as 2, like Core, until mempool flow is warm) |
| Decode (`decoderawtransaction`, `decodescript`, `validateaddress`) | done (node subset). Every RPC `asm` is Core `ScriptToAsmStr`, with sighash names on scriptSig signatures. `decodescript` prints Core's `p2sh` and `segwit` wraps; its `segwit.desc` infers `wsh(multi(...))` but no other miniscript, where Core prints `wsh(<miniscript>)` and rbitcoin prints `addr(...)`. `validateaddress` is the happy path. Official Core dialect scripts stay `rpc-dialect` |
| Regtest `generatetoaddress` / `generatetodescriptor` / `generateblock` / `generate` / `submitblock` / `setmocktime` | harness (`generate*` also on signet whose challenge is exactly `OP_TRUE`; `setmocktime` / `mockscheduler` stay regtest; `submitblock` is all networks) |
| `invalidateblock` / `reconsiderblock` / `preciousblock` | done |
| Mining template (`getblocktemplate`, `getmininginfo`, `prioritisetransaction`, `getmempoolcluster`) | done (no stratum / wallet keys) |
| `gettxoutsetinfo` | done (scan of best-chain creates and confirmed-strong spends through the tip or `hash_or_height`, a height or block hash). `hash_type` is `muhash` (default) or `none`; `none` omits `muhash` from the result. `hash_serialized_3` is rejected, where Core defaults to it, so a Core caller that omits `hash_type` gets MuHash only. No `disk_size`. The scan can be expensive; this node does not build a coinstats index |
| Wallet RPC; `createrawtransaction` / `combinerawtransaction`; `scantxoutset` | **never** (no keystore, no descriptor scan). The functional harness answers MiniWallet `raw()` `scantxoutset` from Esplora; it does not implement descriptors |

### Mempool / rawtx

Done (Libre; RPC `maxfeerate` / `maxburnamount` / `"version"` only; `mempool.dat` only through those two RPCs, the pool itself persists in `{datadir}/mempool/`).
A transaction the active chain holds is `txn-already-known` from every admit (RPC, P2P, Electrum, Esplora), even once all its outputs are spent.
Core no longer sees such a tx in its UTXO set, so it says `missing-inputs` from `testmempoolaccept` and `-25` `bad-txns-inputs-missingorspent` from `sendrawtransaction` ([`docs/rpc.md`](./docs/rpc.md)).
A multi-tx `testmempoolaccept` does not stop at the first failed member, as Core does: every member gets its own row, so an earlier `allowed: true` stays where Core returns only `txid` and `wtxid` for the rest.
A member refused for its scripts or over `maxfeerate` is no parent for a later one, which is `missing-inputs` where Core leaves the later rows blank.
A cluster the package would make over the cap is `reject-reason` `too-large-cluster` on its own members' rows only, as for a single transaction over the cap, where Core gives every row `package-error`.
As in Core, the cluster counts every member that passes its checks before scripts and comes before scripts and `maxfeerate`.
Electrum `testmempoolaccept` and Esplora `POST /txs/test` use the same walk.

## Electrum surface

| Method | Status | Notes |
|--------|--------|-------|
| server.version / banner / features | done | `server.version`, `server.banner` and `server.features` negotiate the protocol, banner and feature advertisement. Details follow. |
| server.ping / donation_address / peers.subscribe | done | `donation_address` is `""`; `peers.subscribe` is `[]`. |
| JSON-RPC batch | done | A line holding a JSON array is a JSON-RPC 2.0 batch. Details follow. |
| blockchain.tweaks.subscribe | done | `blockchain.tweaks.subscribe` streams tweak heights. Details follow. |
| headers / block headers | done | Tip push on subscribe. A non-zero `cp_height` adds the checkpoint proof (`branch`, `root`) over block hashes `0..=cp_height`, as ElectrumX and electrs do; `block.headers` proves its last returned header and adds none when it returns no header. `height <= cp_height <= tip` or an error. Roots of whole 1024-hash runs are kept in RAM: the first proof with `cp_height` 1024 or more reads every block hash up to it once (one build at a time), later ones the leaf's run, the partial last run, and any runs past the kept ones. |
| scripthash history / balance / listunspent | done | `blockchain.scripthash.get_history`, `blockchain.scripthash.get_balance` and `blockchain.scripthash.listunspent` serve scripthash rows. Details follow. |
| scripthash.get_mempool / subscribe | done | `blockchain.scripthash.get_mempool`, `blockchain.scripthash.subscribe` and `blockchain.scripthash.unsubscribe` serve mempool rows and status. Details follow. |
| transaction.get / get_merkle | done | `blockchain.transaction.get` and `blockchain.transaction.get_merkle` serve transaction rows. Details follow. |
| transaction.broadcast | done | `blockchain.transaction.broadcast` and `blockchain.transaction.broadcast_package` submit transactions. Details follow. |
| transaction.testmempoolaccept | done | `blockchain.transaction.testmempoolaccept` tests transactions without admitting them. Details follow. |
| relayfee / estimatefee / histogram / `mempool.get_info` | done | `blockchain.relayfee`, `blockchain.estimatefee`, `mempool.get_fee_histogram` and `mempool.get_info` report fees and mempool state. Details follow. |
| outpoint.get_status / subscribe / unsubscribe | done | `blockchain.outpoint.get_status`, `blockchain.outpoint.subscribe` and `blockchain.outpoint.unsubscribe` serve outpoint status. Details follow. |
| silentpayments.subscribe / unsubscribe | done | `blockchain.silentpayments.subscribe` and `blockchain.silentpayments.unsubscribe` run the remote scanner. Details follow. |
| TLS | external | terminate at reverse proxy for **clearnet**; onion is plain TCP (`ADD_ONION` to loopback). In-binary 50002 + TLS is parked **Q-63**. |

### server.version / banner / features

Banner: libre-relay-class.
`server.version[0]` is `rbitcoin-electrs <workspace.package.version> electrumx` — **not electrs**.
See below.
`server.version` negotiates the protocol:

- omitted → `1.6`
- `"1.4"` → `1.4`
- `["1.4","1.4.2"]` → `1.4.2`
- `["1.4","1.6"]` → `1.6`
- `"1.4.2-asof"` (or a range containing it) → the legacy as-of dialect, which pins 1.4.x shapes

`asof:` does not need it.
First call wins.
`features.protocol_max` is `1.6`.
`features.asof_protocol` names that legacy dialect.
`features.genesis_hash` is display-order hex (refuse a wrong-chain server before a tweaks scan).
`features.tweaks` / `silent_payments` advertise the method.
They are not a substitute for the stream.

### JSON-RPC batch

A line holding a JSON array is a JSON-RPC 2.0 batch.
It returns one array line back, in the same order.
Each slot is `{id, result}` or `{id, error}`.
Read-only items run up to half the node's blocking pool at a time (at least 1; 2 on a 4-thread pool).
Each read-only item reports only its own dispatch time.
The read-only items are:

- scripthash `get_history` / `get_balance` / `listunspent` / `get_mempool`
- `transaction.get` / `get_merkle` / `id_from_pos`
- `block.header(s)`
- `estimatefee`
- `outpoint.get_status`
- `mempool.get_fee_histogram` / `get_info`

Any other item waits for every earlier slot, then runs alone, so a `subscribe` is seen by the items after it.
Slots are written in request order as soon as each is answered.
Slot `i` is written before read `i + window` starts.
A notification (no `id` member) is skipped: it is not run and gets no slot.
A batch of only notifications writes nothing.
A non-object item gets a `-32600` `Invalid Request` slot.
`[]` is one `-32600` `empty batch`.
More than 345 items is one `-32600` `batch too large`.
`blockchain.tweaks.subscribe` and `blockchain.silentpayments.subscribe` stream several lines, so inside a batch they get a `-32600` slot.
Send them alone.

### blockchain.tweaks.subscribe

This is a **stream**, not a one-shot result.
JSON-RPC `result` is the **first** height only.
Remaining heights are unsolicited notifications.
`{"message":"done"}` ends the **chunk** (60s wall at a wave boundary, or the requested `count` if sooner).
Cake electrs clamps `count` to 1000 instead.
Cake Wallet resubscribes from `syncHeight+1` ([cake_wallet#3574](https://github.com/cake-tech/cake_wallet/issues/3574)).
Persist still lags one event.
[kiss-bdk](https://github.com/kkdao/kiss-bdk) today treats `done` as the asked range finished ([kiss-bdk#10](https://github.com/kkdao/kiss-bdk/issues/10)).
Each height carries tweak + txid + taproot `output_pubkeys`.
The client scans locally; no block fetch.
It is a naive walk, or `--sp-tweaks` thin index (`len:tweak` only; one `txout` span per wave; the first height shares that span when indexed).
Pre-taproot is **one** notify with ≤1024 empty height keys.
Cake `fromJson` last key is progress.
Probe `[0,1,false]` stays `{"0": {}}`.
Param `[2]` is Cake `historicalMode`.
`false` is **cut-through** (omit confirmed-spent P2TR outs / txs).
`true` keeps spent outs.
Serve-time `--sp-tweaks-dust` omits P2TR outs with `value <=` the floor.
The default is **1000**.
`0` = all.
**545** matches Cake electrs `sp_min_dust` 546, which keeps `value >= 546`.
Sparrow Silent Payments uses Frigate `blockchain.silentpayments.subscribe` (server-side scan) — **not** this method.
Cake isolate may still hardcode `electrs.cakewallet.com`.

### scripthash history / balance / listunspent

Unconfirmed rows appear when the mempool is attached.
`get_history` takes optional BCH-style `from_height` / exclusive `to_height` (`-1` = tip + mempool).
With 1 argument it is full history.
Confirmed rows are ordered by height, then by position in the block. The subscribe status hashes them in that order.
A `from_height` above 0 (at most 8,064 heights) reads every create and the spend slots of the script's outputs, not the window's blocks.
That read takes the same `--max-sh-creates` refusal and heavy-join turn as open history.
Unconfirmed `get_history` rows include `fee` (same as `get_mempool`).
`listunspent` mempool height is `0` or `-1` (unconfirmed parent).
**Subscribe status is always full**.
`blockchain.scripthash.unsubscribe` returns whether the connection was watching (frees a slot under `--electrum-max-subs`, default 10000 per connection).
`listunspent` loads `txid.body` only for unspent creates.
One TCP connection reuses the last SH outs+spent join until SH-view **hash** changes.
Confirmed methods stamp live tip.
A RAM SH head (pending write-behind) joins with durable SH so mempool can drop confirmed txs without a hole.
Durable Class B seed waits until after tip announce.
`get_history` skips mempool rows already in the confirmed list.
`server.features.chain_tip = true`.
A trailing **`asof:<blockhash>`** after the official args works on any negotiated protocol (`server.features.asof`).
It returns confirmed rows as of that still-live ancestor **at or behind visible SH** (durable + pending), with **no** mempool.
The stamp is the asof block.
An unknown hash or one ahead of visible SH is `asof not on chain`.
The prefix keeps it off the future positional-string landmine.
Electrum `protocol_max` is **1.6**.
While a connect, disconnect or reorg holds the pool, `listunspent`, `get_balance` and a `get_history` that includes the mempool answer the error `chain view moved`: a coin whose spend is re-entering the pool would read unspent, and a payment the block confirms could be missing.
`scripthash.subscribe`, and `transaction.get` for a transaction that is neither confirmed nor in the mempool, answer the same error.
A disconnect or reorg holds the pool from its first tip move until the disconnected transactions are back in it. A block connect holds it only from its tip move to the end of its pool strip; while the block is checked and its transactions are archived, reads answer from the previous tip and its pool.
A read that arrives during such a hold first waits for it to end, up to 5 s.
A read refused because the tip moved during it samples once more, which can wait up to another 5 s on a new hold, and answers at the new tip.
The error is for a longer hold, or a second tip move during that retry.

### scripthash.get_mempool / subscribe

Status is sent on a mempool announce **and** when SH applies a height that creates or spends the hash.
An announce names the scripts of the accepted tx and of every tx it replaced, outputs and spent coins both, and of what the size limit evicted in the same commit.
The height check is a set lookup in the script hashes of the outputs the block creates and spends, kept for the last 8 blocks and shared by every connection.
Each height also restatuses the watches whose own mempool rows, or a row's height, are no longer the ones last read.
A tx that leaves the mempool any other way (expiry, a block conflict, a later trim to the size limit, a package that is rolled back) is reported then, and so is a child whose mempool parent confirms.
That check reads the pool only.
No posting list is loaded on a miss.
Headers subscribe still uses the live tip.
A reorg (`TipNotify.reorg_from_height`) restatuses every watch even if the new block misses the script.
So does a height whose block cannot be read.
Status preimage is the protocol's `txid:height:` for every row.
Electrum desktop recomputes it from `get_history` and drops the history on a mismatch.
A same-height replace that keeps every `(txid, height)` in the same order keeps the status.
The `chain_tip` stamp carries that A-B-A.
Row **order** is confirmed height-asc, by position within a block, then mempool tail, same as `get_history`.
A script with no history has status `null` (subscribe reply and pushes), never `""`.
Wallets read any non-null status as a used address.
`unsubscribe` is implemented.

### transaction.get / get_merkle

`get` serves a confirmed transaction, else the mempool's copy unless `asof:` is used.
A transaction of a disconnected block that is not back in the mempool is unknown.
Confirmed responses stamp `chain_tip`.
Verbose `get` is electrs-shaped.
`time`/`blocktime`/`confirmations`/`blockhash` come from the confirming header.
With `asof:`, `confirmations` counts to that block.
Mempool verbose is `confirmations: 0` with no block stamp.
`vin`/`vout`/`size`/`version`/`locktime`/`hash` (wtxid) are filled from the transaction.
`hex` is that transaction's encoding.
A trailing `asof:<blockhash>` works as for scripthash, on any protocol.
`get` returns the tx only if confirmed at or behind that ancestor (**no** mempool).
`get_merkle` rejects a `height` above the asof pin (`asof not on chain`).
`id_from_pos` is a txid string.
Third arg `merkle=true` returns `{tx_hash, merkle}` (same walk as `get_merkle`).

### transaction.broadcast

Broadcast does mempool accept + P2P inv.
A tx whose txid is already in the mempool, under this witness or another, answers the txid, as electrs in front of Core does.
A refused tx's error message carries the reason `sendrawtransaction` gives (`min relay fee not met`, `bad-txns-inputs-missingorspent`, `Transaction outputs already in utxo set`), as electrs reports it, at electrs's daemon-error code 2.
A malformed request is still 1.
The `-27` test needs the tx index, as RPC's does.
`broadcast_package` wraps `accept_package` (Electrum **1.6**; P2P BIP331 still Q-48).
Without `verbose`, it answers the 1.6 dictionary: `{"success": true}`, or `{"success": false, "errors": [{"txid", "error"}]}` for a refused package.
A refusal names the member whose own admit failed, and every member when the package fails as a whole.
With `verbose`, it answers Core's `submitpackage` object, for a refused package too: `package_msg`, `tx-results` keyed by wtxid, and `replaced-transactions`.
The package enters whole or not at all, with or without `verbose`, where Core can keep the members that pass alone. So when one member is refused, the others are `package-not-validated`.
A malformed request, an over-size package, and a node with no mempool are still JSON-RPC errors.

### transaction.testmempoolaccept

Electrum **1.7** method. `protocol_max` stays **1.6**, as for `outpoint.*`.
Same walk as RPC `testmempoolaccept`, at Core's default `maxfeerate` (0.10 BTC/kvB).
Takes 1 to 25 hex transactions.
Two or more are tested as a package, so a child may spend a parent from the same call.
A row is `{txid, wtxid, allowed}`, plus `reason` (Core's `reject-reason`) when `allowed` is false.
A package-wide failure such as `conflict-in-package` has `reason` and no `allowed`.
Nothing stays in the pool.

### relayfee / estimatefee / histogram / `mempool.get_info`

`minrelaytxfee` is the configured minimum.
`relayfee` and `mempoolminfee` are the enforced floor.
`incrementalrelayfee` stays 100 sat/kvB.
Estimates are the 10-minute flow/history product ([`docs/mempool-fee-estimation.md`](./docs/mempool-fee-estimation.md)).
They are at least `mempoolminfee` like `estimatesmartfee`.
`estimatefee` 1 is the target-2 rate, as Core-backed servers return, until mempool flow is warm.
`mempool.get_info` is 1.6.
`minrelaytxfee` replaces `relayfee` for 1.6 clients.
`relayfee` stays for 1.4.

### outpoint.get_status / subscribe / unsubscribe

These are Electrum **1.7** methods.
`protocol_max` stays **1.6** until `scriptpubkey.*`.
The status is the 1.7 dictionary: `{}` when no connected or mempool tx creates the outpoint, else `funder_height`, plus `spender_txhash` and `spender_height` once it is spent.
Spent = confirmed-strong or mempool.
A mempool tx's height is 0, or -1 when it spends another mempool tx.
A confirmed spend's `spender_height` is the spending block's, not the tip's.
A mempool accept that creates or spends a subscribed outpoint, or replaces its funder or spender, pushes that outpoint at once.
If the session's mempool announce channel lags past its buffer, it resubscribes at the current tail and pushes every subscribed outpoint whose mempool funder or spender, or either one's height, changed.
Each tip pushes the subscribed outpoints its block creates or spends, and those whose mempool funder or spender, or either one's height, is no longer the one last pushed.
A spender that leaves the mempool any other way (eviction, expiry, a block conflict, a package that is rolled back) is reported at the next tip, and so is the spender a rollback puts back.
That check reads the pool only.
A reorg, a skipped or missed tip, or a block that cannot be read pushes every subscribed outpoint, and so does the tip after a status that could not be read.
Every answer waits for the pool to settle the same way (`chain view moved`).

### silentpayments.subscribe / unsubscribe

This is a Frigate remote-scanner.
The scan key is session-only.
Historical + tip notifies go via the tweak index / keep window.
`start` is a height, a closed range `"FROM-TO"`, or above 500,000,000 a Unix time.
The scan starts at the last block whose header time is at least two hours before it.
The history runs from the returned `start_height` to the tip (or to `TO`) beside the session, 256 heights per step.
Notes are positional `[subscription, progress, history]`.
History arrives as found with `progress` below 1.0, then 1.0.
Up to 16 addresses per connection (`--electrum-max-sp-subs`), each with its own scan, and at most 32 history scans in the process.
A connection runs at most 3 of those scans at once.
Its other subscribes are accepted and scanned in turn, each taking the slot of the connection's scan that finishes first.
A subscribe past 16, or one that finds the process's 32 taken while the connection runs fewer than 3, is refused.
A subscribe to a held address scans again and keeps the earlier start.
A reorg scans again from its fork, also during a history scan.
A start that is not a height, a time or a range, or that cannot be read, is the error of the subscribe.
A live subscription whose new heights cannot be read ends with that note.
A height that fails later ends the scan without progress 1.0 and sends a note whose `params` hold `subscription` and `error`, which Frigate does not define.
Mempool transactions are not scanned.
This is not Cake `tweaks.subscribe`.

### Protocol versions

`features.protocol_max` is **1.6** (plus the legacy as-of dialect `1.4.2-asof`).
Electrum 4.8 wallets speak 1.4–1.6; ElectrumX advertises 1.7.

`block.headers` is concatenated `hex` for 1.4.x and a `headers` list for 1.6.
`scriptpubkey.*` still missing — do **not** advertise 1.7 yet.

P2P BIP331 package messages remain **Q-48**. Local Electrum
`broadcast_package` uses `accept_package`.

### Why `server.version` says electrs

We are **not** electrs. Cake Wallet `getNodeIsElectrs()` lowercases
`version[0]` and requires the substring `electrs` before it will call
`blockchain.tweaks.subscribe`. Sparrow sends JSON-RPC batches when the
lowercased `version[0]` contains `electrumx` (or starts with `electrs/` at
0.9.0 or later); otherwise it sends one request per line. BlueWallet stops
batching when `version[0]` starts with `electrs` (case-sensitive) unless
the first word is exactly `electrs` at 0.9.0 or later.

The first element is therefore `rbitcoin-electrs <ver> electrumx` (`ver` from
`workspace.package.version`): Cake will probe tweaks, Sparrow will batch, and
BlueWallet keeps batching. Other tweaks clients (kiss-bdk) do not need that
substring; they discover the chain via `server.features.genesis_hash`.
Cake isolate may still hardcode `electrs.cakewallet.com` after a passing
probe.

### Tweaks stream vs Sparrow / Frigate

`blockchain.tweaks.subscribe` is a **client-side** BIP-352 scan: the
server never sees a scan key. A client that treats the JSON-RPC call as
request/response reads one height and stops.

Sparrow’s Silent Payments
path talks Frigate `blockchain.silentpayments.subscribe` (scan key on
the server, RAM-only for the session). That RPC is implemented on the
tweak index (or naive height walk). `tweaks.subscribe` remains the Cake
client-local scan.

Connection, line, idle, subscription, and broadcast-hex
caps are the DoS table in
[`docs/operator/interfaces.md`](docs/operator/interfaces.md).

### Chain view (confirmed-tx snapshot token)

A same-height reorg can leave an Electrum status of `txid:height`, and a
height-keyed join cache, unchanged while the merkle proof and the confirming
block hash move.

Esplora stamps a chain-tip hash on each response that sends the headers.
An as-of response stamps the requested hash. An empty chain omits the
headers. The Tip row of the Esplora REST surface table says which routes
stamp the published tip and which stamp the scripthash watermark.
Electrum adds `chain_tip` beside `result`. The pin and the retry are
[`docs/concurrency.md`](docs/concurrency.md#confirmed-tx-readers-pin--retry-not-a-lock).

The HTTP header follows
[mempool/mempool#6584](https://github.com/mempool/mempool/issues/6584).
Electrum 1.7 discussed `chaintip` in
[spesmilo/electrum-protocol#2](https://github.com/spesmilo/electrum-protocol/pull/2)
and reverted it in
[#17](https://github.com/spesmilo/electrum-protocol/pull/17).

| Surface | Token | Body |
|---------|--------|------|
| Esplora HTTP | `X-Bitcoin-Chain-Tip` + `X-Bitcoin-Chain-Tip-Height` | Unchanged JSON. Client: if two sequential fetches disagree on the hash, drop the batch and restart. |
| Electrum TCP | JSON-RPC extra members `chain_tip` / `chain_tip_height` next to `result` (ping/version omit). `server.features.chain_tip`. | `result` shape unchanged. Status preimage stays the protocol's `txid:height:`; a same-height replace shows in `chain_tip`, not in the status. Notification `params` stay `[scripthash, status]`. |

Where that stamp is the published tip, an empty history and a list
envelope carry it too.

**As-of.** A client can ask for the chain as of a block that is still on
the best chain. Esplora `?asof=<hash>` and an Electrum trailing
`asof:<hash>`, after the official positional arguments, join under
`pin_chain_view_at`. The stamp is that hash.

If the block leaves the tip
chain the answer is **404** or `asof not on chain`. The node does not
retry onto another block at the same height. An `asof` pin cannot name a
disconnected fork hash; direct block-by-hash archive reads can.

A 1.6 connection keeps its 1.6 shapes.

`server.version(name, "1.4.2-asof")` (or a
`[min, max]` range containing that string) is still accepted for clients
that negotiate it, and pins that connection to 1.4.x shapes.
`server.features.protocol_max` stays `"1.6"`.

As-of discovery is
`server.features.asof`, not `protocol_max`; `asof_protocol` names the legacy
dialect and is not needed to send the token.

## Esplora REST surface

Request and response shapes: [`docs/esplora-openapi.yaml`](./docs/esplora-openapi.yaml) (OpenAPI 3.1).

Plain HTTP via `--esplora-listen` / conf `esplora_listen` (default **off**). TLS
via reverse proxy for **clearnet**; onion is plain TCP (`ADD_ONION` to loopback).
App `ServeLimits` always on (same model as Electrum).

| Endpoint group | Status | Notes |
|----------------|--------|-------|
| Tip | done | `/blocks/tip/height` and `/blocks/tip/hash` stamp **live tip** on block/tx/header routes and the **SH watermark** on `/address/` and `/scripthash/`. Details follow. |
| Blocks list | done | `/blocks`, `/blocks/:start_height` (10 summaries, newest-first) |
| Block | done | `/block/:hash` JSON, `/raw`, `/status`, `/header`, `/txids`, `/txid/:i`, `/txs[/:start]` and `/txs/summary` serve a block. Details follow. |
| Tx | done | `/tx/:txid`, `/hex`, `/raw`, `/status`, `/merkle-proof`, `/merkleblock-proof` and `/outspend(s)` serve a transaction. Details follow. |
| Output by position | done | `GET /block-height/:height/tx/:index` returns the confirmed transaction. `/out/:vout` and `/tx/:txid/out/:vout` return one confirmed output. `POST /block-heights/txs/outs` returns one array slot per requested position. Details follow. |
| Address / scripthash | done | `/address/`, `/scripthash/`, `/utxo`, `/txs`, `/txs/mempool`, `/txs/chain` and `/txs/summary` serve an address or scripthash. Details follow. |
| `/txs/summary` | dialect | `/txs/summary` serves compact confirmed history. Details follow. |
| `/block/:hash/txs/summary` | dialect | `/block/:hash/txs/summary` serves one compact row per block tx. Details follow. |
| Mempool / fees | done | `/mempool`, `/mempool/txids`, `/mempool/txids/page`, `/mempool/recent`, `/mempool/removed` and `/fee-estimates` serve mempool and fee data. Details follow. |
| `/mempool/removed` | dialect | `/mempool/removed` lists committed removals. Details follow. |
| `POST /tx` | done | `POST /tx` broadcasts a transaction. Details follow. |
| `POST /txs/test` | done | `POST /txs/test` tests transactions without admitting them. Details follow. |
| `POST /txs/package` | done | JSON array of at most 25 hex txs, `?maxfeerate=` in BTC/kvB (satoshi precision, as bitcoind reads it) and `?maxburnamount=` in BTC, as mempool/electrs. Answers RPC `submitpackage`'s object (200 once evaluated, a failed member included). Refused before evaluation: the route's own checks answer plain-text 400 (`invalid json: …`, more than 25 members, a member of the wrong length or not hex, `Invalid maxfeerate` / `Invalid maxburnamount` for a value that is not a non-negative number); what bitcoind refuses (empty array, undecodable member, a fee rate or burn amount it does not accept, a burn over `maxburnamount`, members out of topological order) is 400 `submitpackage RPC error: {…}`. The route evaluates like default `submitpackage`: Core's `IsChildWithParentsTree` `-25` does not run; a body over the limit is **413**. **503** without hub |
| electrs `/internal/*` | done | `POST /internal/txs`, `/internal/mempool/txs`, `/internal/block/:hash/txs`, `/internal/txs/outspends/*`, `/internal/address/*` and `/internal/scripthash/*` serve electrs internals. Details follow. |
| Unix listen | done | `--esplora-listen` takes a filesystem path (mode **0660**) for public REST plus `/internal/*`. Details follow. |
| Unknown path | 404 | plain body (including `/address-prefix`) |
| `GET /block-template` | opt-in | `GET /block-template` serves a GBT template when `--esplora-block-template` is on. Details follow. |
| **Non-goal / never** | — | Address-prefix search, Liquid/assets. mempool.space `/api/v1/` catalogue stays their Node. |

### Tip

`/blocks/tip/height` and `/blocks/tip/hash` are served.
REST stamps `X-Bitcoin-Chain-Tip` / `X-Bitcoin-Chain-Tip-Height` (CORS-exposed).
The stamp is the **live tip** for block/tx/header routes.
It is the **SH watermark** for `/address/` and `/scripthash/` so wallet JSON matches the SH join.
An empty chain omits them (existing 503).
If the pin dies mid-request: **503** `chain view moved`.

### Block

This row covers `/block/:hash` JSON, `/raw`, `/status`, `/header`, `/txids`, `/txid/:i`, `/txs[/:start]` and `/txs/summary` (dialect; row below the `/txs/summary` row).
Stale blocks disconnected during the current process are readable by hash.
Restart forgets that membership, so reopened stale blocks return **404** until reconnected and disconnected again.
Header-only and never-connected bodies are **404** on all of these routes but `/status`, before any ancestry walk.
`/status` answers from the stored header, so also after a restart and without a body: the original height, `in_best_chain: false`, and `next_best: null`. A header that extends the tip and has not connected yet is **404**: LDK takes `in_best_chain: false` for a reorg.
Height resolution walks at most 10,000 headers to an active ancestor or genesis.
Beyond that, summary and status return **404**.
Stale median time uses up to 11 headers on that branch.
Stale JSON summaries require stamped `txstat`.
Unstamped stale summaries return **404** without reconstructing witnesses.
`?asof=` still requires a best-chain ancestor.
JSON `bits` is the compact-target **u32** (Esplora schema, not Core hex).
`size` / `weight` are BIP144 total size and BIP141 weight (witness included).

### Errors on malformed and unknown path segments

Status and plain-text body follow mempool/electrs `e55bd2a` (rule 2, `src/rest.rs`):

| Segment | Answer | mempool/electrs `e55bd2a` |
|---|---|---|
| txid or block hash that is not 64 hex digits (a `0x` prefix included) | **400** `Invalid hex hash` | `From<HexToArrayError>`, `:2170-2174` |
| `/scripthash/:hash` not hex of even length | **400** `Invalid hex string` | `From<FromHexError>`, `:2164-2169` |
| `/scripthash/:hash` not 32 bytes | **400** `Invalid scripthash` | `parse_scripthash`, `:2126-2133` |
| `/address/:address` that does not parse | **400** `Invalid Bitcoin address` | `From<address::ParseError>`, `:2175-2180` |
| `/address/:address` of another network | **400** `Address on invalid network` | `address_to_scripthash`, `:2088-2124` |
| unknown block on `/block/:hash` and its `/header`, `/raw`, `/txids`, `/txid/:i`, `/txs[/:start]` | **404** `Block not found` | `:837-916` |
| `/block/:hash/txid/:i` past the last tx | **404** `tx index out of range` | `:906` |
| unknown txid on `/tx/:txid` and its `/hex`, `/raw`, `/outspends` | **404** `Transaction not found` | `:1375`, `:1419`, `:1493` |
| unknown or unconfirmed txid on `/merkle-proof`, `/merkleblock-proof` | **404** `Transaction not found or is unconfirmed` | `:1445`, `:1461` |

These hold on every `/address/:address` and `/scripthash/:hash` route (stats, `/utxo`, `/txs`, `/txs/chain[/:last_seen_txid]`, `/txs/mempool`, `/txs/summary[/:last_seen_txid]`) and on every `/block/:hash` and `/tx/:txid` route above, `/status` included for a malformed segment. The address or scripthash is read before a path cursor, so a bad one answers its 400 whatever the cursor is; electrs drops an unparseable cursor (`:1159`, `:1203`). Blockstream/electrs `a5e1bd6` words three of these differently (`Invalid hex string` for a hash, `Invalid scripthash` for any bad scripthash, the parser's own text for an address); mempool/electrs has every one of these routes, so rule 3 does not apply. `/internal/*`, `/block/:hash/txs/summary`, `/tx/:txid/out/:vout`, the `?asof=` parameter, a malformed path cursor and unknown paths keep **404** `Not Found`; the `/mempool/txids/page/:last_txid` cursor and its `/internal` twin keep **400** `unparseable txid`. A `0x` prefix is malformed in every path hash and cursor; `?asof=`, `?after_txid=` and hashes in a request body take it.

Rows that win over mempool/electrs:

- An address is checked against the node's network as Bitcoin Core checks it (rule 1): a `tb1` address on regtest is **400** `Address on invalid network`, as Core's `validateaddress` finds it invalid there. mempool/electrs accepts an address of any test network on testnet, testnet4, signet and regtest (`:2096-2107`); Blockstream/electrs `a5e1bd6` checks the one network (`is_valid_for_network`, `src/rest.rs:2043-2063`).
- An unknown `/tx/:txid/outspend/:vout` is **404** `Transaction not found` and an unknown `/block/:hash/status` is **404** `Block not found`. mempool/electrs answers 200 for both, an unspent outspend (`:1474-1488`) and a status that is not in the best chain (`get_block_status`, `src/new_index/schema.rs:1307-1324`), which a client cannot tell from an output or block the server has. The 404 follows the Tx and Block rows: an object the node does not hold is **404**.

All of these are pinned by `malformed_and_unknown_segments_answer_as_electrs` in `crates/rbitcoin-esplora/tests/esplora_http_journey.rs`.

### Tx

This row covers `/tx/:txid` full JSON, `/hex`, `/raw`, `/status`, Electrum `/merkle-proof`, BIP37 `/merkleblock-proof`, and `/outspend(s)`.
`/outspend(s)` takes `vin` from the spent slot; unspent omits it.
Below seqsigwit prune, JSON is 200 partial (`pruned: true`, vout+status).
`vin` is one object per stored input edge, with `txid`, `vout`, `is_coinbase`, and `prevout`.
`prevout` is always present on every route that returns tx JSON (full, mempool wire body, pruned partial): `null` for a coinbase input and for an input whose spent output is not stored, as electrs serializes `TxInValue.prevout` (an `Option` without `skip_serializing_if`, mempool/electrs `e55bd2a` `src/rest.rs:272`, Blockstream/electrs `a5e1bd6` `src/rest.rs:227`).
`vin` is absent when no edges are stored.
Stamped `txstat` fills `fee`/`size`/`weight`.
Mempool-only txs (not in Class A) use the wire body from the mempool hub (`vin`/`vout`/`size`/`weight`/`fee`/`sigops`, `status.confirmed` false), including `GET /tx/:txid/status`.
Live `/outspend(s)` overlay mempool spends of confirmed coins.
`?asof=` omits mempool.
`?asof=<hash>` on `/status` and `/outspend(s)` gives confirmed/spent as of that ancestor.
`/outspend(s)?asof=` is **404** `Transaction not found` for a transaction that is not confirmed at that ancestor.
It is 404 if not on chain.
`GET /tx/:txid/outspends` answers every output, as Esplora does.
An outspends reply over 10,000 entries (`GET /tx/:txid/outspends`, `GET /txs/outspends`, `/internal/txs/outspends/by-txid`, or `/internal/txs/outspends/by-outpoint`) is built under the node's single heavy turn, the one heavy unpaged SH joins take.
Such replies are built one at a time and the rest wait.
All four outspends routes (`GET /tx/:txid/outspends`, `GET /txs/outspends`, `/internal/txs/outspends/by-txid`, and `/internal/txs/outspends/by-outpoint`) use a dedicated **32 MiB** outspends reply-byte budget for replies estimated over **64 KiB**, isolated from `/mempool/txids` and `GET /block-template`.
Replies estimated at or below 64 KiB skip that budget so a slow large client cannot starve them, and a single reply larger than 32 MiB takes the whole outspends budget so one still goes out at a time.
If the budget stays spent for 30 s, those routes answer **503** `reply budget exceeded`.
`?start_index=N` (dialect, any offset) answers vouts `N..N+10,000` without the turn.
A `start_index` past the last output is **404** `start index out of range`.
0 on a tx with no outputs is `[]`.
A non-integer one is **400**.
`GET /txs/outspends?txids=` takes at most 50 txids (else 400 `Too many txids requested`).
Their output counts, repeats included, may sum to at most 250,000 (else 400 `Too many outputs requested`).
`GET /tx/:txid?asof=` stays **404**.
A transaction that was confirmed, was reorged out, and is not in the mempool (a conflict took its input, or nobody re-broadcast it) is **404** on `/tx/:txid`, `/hex`, `/raw`, `/outspend` and `/outspends`.
It answers `200 {"confirmed":false}` on `/status`.
It has no row on `GET /txs/outspends`, `/internal/txs` and the bulk outspends.
Those stay 200: `/internal/txs` omits the row, the outspends routes return an empty array for that txid.
On the routes that return the transaction, `status.confirmed` false means the mempool holds the tx.
When it does, the body (`/tx/:txid`, `/hex`, `/raw`, `/internal/txs`) is the mempool's copy, not the stored row of that txid, whose witness can differ.
A txid that is neither stored nor in the mempool answers the same on `/status`, as electrs, blockstream.info and mempool.space do for both, so a client can ask before it broadcasts.
The other routes answer 404 for it, and so does `/status?asof=` for a txid the store never saw.
While a connect, disconnect or reorg holds the pool, or one finished since the request began, a stored row that is neither confirmed nor in the mempool yet answers **503** `chain view moved` (a bulk route answers 503 for the whole batch) instead of 404, or of `confirmed: false` on `/status`.
A txid the store never saw answers the same 503 on every one of those routes except `/status`, since the block that is connecting can hold it.
The disconnected blocks' transactions are not back in the mempool until the reorg ends.
A request that arrives during the hold first waits for it to end, up to 5 s, so the 503 is for a longer hold or a tip move during the request.
A block connect holds the pool only from its tip move to the end of its pool strip, as for Electrum above.
Every `chain view moved` 503 carries `Retry-After: 1`.
`/status` reads its answer on the pinned view and asks the mempool only for an unconfirmed one.
`GET /block/:hash/txs` is not covered by that rule.
It builds each row against the live tip, so a stale block this process disconnected still lists its transactions with `confirmed: false` even when they are not in the mempool.
`?asof=` never reads the mempool and keeps its answer.
`/outspend(s)` answers **503** `chain view moved` instead of unspent while a connect, disconnect or reorg holds the pool.
A read that arrives during such a hold first waits for it to end, up to 5 s (a block connect holds the pool from its tip move to the end of its pool strip).
The error is for a longer hold or one that starts during the read.

### Output by position

`GET /block-height/:height/tx/:index` is the same JSON as `GET /tx/:txid` for that confirmed tx, including a pruned partial and the genesis coinbase.
A missing height or index is **404**.
A non-integer segment is **400**.
`GET /block-height/:height/tx/:index/out/:vout` and `GET /tx/:txid/out/:vout` return one confirmed output: Esplora vout fields plus boolean `spent` and `status` of the creating transaction.
`POST /block-heights/txs/outs` returns a JSON array of those outputs, one element per requested position.
`spent: true` is **200** and still includes the script and value (`gettxout` returns null once spent).
A mempool spend stays `spent: false` with the script present.
Genesis coinbase outputs, a mempool-only tx, a header with no body, and a missing vout are **404** on a GET and JSON `null` in a batch slot.
The batch body is `[[height, index, vout], …]` (same length and order, duplicates kept).
One bad element is **400** for the whole body.
More than 300 is **422** `body too long`.
An empty array is **200** `[]`.
`?asof=<hash>` on all four pins one best-chain ancestor.
Tip headers and status name that pin.
A height above it is **404** or batch `null`.
A later spend stays `spent: false`.
A dead or disconnected hash is **404** `Not Found` for the whole GET or POST (no sibling at that height).
`out` is this output.
`outspend` is the spender.
No `--sh-index`.

### Address / scripthash

`:hash` and `POST /scripthashes/*` entries are `sha256(scriptPubKey)` hex in digest order, as electrs reads them (Electrum's scripthash is the same bytes reversed).
This row covers stats + `/utxo` + `/txs` + `/txs/mempool` + `/txs/chain[/:last_seen_txid]` + `/txs/summary[/:last_seen_txid]` (dialect; next row).
`/utxo` matches Electrum listunspent (mempool funding + drop mempool-spent confirmed).
`/txs` and `/txs/mempool` use full Esplora tx JSON for mempool-only rows (wire from the hub).
`?after_txid=` on `/txs` and `/txs/summary` skips through that tx (mempool then chain).
Without `limit`, `/txs` answers at most 50 rows in all, its mempool rows first and confirmed rows after them up to that total, as mempool/electrs `e55bd2a` answers its `max_txs` default (`--rest-default-max-mempool-txs` 50, `src/config.rs:253-257`, `src/rest.rs:1011-1020`): 50 mempool rows leave no confirmed row, and a confirmed cursor or `order=asc` gives 50 confirmed rows. Blockstream/electrs `a5e1bd6` answers up to 50 mempool rows plus 25 confirmed rows (`src/rest.rs:1428-1436`). `/txs/chain` stays 25 rows.
Unknown or unparseable → **422** `after_txid not found`.
On `/txs/chain`, whose cursor is in the path, a non-empty `after_txid` is **400** `after_txid is not a parameter of /txs/chain; use /txs/chain/:last_seen_txid`.
Mempool rows are in txid order, highest first, on `/txs`, `/txs/mempool` and the `POST` routes. When a script has more than 50, pass the 50th as `?after_txid=` for the rest: a confirmed cursor advances only the confirmed page.
`?limit=N` and `?order=asc|desc` (an extension; not in Esplora) on `/txs`, `/txs/chain[/:last_seen_txid]` and `/txs/summary[/:last_seen_txid]` of `/address/:address` and `/scripthash/:hash` set the confirmed page's length and direction.
`limit` is 1 to **1000** on `/txs` and `/txs/chain` and 1 to **5000** on `/txs/summary`; without it a page is 25 rows on `/txs/chain`, 50 in all on `/txs`, mempool rows included, and 5000 on `/txs/summary`.
With a `limit`, a page of more than 25 confirmed full transactions holds at most 4000000 bytes of reply, prevouts and the mempool rows of `/txs` included; above that it is **400** `the page's transactions are over 4000000 bytes, use a smaller limit`. A page without `limit` has no byte bound.
`order=desc` is newest first, the default; `order=asc` is oldest first, the exact reverse, and a cursor gives the rows after that tx in that order.
Rows of one block follow their position in the block, as in mempool/electrs (`TxHistoryKey.tx_position`): last first with `desc`, on the `POST` routes too.
With `order=asc` a txid confirmed twice (BIP30, two on mainnet) has a row for each; as a cursor it stands for the later one, so a walk ends, and a page that ends at the first passes over the rows between the two.
Anything else is **400** `limit must be an integer from 1 to <max>` or `order must be asc or desc`.
On `/txs`, `order=asc` pages the confirmed history only (the mempool rows are on `/txs/mempool`), and with `order=desc` `limit` sets the confirmed part; the mempool part stays up to 50.
A longer `limit` does not lift `--max-sh-creates`.
`?offset=K` (an extension; not in Esplora) on `/txs/chain` of `/address/:address` and `/scripthash/:hash` skips the first `K` confirmed rows in the page's order, so page `n` of a fixed `limit` is `offset = n × limit`, and `order=asc` reaches the back pages from the oldest end with a small offset.
Past the last row the page is `[]`.
`offset` is 0 to `--max-sh-creates × 3 × 814` (24420000 at the default cap; no bound with `--max-sh-creates 0`): 814 is the fewest entries a 4 KiB list page holds, so the bound is what the read budget's pages hold at the sparsest packing.
Anything else is **400** `offset must be an integer from 0 to <max>`; with a path cursor it is **400** `offset does not combine with a cursor`.
On `/txs` and `/txs/summary` an `offset` is **400** `offset is supported on /txs/chain only`.
A skip reads the script's lists from the page's end up to its row; one that reads more than the read budget is refused as any page is, **503** `page read budget exceeded`, also below that bound.
`--sh-unspent` changes nothing about `offset`.
`POST /addresses/txs` and `POST /scripthashes/txs` (and `/txs/summary`) take a JSON array (max **300**; over → **422** `body too long`).
Unique scripts join once per request and merge newest-first into one page: on `/txs` 50 rows in all as for one script, on `/txs/summary` 5000 confirmed rows (mempool rows stay in front on `/txs`, up to 50 per page merged across the scripts, and paged as for one script).
A later page walks past each script's first page.
On a unix listener, `X-Rbitcoin-Client`: last-1 GET join + last-bulk POST (16 MiB packed/client), 30s idle, 256 clients, singleflight on the same `(client, sh)`.
TCP ignores the header, loopback too (stack-local join).
Concurrent different GET scripts replace last-1.
Unbounded process LRU stays **X-M3**.
It needs SH finalize.
Stamp is visible SH (durable + pending write-behind), matching live tip while jobs sit in RAM.
`?asof=<hash>` on `/`, `/utxo`, `/txs`, `/txs/chain`, `/txs/summary` gives a confirmed join at that ancestor **at or behind visible SH**, with **no** mempool.
Headers are the asof hash.
It is 404 if not on chain or ahead of visible SH.
`/utxo` and a script's stats answer **503** `chain view moved` while a connect, disconnect or reorg holds the pool.
A read that arrives during such a hold first waits for it to end, up to 5 s (a block connect holds the pool from its tip move to the end of its pool strip).
No read is answered from the new tip joined with the pool before its strip, so a just-confirmed transaction is not listed twice in `/utxo` or counted again in `mempool_stats`. The exception is a store fault between the tip move and the strip, which ends the hold with the pool unstripped. electrs can show both for a moment after any block.
The error is for a longer hold or one that starts during the read.

### `/txs/summary`

**Not** in Blockstream Esplora [`API.md`](https://github.com/Blockstream/esplora/blob/master/API.md).
The row is compact `{txid, value, height, time, tx_position}` like mempool.space `/address/:addr/txs/summary`.
It is confirmed only (5000/page, as mempool/electrs `e55bd2a` answers its `--rest-default-max-address-summary-txs` default, `src/config.rs:259-263`, read at `src/rest.rs:1205-1206` and `:1281-1282`; newest first, including a multi-script post of that same merged page; `?limit=` and `?order=` on the single-script routes, see above).
The path cursor is `/:last_seen_txid`, and mempool.space `?after_txid=` works (unknown → **422**).
`value` is net sats for that script in that tx (funded − spent). A multi-script post has one row per tx, its `value` summed over every posted script, as mempool/electrs `e55bd2a` `summary_group` collates the rows of all posted scripts by txid (`collate_summaries`, `src/new_index/schema.rs:657-754`).
`time` is the confirming header timestamp (`0` if the header is missing).
`tx_position` is that tx's index in the block.
Mempool rows stay on `/txs` and `/txs/mempool`.
A page, in either order, of a script with no more creates than the page limit and no more than 25 is served above the `--max-sh-creates` create count. It still takes that cap's output bounds: a transaction paying the script with more outputs than the cap is refused before it is decoded, and the page is refused once its transactions pay the script more than the cap of times beyond once each (**503**).
A longer list, at any cursor and in either order, takes the cap from its create count before the list is read.
With `--sh-spend-index`, a script whose spend history is complete is served above the cap from that index, and so are its unpaged stats and `/utxo` (see the flag). Otherwise they **503**.

### `/block/:hash/txs/summary`

**Not** in Blockstream Esplora [`API.md`](https://github.com/Blockstream/esplora/blob/master/API.md).
It has one row per tx in block order, coinbase first: a JSON **array** `[txid, fee, weight, value]`, not an object, to keep a full block small.
`fee` is sats (coinbase `0`).
`weight` is BIP141 weight units (not sigop-adjusted).
`value` is the sum of that tx's outputs in sats.
Malformed, unknown, and header-only hashes are **404** `Not Found`.
Stale blocks disconnected by this process are readable.
It uses the same live-tip stamp.
It reads stamped `txstat` plus `txout` values, so a `--prune-seqsigwit` block still answers.
An active block whose `txstat` rows predate schema 25 is answered from the reconstructed block and nothing is written.
Pruned that is **404** `pruned`.
An unstamped stale block is **404** without reconstruction.
No `--sh-index`.

### Mempool / fees

This row covers `/mempool`, `/mempool/txids`, `/mempool/txids/page[/:last]`, `/mempool/recent` (accept-order ring), `/mempool/removed` (dialect; next row), and `/fee-estimates`.
A `/mempool/recent` row's `value` is the sum of the tx's prevout values, so its outputs plus its fee, as mempool/electrs `e55bd2a` fills `TxOverview.value` (`src/new_index/mempool.rs:529`; Blockstream/electrs `a5e1bd6` `:459` the same).
`/mempool/txids` is encoded directly to JSON bytes.
It is shared across concurrent and sequential hits at the same `mempool_sequence` via singleflight.
It is bounded with `GET /block-template` by a 64 MiB reply-byte budget held across 64 KiB write frames until dropped.
A miss waits up to 30 s and answers **503** `reply budget exceeded` when spent.
A single reply larger than 64 MiB takes the whole budget so one still goes out at a time.
`/fee-estimates` is sat/vB at the estimator's 1 sat/kvB resolution, each at least `mempoolminfee`.
A target without an estimate is left out.
When none has one, mainnet is **503** `fee estimates unavailable` and every other network is **200** `{}`.
A 200, `{}` included, carries `Cache-Control: public, max-age=10`, as mempool/electrs `e55bd2a` and Blockstream/electrs `a5e1bd6` send every `/fee-estimates` answer (`TTL_SHORT`, `src/rest.rs`); the mainnet 503 carries no `Cache-Control`, like electrs' error answers; whether an intermediary stores it is left to that intermediary's policy.
mempool.space `/api/v1/fees/recommended` is its backend's surface, not served here (**404**).

### `/mempool/removed`

**Not** in Blockstream Esplora [`API.md`](https://github.com/Blockstream/esplora/blob/master/API.md).
The body is `{oldest, removed}`: the committed removals the pool still holds, oldest first.
Each row is `{seq, txid, reason}` with Core's `MemPoolRemovalReason` name (`expiry`, `sizelimit`, `reorg`, `block`, `conflict`, `replaced`), or `peerdropped`, which Core does not have: the peer that `--peer-mempool-sync` follows no longer has the tx, or the Core node that `--core-zmq-sequence` follows reported the tx removed, and its message does not carry the reason.
A `replaced` row adds `by`, the replacing txid.
`seq` is the RPC `mempool_sequence` that removal took.
Every removal numbered `oldest` or later is listed.
The list holds 16,666 rows, the removals of one maximal block of the smallest transactions.
Past that the oldest row drops.
A package or 1p1c admit the node takes back writes no row.
`testmempoolaccept` admits nothing.
A `replaced` row whose replacement did not stay is dropped once the replaced transaction is back in the pool.
There are no query parameters, no long-poll.
Without a mempool: `{"oldest":1,"removed":[]}`.
It is not stamped.
The client procedure is in [`docs/operator/interfaces.md`](./docs/operator/interfaces.md#mempool-removal-reasons).

### `POST /tx`

Broadcast goes via the mempool hub.
It is **503** if the hub is absent.
A tx whose txid is already in the mempool, under this witness or another, is **200** with the txid, as Esplora in front of Core answers.
A refused tx is **400** `sendrawtransaction RPC error: {"code":-26,"message":"min relay fee not met"}`: the code and reason `sendrawtransaction` gives, in Esplora's body.
`GET /broadcast` is not served (**404**).

### `POST /txs/test`

This is a mempool/electrs route (Blockstream has none).
It takes a JSON array of hex (1 to 25; an empty array is `400` with bitcoind's error, as electrs relays it) → `MempoolHub::test_accept_rows_async`, the walk RPC `testmempoolaccept` uses (no admit).
Two or more are tested as a package, as bitcoind does behind mempool/electrs, so a child may spend a parent from the same request.
Rows have mempool's fields (`allowed`, `vsize`, `fees.base` / `effective-feerate` / `effective-includes`, `reject-reason`) plus Core's `package-error` for a package-wide failure.
`?maxfeerate=` is BTC/kvB like electrs, read at satoshi precision as bitcoind `testmempoolaccept` reads it (`0` unlimited; omitted → 0.1 BTC/kvB). A value that is not a non-negative number is plain-text 400 `Invalid maxfeerate`; one bitcoind refuses (more than 8 decimals, 1 BTC/kvB or more) is 400 `testmempoolaccept RPC error: {…}`.

### electrs `/internal/*`

These routes are **Unix listen only**.
TCP GET/POST `/internal/…` → **404** (same unknown-path fallback).
`POST /internal/txs` is served.
It is 400 on unparseable id.
A txid neither confirmed nor in the mempool is omitted.
A pruned confirmed txid is the pruned partial, the same body as `GET /tx/:txid`.
`POST /internal/mempool/txs` is mempool only.
`GET /internal/mempool/txs[/all or /:last]` returns txid-sort pages, default `max_txs=10000`.
`/all` is registered first.
`GET /internal/block/:hash/txs` returns the full list.
Public `/txs` stays 25/page.
`POST /internal/txs/outspends/by-txid` returns same-length slots, unknown → `[]`.
It takes at most 1,000 txids, else 400 `Too many txids requested`.
Output counts summed over the txids are at most 250,000, else 400 `Too many outputs requested`.
`POST /internal/txs/outspends/by-outpoint` takes `txid:vout` (at most 250,000 entries, else 400 `Too many outputs requested`).
Malformed → `{"spent":false}`.
`GET /internal/address/:address` and `GET /internal/scripthash/:hash` return the public stats body, `?asof=`, and chain-tip headers, not refused by `--max-sh-creates`.
The public routes on the socket keep the cap.
An unused scripthash such as 64 zeros is 200 with zero counters, so a client can probe for the route.
`GET /internal/address/:address/history` and `GET /internal/scripthash/:hash/history` are served.
`:hash` is `sha256(scriptPubKey)` hex in digest order, not Electrum's reversed scripthash, same as public `/scripthash/:hash`.
The body is one JSON array of `{"tx_hash", "height"}` objects, one object per confirmed transaction. Order is Electrum `get_history`: height, then position in the block.
There is one row per confirmed instance, so a BIP30 duplicate coinbase is listed at both heights, as the stats' `tx_count` counts it, where `get_history` keeps only the first.
The route accepts `?asof=` and the stats' chain-tip headers.
It has no mempool rows.
It is not refused by `--max-sh-creates`.
It is written one create wave at a time, each wave under the `--heavy-sh-creates` turn.
A failure after the headers, or a reader that stalls for the idle timeout, aborts the chunked body instead of ending it.
`/internal/scripthash/` + 64 zeros + `/history` is 200 `[]`, 404 on an older node.
Snapshot JSON is published on the hub (no admit-path build).
`GET /mempool/txids/page` is public electrs (both listeners).

### Unix listen

`--esplora-listen` filesystem path (mode **0660**).
It serves public REST plus `/internal/*`.
TCP `--esplora-listen host:port` never mounts `/internal`.

### `GET /block-template`

`--esplora-block-template` is required (default off → **404**).
It returns the same JSON as RPC `getblocktemplate` `{"rules":["segwit"]}` template mode.
It is **503** without tip or when the shared 64 MiB Esplora reply-byte budget stays spent for 30 s (`reply budget exceeded`).
`Cache-Control: no-store`.
It caches pre-encoded bytes for 15 s, invalidated on a new tip, or on a mempool change (`template_updates`) once the template is 5 s old (Core `getblocktemplate`).
Concurrent misses share one build and cache hits share the encoded buffer zero-copy.
No proposal/longpoll HTTP (parked **Q-64**).

### BlindBit oracle v1 (silent payments over HTTP)

With `--sp-tweaks`, the Esplora listener also serves the BlindBit oracle
v1 HTTP API under `/blindbit/v1/`. BlindBit v2 moved to gRPC.

The v1 HTTP
clients are Dana's [`spdk`](https://github.com/cygnet3/spdk)
(`backends/blindbit-v1`), Bull Bitcoin mobile, and blindbitd. Point the client
at `http://host:port/blindbit/v1`. Without `--sp-tweaks` the prefix is **404**.

The served height is the lower of the tip and the tweak index's last height.
Until the index passes its origin there is no served height: `info` and
`block-height` are **503** `no height indexed`, and every height route is **404**.

`tweaks`, `tweak-index` and `utxos` start at Taproot activation (the tweak
index origin) and are **404** below it.

`block-hash`, `filter/*` and `spent-index`
answer any height up to the served height. Below the origin both filters and
the spent index are empty and read nothing, since no output there can be a
silent payment.

| Route | Notes |
|-------|-------|
| `GET /info` | `network` is the Core `-chain` name (`main`, `test`, `signet`, `regtest`); spdk rejects BlindBit's `testnet`. `height` is the served height (**503** while there is none, never `0`). All three tweak modes are `true`; `tweaks_only` is `false`. |
| `GET /block-height`, `GET /block-hash/:h` | `{"block_height"}`, `{"block_hash"}` (display hex). |
| `GET /tweaks/:h?dustLimit=` | Cut-through: tweaks of eligible txs with a P2TR output not yet spent. `dustLimit` keeps a tx whose largest remaining P2TR output is `>= dustLimit` (BlindBit's edge; **not** `--sp-tweaks-dust`). |
| `GET /tweak-index/:h?dustLimit=` | Every eligible tx; `dustLimit` over all its P2TR outputs. |
| `GET /utxos/:h` | Every P2TR output of every eligible tx, with `spent`. BlindBit drops spent rows over time; spent rows stay here. |
| `GET /filter/new-utxos/:h`, `GET /filter/spent/:h` | BIP158 GCS (P=19, M=784931, keyed by the block hash), `filter_type: 4`. New-utxos holds the x-only key of every P2TR output in the block. Spent holds the spent-index hashes. Built per request from the block's own txs: one `txout` span for the keys, and the input edges plus the txid sidefile for the spends. No parent tx and no witness is read, and nothing extra is stored. A key repeated in one block is written once (BlindBit writes it twice); membership is the same. |
| `GET /spent-index/:h` | First 8 bytes of `sha256(txid ‖ vout_le ‖ block_hash)` (internal byte order) for every non-coinbase input. BlindBit hashes only P2TR prevouts; the input edge does not carry the parent's script, so every spend is hashed here. spdk tests its own outpoints for membership, which a superset answers the same way. Always `{"block_hash","data"}`; BlindBit returns a bare `[]` when empty, which spdk cannot parse. |
| `POST /forward-tx` | `{"data":"<hex>"}` → mempool hub, as Esplora `POST /tx` (a tx already in the mempool is its txid). The answer is the txid as a JSON string (spdk parses it; BlindBit sends an empty 200). A refused tx carries the same reason and `-27` test as `POST /tx`. Errors are `{"error"}` with **400**, or **503** without a hub. |

A bad height is **400** `could not parse block height`; a height above the
served height is **404** `height not indexed`. Store errors use the
listener's statuses (**404** not found or pruned, **503** rejected or stale)
with an `{"error"}` body.

A reorg of that height between
the reads one answer is built from is **503** `chain view moved` with
`Retry-After: 1`; ask again.
Eligibility is BIP-352 as for `blockchain.tweaks.subscribe`.

All `/blindbit/v1/` routes share one limit of requests in flight: half the
node's blocking pool (`available_parallelism`, at least 4). It is taken
before a listener slot, so the ~200 asks spdk keeps open per scan queue there
without holding listener slots. A request keeps its permit until its read
returns, even after a timeout or a client disconnect.

## No Esplora WebSocket

Esplora and electrs have no WebSocket. mempool.space's `/api/v1/ws`
(`want`, `track-address`, `track-tx`, …) is its backend's surface, so
`/ws` and `/v1/ws` are **404** here.

Wallets watching live use Electrum
subscriptions, or mempool's backend in front of this Esplora.

## BIP324 v2 short-ID surface (live paths)

Encode/decode uses Core’s `V2_MESSAGE_IDS` table (`crates/rbitcoin-net/src/v2.rs`).
**Live IBD + tip follow + tip tx relay** commands with short IDs:

| Short ID | Command | Role |
|----------|---------|------|
| 1 | addr | peers |
| 2 | block | IBD / tip body |
| 3 | blocktxn | compact fill |
| 4 | cmpctblock | tip HB |
| 5 | feefilter | tip policy |
| 9–15 | getblocks…mempool | headers/blocks/inv |
| 17–21 | notfound…tx | ping/pong/sendcmpct/tx |
| 22–27 | getcfilters…cfcheckpt | BIP157 basic while `--block-filter-index` is on. A stop past the filter watermark is silence; an out-of-range request disconnects (Core) |
| 28 | addrv2 | BIP155 |

Long-form (no short ID): `version`, `verack`, `wtxidrelay`, `sendheaders`,
`sendaddrv2`, and unknown/extension commands.

**Not implemented as product features** (short slots 29–36 placeholders, 37
`feature`): decode may reject unknown short IDs.

Slots 22–27 are live for BIP158 basic filters while `--block-filter-index` is
on (`NODE_COMPACT_FILTERS` once filters first reach the tip, `getcfilters`,
`getcfheaders`, `getcfcheckpt`, `getblockfilter`). A request whose stop height
is past the filter watermark is silence, not an empty filter or a short batch.
So is one whose stop block a reorg replaces while it is answered.

As in Core's `PrepareBlockFilterRequest`, start past stop, 1000+ `getcfilters`,
or 2000+ `getcfheaders` heights disconnects the peer.

## Deferred surfaces

Core wallet RPC, fee-estimator research quality, BIP331 native wire enum,
durable orphans: **out of scope** for this plan. GBT **template RPC** is
shipped (see above); stratum / pool software is not.

**Permanent non-goals for Electrum/Esplora:** address-prefix autocomplete,
Liquid/assets, in-binary mempool.space `/api/v1/` (MariaDB cubes / mining /
lightning).

**0.8** is electrs HTTP drop-in except prefix. Core RPC for that
stack is TCP plus an opt-in Core cookie (`--rpc-cookie-file`, stock mempool);
the unix-socket patch is optional.
