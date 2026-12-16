# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
for the **0.x** experimental line (breaking on-disk and API changes are expected
before 1.0).

## [Unreleased]

### Changed

- **Workspace version 0.10.99:** in-tree toward 0.11.0.
  Published GitHub Releases remain 0.10.3; `v0.10.x` is the patch branch.

## [0.10.3] — 2026-12-15

### Highlights

- **Scripthash reads count the outputs that pay the script, not only its
  transactions.** `--max-sh-creates` and `--heavy-sh-creates` now bound
  the outputs an unpaged Electrum or Esplora join expands, so a few large
  transactions cannot make one request decode unbounded outputs. An
  address paid by fewer transactions than the cap but more outputs than
  the cap, such as one that receives batched payouts, is now refused
  (Esplora 503, Electrum error). Raise `--max-sh-creates`, or set it to 0,
  to serve such addresses.
- **A refused local submit is no longer parked in the orphanage.** A
  `sendrawtransaction`, Electrum broadcast, or Esplora `POST /tx` with an
  unknown parent is answered `bad-txns-inputs-missingorspent` and
  forgotten, as in Core, so an API client cannot fill the orphanage.
- **Peer transaction announcements cost less.** A notfound that ends a
  transaction's last open request drops every announcement of it, so it
  no longer counts toward the peer's 5,000-announcement cap. A txid
  `inv` reads the store on the blocking pool, not a Tokio worker.
- **Damaged store records no longer abort or panic the node.** A corrupt
  input count fails with `Corrupt` before memory is reserved for it, a
  header with a zero target saturates `chainwork` instead of wrapping it,
  and a damaged block-filter or silent-payments slot fails a read with
  `Corrupt` instead of panicking or growing the body file by gigabytes.
- **The API call log no longer panics on non-ASCII params after an
  extended private key.** That panic dropped the Electrum connection or
  failed the RPC call with HTTP 500, even with the API log off.
- **A stop on a nearly full disk no longer leaves a node that will not
  start.** The `tx.head` snapshot is replaced atomically. A snapshot that
  fails at stop now fails the stop, so the node exits non-zero instead of
  logging `node: clean exit`.
- **A power cut early in a new datadir no longer leaves a store that
  never opens.** Such a datadir now opens, and
  `RBITCOIN_SH_FORCE_REBUILD=1` requests the scripthash rebuild before the
  store opens.
- **A `spent.delta` commit that lags its marker no longer leaves spends
  unspent after a restart.** Open replays from the commit's sealed tip.
  Stop the node before copying a datadir.
- **IBD no longer stalls, or re-requests one block in a tight loop,
  after it abandons a header or rewinds the header walk.** A single-block
  isolation request made while an earlier one is released is kept.
- **Windows: the IOCP and worker-pool I/O sessions grow their queue in
  place,** so files opened earlier stay bound to a live completion port.
- **Mainnet, testnet, and signet DNS seeds move from achownodes.xyz to
  achownodes.org,** matching Bitcoin Core.

Thanks to @Husteem, @remcoros, @xstoicunicornx, @botcount, @hans-crypto,
@Naomi-Gift, @niteshbalusu11, and @ordpool-space for changes in this
release.

### Changed


- **`--max-sh-creates` and `--heavy-sh-creates` also count the outputs that pay the script.** An unpaged scripthash join (Esplora chain stats, `/utxo` and unpaged history; Electrum `get_balance`, `listunspent` and history; newest-first pages and `from_height` windows that read every create) is admitted on its transaction count as before, then counts the outputs paying the script as it expands them, in waves bounded by decoded outputs. Past `--max-sh-creates` outputs paying the script it is refused after the wave that crossed the cap (Esplora 503, Electrum JSON-RPC error `scripthash join exceeds --max-sh-creates (at least <outputs> outputs, cap <N>)`); past `--heavy-sh-creates` outputs it takes the heavy turn and holds it until the read returns. One wave decodes at most `--max-sh-creates` outputs (or a fixed internal ceiling when the cap is 0 or above it), counting every output of its transactions, and a transaction paying the script with more outputs than the cap in total is refused before it is decoded (`scripthash join exceeds --max-sh-creates (a transaction paying the script has <outputs> outputs, cap <N>)`). The Esplora history walk and newest-first pages no longer than their limit stay served whatever their outputs; they decode in the same waves, and a transaction with more outputs than one wave is decoded alone. A script paid by fewer transactions than the cap but with more outputs paying it than the cap, such as an address that receives batched payouts, is now refused where it was answered; raise `--max-sh-creates` or set it to 0 to serve such scripts.


### Fixed


- **IBD no longer stalls, or re-requests the next block in a tight loop,
  after it abandons a header or rewinds the header walk.** When a manual or noban peer kept sending a
  mutated copy of the tip+1 block, a copy that confirm had already taken
  went back to the body queue after the abandon. The lookup mark still
  covered that height, so nothing ever took the stale body, the equal-work
  sibling was never requested, and a later block at that height was asked
  for thousands of times a second. A header-walk rewind that dropped the
  plan could leave the mark the same way. Dropping the plan now lowers the
  lookup mark to the confirmed tip.


- **A corrupt stored input count no longer reserves memory for that count
  before decode.** `decode_input_run_prefix` and `scan_seqsigwit_prevouts`
  sized their `Vec` from the `n_in` read off disk before checking the
  `seqsigwit` payload. A damaged count of `u32::MAX` asked for hundreds of
  GiB, and a failed allocation aborted the node on an RPC read such as
  `getblock`. Each input record is at least one byte, so a count larger
  than the payload is now `Corrupt` before any reservation (#2372).


- **A damaged block-filter or silent-payments idx slot no longer panics a
  read or grows the body by gigabytes.** Open checks only the newest slots,
  so a damaged slot further down stayed published. `getcfilters` over it
  could panic or allocate a span sized from the bad offset, and the next
  reorg's truncate grew `blockfilter.body` or the sp_tweaks body to the bad
  offset (about 4.5 GiB of real disk) and moved the next append there. A
  read over a slot outside the body, a run of records that do not meet end
  to start, or a record over 32 MiB (Core's `MAX_SIZE`) now fails with
  `Corrupt` before any buffer is sized. A truncate, and the startup fit of
  the last sp_tweaks record, now cut only inside the body and above the
  records kept before the cut, with a warning when the cut moves off the
  slot it would use first, and still keep exactly the slots asked for. A truncate that fails halfway
  refuses later writes until a restart fits the pair (#2364).


- **Windows IOCP and worker-pool thread-local sessions now grow their queue cap in place.**
  Previously, requesting a larger `min_entries` on the same thread (for example, `bulk_io` at 128 followed by `index_build_uring` at 256) closed and recreated the IOCP completion port, leaving previously associated file handles permanently bound to the closed port and failing subsequent `CreateIoCompletionPort` calls with `ERROR_INVALID_PARAMETER`. `UringSession::grow_entries_in_place` raises the cap without reopening the backend for IOCP and pool sessions while preserving ring reopen on Linux `io_uring`.


- **A refused local submit is no longer parked in the orphanage.**
  `sendrawtransaction`, Electrum `blockchain.transaction.broadcast` and
  Esplora `POST /tx` answered `bad-txns-inputs-missingorspent` for a tx with
  an unknown parent, but kept it as an orphan. If the parent arrived, the tx
  entered the mempool and was relayed as a peer's tx, not through isolated
  broadcast, and an unauthenticated client could fill the orphanage. It is
  now forgotten, as in Core (#2351).


- **The API call log no longer panics on non-ASCII params after an
  extended private key.** The redaction slice ended a fixed number of
  bytes past the key, and when that byte fell inside a multibyte UTF-8
  character the slice panicked. Every Electrum and JSON-RPC call runs this
  step, even with the API log off, so an Electrum client lost its
  connection and an RPC call returned HTTP 500 with the panic text. The
  slice now ends on a character boundary.


- **Concurrent net tests no longer split the decode budget.** Test fixtures
  acquire all decode permits in one request, preventing a deadlock that could
  stall compact-block, getdata, and ping-timeout tests.


- **Drained and invalid-compact pending headers now drop their parked no-base marks.**
  `drain_pending_once` now takes the peer follow state and clears both
  `pending_no_base` and `pending_no_base_kids` via `remove_pending_header`,
  and the `cmpctblock` invalid-header path does the same, instead of leaving
  stale per-session marks allocated until disconnect (#2140).


- **A notfound no longer holds a peer's tx request slot.** When a peer
  answers notfound for the last open request of a transaction, every
  announcement of it is dropped, as Core's `TxRequestTracker` does, so it
  stops counting against the peer's 5,000-announcement cap and a later
  announcement of the same transaction is requested again. A peer that
  answered notfound for many transactions it had announced could reach
  that cap and be disconnected on its next announcement.


- **A power cut early in a new datadir no longer leaves a store that never
  opens.** Creating the scripthash index now syncs each shard body's length
  after its alloc page, and creating `spent.ovf` syncs its header and
  directory entry. A datadir already cut in that window now opens: a shard
  body left at a bare header is set up empty again, and a `spent.ovf` whose
  header never reached disk is created again when no spend checkpoint has
  committed (open refuses with a plain message when one has). A bare shard
  under `scripthash.dirty` is still left to the automatic index rebuild.
  `RBITCOIN_SH_FORCE_REBUILD=1` now requests the rebuild before the store
  opens, so it recovers an index that no longer decodes (#2354).


- **IBD keeps a single-block isolation request made while an earlier one
  is being released.** When a confirmed tip reached the old request's last
  height, the release loaded the request and then cleared it. A rewind and
  a new multi-block reject between those two steps had its newer request
  cleared too, so confirm spent one more multi-block attempt before
  isolating again. The release now clears only the request it read (#2114).


- **Replace achownodes.xyz DNS seeds with achownodes.org.** Updated mainnet, testnet, and signet DNS seed domains to match Bitcoin Core (#2383).


- **serde is 1.0.230.** 1.0.229 is yanked, so `cargo deny` failed.


- **`sh_writebehind_syncs_tables_before_include_hwm` no longer fails on a
  loaded machine.** A queued scripthash job also syncs once a second has
  passed since the last `include_hwm` advance, and the test's query starts
  that second when it opens. When the three connects took longer than
  that, the burst synced twice and the test asserted once. The test now
  dates the last advance an hour ahead, so only the end of the burst
  syncs, which is what it checks.


- **A `spent.delta` commit older than `spend_durable` no longer leaves those spends unspent.** Open replays from the commit's sealed tip when the marker is ahead of it, and a checkpoint with no new spends records that tip on the commit. A disconnect lowers the newest ring tip with the chain and does not publish a generation per block. The next checkpoint drops committed spends above that tip. An empty checkpoint stays below a spend annotate that failed before it noted those spends. Notes already in the open map are sealed at the chain tip. Stop the node before copying a datadir.


- **A stop on a nearly full disk no longer leaves a node that will not
  start.** The `tx.head` snapshot is written to a temp file and renamed over
  the old one, so a full disk keeps the previous image instead of leaving a
  32-byte stub. A snapshot that fails after the store open rebuilt the
  open tail is now a warning: the rebuilt tail stays in memory and the
  node starts. A snapshot
  that fails at stop now fails the stop, so the node no longer logs
  `node: clean exit` and exits 0 (#2370).


- **A txid `inv` no longer reads the store on a Tokio worker.** The check
  whether an announced txid is already confirmed read the transaction table
  on the peer session task. An `inv` with a txid item is now classified as
  one job per message on the blocking pool, without a decode permit, and the
  store is read at the decision, so a tx that confirms meanwhile is not
  asked for. The relay and IBD gate is read once per message, so relay
  turning on mid-message cannot move the store reads back onto the worker.
  Announcement order, dedupe, relay and punishments are
  unchanged.


- **A corrupted stored header no longer wraps `chainwork`.** `getblock` and
  `getblockheader` on a side-branch block, and REST `/rest/headers`, added
  header work with an unchecked `+`. So did the chain-work prefix behind
  active-chain `chainwork`, the header-path ranking a reorg uses, the header
  walk, held-branch ranking, and the anti-DoS work threshold. A header record
  whose `bits` decode to a zero target carries all-ones work, so a release
  build used a wrapped sum and a debug build panicked. These sums now
  saturate to all-ones, as the side-branch walk already did. Work on the
  active chain above a fork whose total saturated is a store error instead
  of the difference of two capped totals. No valid header has a zero target,
  so intact stores and chain ranking are unaffected (#2371).

## [0.10.2] — 2026-12-07

### Highlights

- **serde_json is 1.0.157.** Parsing JSON `Value` from untrusted
  input on 1.0.154 can overflow the stack (RUSTSEC-2026-0650).
  Electrum, Esplora, and authenticated RPC parse that value. A few
  kilobytes is enough, and the line and body caps do not stop it. The
  process aborts. P2P does not parse JSON this way. RUSTSEC-2026-0649
  is the `RawValue`-from-`Map` skip; this tree does not use `RawValue`.
- **A P2P handshake is inside the per-peer message and byte rate window.**
  Decoy floods and frames before `verack` disconnect. A `version`
  `user_agent` longer than 256 bytes is rejected before the string is
  allocated, on inbound, outbound, feeler, and IBD handshakes. A later
  `version` on a live peer is ignored.
- **Relayed `addrv2` follows Bitcoin Core's size and age gates.** A
  message with more than 10 addresses is not relayed. A row is relayed
  only when its sanitized time is within the last 10 minutes. Larger
  messages and older rows still enter the address manager, up to that
  peer's token budget.
- **A large block `inv` or `getdata` no longer walks the header store on a network thread.**
  Frames over 64 entries decode on the blocking pool. A block `inv`
  probes at most 8 hashes that are not connected and not already
  pending, newest first, and stops at the first unknown block.
- **An empty `headers` reply no longer finishes initial block download by itself.**
  Unsolicited, stale, and expired-probe empty replies do not retire
  peers or count toward the end of headers. Electrum and Esplora stay
  unbound while tip work is below `--min-chain-work`, and bind during
  tip-follow once that floor and any `--sh-index` catch-up are met.
  `--startup-notify` can still run before those listeners bind.
- **A repeat orphan `inv` from a peer that already announced that orphan returns under one mempool read.**
  Parent requests and `notfound` skip hashes that peer is not waiting
  on, and stop once that peer's in-flight requests are done.
- **A compact block for a body this node already has returns before parked headers are scored.**
  A `getblocktxn` that times out does not ask again for a block another
  peer has connected. `getpeerinfo.inflight` drops that height when the
  partial ends.
- **Esplora bulk history deduplicates, caps, and pins one chain view.**
  `POST /addresses/txs`, `POST /scripthashes/txs`, and the `/summary`
  variants cap confirmed rows at 25 and mempool rows at 50 per page
  before they rebuild transactions. The tip headers match the rows.
  `GET /mempool/txids` and `GET /block-template` share pre-encoded
  bytes under a 64 MiB reply budget and answer 503 `reply budget
  exceeded` when that budget stays taken.
- **Hash-addressed block reads and `gettxout` stay on the block they started.**
  `getblock`, `getblockheader`, `getblockstats`, and the REST block,
  headers, and filter routes pin the header they resolved.
  `getblockstats` fails with `-1` `block changed during getblockstats`
  when that height changes. `gettxout` and REST `getutxos` sample one
  tip and mempool settlement up to 8 times, then fail with `-1` (HTTP
  503 on REST). A spend-annotation replay that sees the chain move
  returns an error and leaves the pending marker set.
- **After a reorg, mempool admission rechecks finality, BIP68, and coinbase maturity before commit.**
  A trusted-peer transaction that becomes non-final stays in the pool
  and stays out of templates until it is final. An Electrum session
  whose mempool announce channel lags resubscribes and pushes
  subscribed scripts and outpoints whose pool state changed.
  `testmempoolaccept` and `POST /txs/test` report
  `fees.effective-feerate` from the modified fee (`prioritisetransaction`
  included). `maxfeerate` still checks the base fee.

### Fixed


- **Gossiped `addrv2` relay now enforces Bitcoin Core's message-size and row-age gates.**
  `on_addrv2` now skips relay when an incoming message holds more than 10
  addresses and only forwards rows whose sanitized timestamp is strictly
  within the last 10 minutes (`now - 600`), matching Core `ProcessAddrs`.
  Larger messages and older or backdated rows still enter `AddrMan` up
  to the peer's token budget without fanning out to neighbors (#2061).


- **`getpeerinfo.inflight` drops a compact block's height when its
  `getblocktxn` request ends.** The height stayed listed after the partial
  expired, failed to fill, was invalid, or was answered by a full block or a
  complete compact block. It now leaves with the partial on every path (#2259).


- **A compact block for a body we already have returns before the peer's
  parked headers are scored.** The header was admitted and every parked
  leaf's path scored before the node looked for the body, so a peer that
  repeated such a `cmpctblock` made the node pay that each time. The node now
  returns as soon as the early rejects pass, as Core does once it has the
  data, and the announced header no longer takes a parked slot. Without that
  scoring it still releases this peer's asks for bodies it has. Once an asked
  or best header of the peer is parked, not yet connected, and reaches a
  header it has, it also releases asks whose header has an unknown parent or
  is neither parked nor stored.
- **A compact block that times out waiting for `blocktxn` no longer asks for a
  block that has connected.** The node sent a full-block `getdata` to that
  peer even when another peer's copy had already connected. `getpeerinfo` also
  stops listing that block in the peer's `inflight`.


- **Electrum sessions now reconcile scripthash and outpoint subscriptions after
  the mempool announce channel lags.** When more than 256 mempool accepts
  arrive while a session is busy, `handle_client` previously ignored
  `RecvError::Lagged` and missed unconfirmed payments, spends, and RBF
  replacements until a block touched them or the client resubscribed. On lag,
  the session now resubscribes at the current broadcast tail before reading the
  pool, pushes subscribed outpoints whose pool spender changed and subscribed
  scripthashes whose settled status changed, and retries either rescan on the
  session tick if a held pool, settle refusal, or failed blocking read
  interrupts it.


- **Esplora bulk history pins one chain view across every script.** `POST /addresses/txs`, `POST /scripthashes/txs`, and their `/summary` variants now pin a single `ChainView` across all requested scripts, confirmed transaction reconstruction, and mempool deduplication, and attach that view to the response so `X-Bitcoin-Chain-Tip` and `X-Bitcoin-Chain-Tip-Height` always match the returned rows. A tip extension mid-request no longer mixes rows from different heights under an earlier tip stamp, and a mid-request reorg retries cleanly or fails closed.


- **Mempool admission now re-validates locktime finality, BIP68 relative
  locks, and coinbase maturity against the current tip before commit.** A
  transaction whose off-lock script check overlaps a chain reorg is rejected
  if the new tip or a parent returning to the mempool makes it non-final,
  immature, or BIP68-locked; a trusted-peer transaction that becomes
  non-final in that window stays in the pool but is marked so block templates
  exclude it, and one that becomes final before commit clears the temporary
  fault.


- **Hash-addressed RPC, REST, and query reads no longer return a replacement
  block across a reorg.** `Query::reconstruct_block_by_hash`,
  `Query::reconstruct_block_at_height`, `Query::block_body_for_filter`,
  `getblockheader`, `getblockstats`, `/rest/block/<hash>.{bin,hex}`,
  `/rest/headers/<count>/<hash>.*`, and `/rest/blockfilter/basic/<hash>.*`
  pin reads to the resolved `header_fk` and verify hash and slot
  consistency across reads. `getblockheader` falls back to its off-chain
  header object if the block leaves the active chain mid-call;
  `/rest/block/<hash>.{bin,hex}` serves the requested hash from the
  archive or held bodies; `/rest/headers/` verifies the starting hash and
  chains every subsequent header by `prev_fk`; `/rest/blockfilter/` stays
  watermark-only and verifies the sealed filter row belongs to the
  requested hash; and `getblockstats` fails with `-1`
  `block changed during getblockstats` if the target height changes
  mid-call.

- **`testmempoolaccept` and `POST /txs/test` now compute `fees.effective-feerate` from the modified fee.** When a transaction has a `prioritisetransaction` fee delta, `effective-feerate` reflects the modified fee while `maxfeerate` continues to check the base fee, matching Bitcoin Core.


### Security


- **Esplora bulk history deduplicates and caps rows before transaction reconstruction.** `POST /addresses/txs`, `POST /scripthashes/txs`, and their `/summary` variants now deduplicate, sort newest-first, apply `?after_txid=`, and cap lightweight mempool (50 per page) and confirmed (25 per page) rows before reconstructing transactions or serializing JSON. A confirmed `after_txid` outside every requested script's mempool index skips the mempool scan entirely.


- **Esplora `/mempool/txids` and `/block-template` share pre-encoded bytes under a 64 MiB reply budget.** `GET /mempool/txids` previously copied every live entry via `list_live_meta`, built `Vec<String>` and `serde_json::Value`, and serialized a fresh `Vec<u8>` per request after dropping its store and listener permits, allowing concurrent slow readers across accepted connections to exhaust memory. `GET /mempool/txids` now encodes directly into one JSON byte buffer keyed by `mempool_sequence`, coalesces concurrent misses in singleflight, and shares the zero-copy `Bytes` buffer across hits. `GET /block-template` caches pre-encoded bytes the same way instead of re-encoding its cached `Value` on every hit. Both share a 64 MiB reply-byte budget held across 64 KiB write frames until every slice handed to hyper drops; idle cached snapshots unpin under budget pressure, and a miss whose share stays unavailable for 30 s returns **503** `reply budget exceeded` without allocating another snapshot.


- **P2P handshake reads now enforce the per-peer message and byte rate window.**
  `FrameRead::read_frame` forwards BIP324 decoys (and v1 bad-checksum drops)
  into the handshake `HandshakeRate` limiter, and `read_handshake_frame`
  charges every genuine frame across `read_peer_version`, `wait_peer_verack`,
  and `run_feeler_inner`. Decoy floods and pre-`VERACK` frame floods disconnect
  promptly; tracked inbound and outbound handshake sessions also record rate
  strikes or discouragement under the same threshold and exemption rules used
  after handshake, while sessionless feeler, IBD, and isolated-broadcast
  handshakes disconnect without recording an address penalty in `PeerHub`.


- **Unsolicited, stale, or single-peer empty `headers` no longer latch IBD completion.**
  The IBD reader drops unsolicited empty `headers` frames before async decode so
  they cannot consume a later `getheaders` ask, and the header walk ignores
  unsolicited, expired-probe, and stale-tip empty replies rather than retiring
  peers or counting them toward EOF. `on_empty_headers` requires every live
  taller peer (or every live peer when none is taller) to confirm empty in
  addition to the consecutive-empty streak (preserving the two-reply threshold
  for a sole live peer), and `ibd_caught_up` refuses to exit via `headers_done`
  while any unqueried live peer advertises a taller chain.
- **Electrum and Esplora stay unbound at startup and during tip-follow while tip work is below `--min-chain-work`.**
  Wallet listener bind checks now gate on `meets_minimum_chain_work` in addition
  to scripthash readiness (bind-time gate; once bound, listeners follow later
  tip changes normally). When a node enters tip-follow below the work floor,
  both listeners defer binding and bind automatically once subsequent blocks
  meet `--min-chain-work` (with `--sh-index` either on or off), and deferred
  wallet I2P `STREAM FORWARD` setup cancels cleanly on shutdown.


- **Block `inv` header-store lookups are bounded and run off the network threads.**
  A peer could send 50,000-entry block `inv` messages (~1.8 MiB) that decoded
  synchronously on Tokio workers and probed `header.head` on disk for every
  item. Large `inv` and `getdata` frames (>64 entries) now decode on the
  blocking pool, and block `inv` classification runs under the header-work
  permit with deduplicated newest-first probing capped at 8 non-connected,
  non-pending hashes per message (stopping at the first unknown block or
  skipping probes when the peer cannot trigger `getheaders` or an IBD
  challenge).


- **Repeated `inv` announcements for a parked orphan from an existing announcer
  return before cloning the transaction, scanning parents, hashing, or taking
  the mempool write lock.** `Orphanage::has_announcer_for` (matching Bitcoin
  Core's `TxOrphanage::HaveTxFromPeer`) short-circuits repeat `WTx`
  announcements under a single mempool read lock. Genuinely new announcers
  filter the orphan's unique input parents (`Orphanage::input_parents_of`,
  matching Core's `GetUniqueParents`) once per lock without cloning the
  transaction, and both `on_inv_wtxid` and `on_tx` parking record a peer as an
  announcer only when `ParentTracker` accepts all missing parent rows under
  `MAX_PARENT_ANN_PER_PEER` (`MaybeAddOrphanResolutionCandidate`).
- **Duplicate and non-inflight P2P `notfound` entries no longer lock and rescan
  `ParentTracker` per item.** `on_notfound` skips `parent_req` for block-only
  messages, batches transaction `notfound` hashes under one mutex acquisition,
  returns in O(1) when the peer has no in-flight requests, skips duplicate and
  non-inflight hashes via `inflight_exp_by_peer` without scanning `by_hash`
  slots, and stops advancing through the message as soon as the peer's last
  in-flight request completes.


- **`gettxout` and REST `/rest/getutxos` pin one tip view across reorgs and tip
  advances.** Both endpoints now resolve membership, confirmed spentness,
  creation height, the optional mempool overlay, and the reported `bestblock` /
  `chaintipHash` against one consistent tip and mempool settlement state,
  sampling up to 8 times before returning `-1` (HTTP `503` on REST) instead of
  reporting an orphaned output with `tip + 1` confirmations or mixing tips
  within a `getutxos` batch.


- **serde_json is 1.0.157.** 1.0.154 matches RUSTSEC-2026-0649
  (`RawValue` deserialized from a `Map` skips JSON validation) and
  RUSTSEC-2026-0650 (parsing `Value` from untrusted input can overflow
  the stack). `cargo deny` on master failed both.


- **P2P `version` `user_agent` length is capped at `MAX_SUBVERSION_LENGTH` (256 bytes).**
  Inbound `version` messages previously decoded `user_agent` up to the 4 MB
  P2P frame cap and retained the string in `LivePeer.subver` for the session
  lifetime, allowing persistent multi-hundred-MiB memory use across inbound
  connections. `FramedMessage::try_decode` now rejects any `version` whose
  wire `user_agent` compact-size exceeds `MAX_SUBVERSION_LENGTH` (256, shared
  with `rbitcoin-primitives` and matching Bitcoin Core's `LIMITED_STRING`
  reject) before `consensus_decode` allocates, disconnecting the peer during
  handshake across v2, `v1@`, outbound, feeler, and IBD sessions. Redundant
  `version` frames after the initial `version` are logged and ignored before
  decode (matching Bitcoin Core) so live peers are not disconnected, and
  `encode_v2_contents` applies the same outbound cap.

## [0.10.1] — 2026-12-03

### Highlights

- **A 0-fee transaction no longer replaces another 0-fee transaction.**
  Non-zero replace-by-fee-rate checks are unchanged. When a package
  child fails after its parent replaced a conflict, that conflict is
  put back with the trust mark it had, and the pool does not still say
  the failed parent replaced it. Its relay and scripthash rows match
  the pool. The published fee floor includes that restored conflict.
  This has been wrong since 0.8.0. 0.10.1 is the fix. There is no 0.9
  patch.
- **An unsolicited `blocktxn` is not stored for compact reconstruction.**
  A `blocktxn` is the transactions a peer sends to finish a compact
  block. One this node did not ask for is not kept. The extra-compact
  pool is the side list of recent bodies used to fill a compact block.
  It keeps at most 100 bodies and at most 4,000,000 bytes of BIP144
  length (`Transaction::total_size`), so witness bytes count. A body
  larger than that byte cap is ignored and does not drop what is
  already held. The oldest bodies are dropped when the next body would
  pass either cap. This has been wrong since 0.10.0.
- **Unknown compact `getdata` no longer holds the block-decode permit.**
  Sixteen unknown hashes in one message score the peer once, and the
  rest of that message is dropped. A known header that is not relayed
  is not a miss. Full-block and `getblocktxn` reconstruction take that
  permit only when a body will be read, and `getblocktxn` decides the
  depth before it copies the requested transactions. An empty `getdata`
  does not take a place in the serve queue. This has been wrong since
  0.10.0.
- **An IBD light frame is charged once to that peer's rate window.**
  A frame that does not fit is dropped instead of decoded. One `addr`
  or `addrv2` message delivers at most 1,000 addresses. This has been
  wrong since 0.9.0. 0.10.1 is the fix. There is no 0.9 patch.
- **A crash during a block append no longer leaves a datadir that refuses to open.**
  An append's length could reach the disk before its rows after power
  loss, a kernel crash, or a VM reset. Open then read `create.loc.ovf`,
  `seqsigwit.loc.ovf`, or `input.off` rows above the named creates and
  refused on every start. Open now cuts those rows without serving
  them, and it stores and syncs the shorter Class A lengths before the
  next append. Copy the datadir before you upgrade. A lost synced
  overflow row below the named creates still refuses when rows past it
  survive.
- **`waitfornewblock` reads Core's `current_tip` (position 1, or by name).**
  The wait compares the tip against the hash the caller last saw, so a
  block that arrived between two calls ends the wait at once instead of
  sleeping a whole timeout and being reported with the next block. The
  named argument was refused as unknown (`-8`) and the positional one
  was accepted and ignored.
- **A source build no longer fetches yanked `pin-project-lite` 0.2.17.**
  crates.io no longer serves 0.2.17 or 0.2.18. The lock now uses
  0.2.19, so `cargo deny` and a locked fetch succeed.

Thanks to tcp-raw (https://github.com/tcp-raw) for the December 2026 review of mempool replacement, compact-block relay, block serving, and IBD peer handling.



### Changed


- **Open syncs the Class A lengths it cuts.** After a crash, open cuts each
  Class A file back to the creates a durable record names. It now stores and
  syncs those shorter lengths before the first append, so that append writes
  past the durable end like any other. An open that writes no length syncs
  nothing extra.


### Fixed


- **An unsolicited `blocktxn` is not stored for compact reconstruction.** The extra-compact pool keeps at most 100 bodies, and at most 4,000,000 bytes of BIP144 length (`Transaction::total_size`), so witness bytes count. A body larger than that byte cap is ignored and does not drop what is already held. The oldest bodies are dropped when the next body would pass either cap.


- **Unknown compact `getdata` no longer holds the block-decode permit.** Sixteen unknown hashes in one message score the peer once and the rest of that message is dropped. A known header that is not relayed is not a miss. Full-block and `getblocktxn` reconstruction take that permit only when a body will be read, and `getblocktxn` decides the depth before it copies the requested transactions. An empty `getdata` does not take a place in the serve queue.


- **An IBD light frame is charged once to that peer's rate window.** A frame that does not fit is dropped instead of decoded. One `addr` or `addrv2` message delivers at most 1,000 addresses.


- **A crash during a block append no longer leaves a datadir that refuses to
  open.** An append's length could reach the disk before its rows after power
  loss, a kernel crash, or a VM reset. Open then read `create.loc.ovf`,
  `seqsigwit.loc.ovf`, or `input.off` rows above the named creates and
  refused on every start. Open now cuts those rows without serving them. A
  lost synced overflow row below the named creates still refuses when rows
  past it survive. (#2251)


- **`waitfornewblock` reads Core's `current_tip` (position 1, or by name).**
  The wait compares the tip against the hash the caller last saw, so a block
  that arrived between two calls ends the wait at once instead of sleeping a
  whole timeout and being reported with the next block. The named argument was
  refused as unknown (`-8`) and the positional one was accepted and ignored.


- **A 0-fee transaction no longer replaces another 0-fee transaction.** Non-zero replace-by-fee-rate checks are unchanged. When a package child fails after its parent replaced a conflict, that conflict is put back with the trust mark it had, and the pool does not still say the failed parent replaced it. Its relay and scripthash rows match the pool. The published fee floor includes that restored conflict.

## [0.10.0] — 2026-11-29

### Highlights

- **Opening a 0.9 data directory rewrites it, and 0.9 will not open it afterwards.**
  The on-disk format is the schema. Open takes a 0.7, 0.8, or 0.9
  directory and rewrites it to schema 31. It adopts the spend log in
  place, as a spend delta: a side log of spends, so a torn write cannot
  drop a spend that already committed. There is no full reindex. A 0.9.2
  binary then refuses the directory. A directory from 0.6 or earlier is
  refused. `{datadir}/peers` is the address book. It is saved with an
  `rbitcoin-peers-v3` header. v1 and v2 files still load. A 0.9 binary
  does not understand that header, starts with an empty book, and its
  next save replaces the file. Copy `peers` before you roll the binary
  back.
- **Silent payments now follow the Frigate spec, so Sparrow can restore a wallet.**
  A silent payment does not put the recipient's address on the chain.
  Frigate is how a wallet asks a node to scan for those payments. A
  Unix-time `start` is turned into a block height. The scan starts where
  the client asked, not at the last 256 blocks, runs in the background,
  and sends `progress` as it goes. `"FROM-TO"` ranges work. One
  connection may subscribe to 16 addresses (`--electrum-max-sp-subs`).
  The node runs at most 32 of these scans at once.
- **`rbitcoin-cli` now takes the flags Core's client already has.**
  The new ones are `--named`, `--stdin`, `--rpcwait`, and `--getinfo`.
  Every option also accepts a single dash, so `-rpcwait` and `-stdin`
  work. A TCP call waits 900 seconds by default, up from 30.
  `--rpcclienttimeout 0` means no limit. `--rpc-client-version` sets the
  number `getnetworkinfo` reports as `version`. The default stays
  190000. Bark's captaind needs 310000. The `logging` RPC turns debug
  categories on and off without a restart.
- **Esplora can summarize a block, and say why a transaction left the mempool.**
  These two routes extend Blockstream's Esplora protocol. Their shapes
  are in our OpenAPI spec, `docs/esplora-openapi.yaml`. They were added
  mostly so rbitcoin.space can use them. `GET /block/:hash/txs/summary`
  returns one `[txid, fee, weight, value]` row per transaction, taken
  from stored stats, so it still answers on a `--prune-seqsigwit` node.
  `GET /mempool/removed` lists recent removals in Bitcoin Core's own
  words. On the unix socket, a local caller can go past the public page
  cap: `/internal/address/…` and `/internal/scripthash/…` return the
  totals, and their history routes stream every confirmed transaction.
- **The node can learn its public address from peers, and it dials a saved book before DNS.**
  `--discover-from-peers` is off by default. With no `--external-ip`, it
  announces the clearnet address outbound peers say they reached. It
  never does this over Tor, I2P, CJDNS, or `--proxy`. On restart, a saved
  peers book is dialed before the DNS seeds. The node waits 11 seconds,
  or 5 minutes when the book has 1,000 or more rows, and asks the seeds
  only if fewer than two outbound full-relay peers are up. An empty book
  still asks at once.
- **A loopback wallet grant stops applying when onion or I2P forwarding shares that listener.**
  A loopback grant is a permission such as
  `noban,relay,download@127.0.0.1` for connections from your own machine.
  It stops applying with `--listen-onion` and no `=onion` bind, with
  `--i2p-accept-incoming`, or with an onion `--external-ip` and no marked
  listener. 0.9.2 did apply it. `--net-permission-bind` on that port
  keeps the grant, and also gives it to every inbound peer on that
  socket, including a forwarded onion or I2P peer. Put the wallet grant
  on a listener the forwarder does not use. Startup warns.
- **A quiet Electrum client stays connected for 10 minutes.**
  A client that subscribed and then sat still was cut off after 2
  minutes and missed the pushes sent before it came back. The idle time
  is now 600 seconds, ElectrumX's default. `--electrum-idle-timeout`
  sets it from 1 second to 86400 seconds. A client that stops reading
  still times out at 120 seconds.
- **Version 3 transactions relay, and local indexers get a plaintext listener.**
  RPC accepts `nVersion` 3. A version-3 transaction follows BIP 431: one
  unconfirmed parent and one unconfirmed child. A 0-fee parent may carry
  one 0-value anchor, and the child must spend it, so Bark's exit
  packages relay. The public listener speaks encrypted v2. A separate
  bind, `--net-permission-bind v1,noban@127.0.0.1:8335`, speaks the older
  plaintext v1 to NBXplorer, bitcoinj, and Neutrino. It needs its own
  private port, is not advertised, and stays up when `--listen=0`. Every
  other listener stays v2. `--network testnet5` is BIP 95, and BIP 54
  applies there from block 1. Other networks are unchanged. Testnet5 has
  no seeds, so name a peer with `--connect`. Regtest can move difficulty
  the way mainnet does, with `--regtest-block-time` and
  `--regtest-retarget-interval`.
- **A power cut no longer leaves the tip pointing at transactions that never reached disk.**
  The tip is the record of the latest block. It is written only after
  every archive file that block names has been synced to disk. On the
  next start, the node keeps the transactions a durable record names and
  downloads the rest again. On Linux, a full disk fails when the file is
  grown, not halfway through a later write. A first start that is killed
  before any chain data exists is replaced on the next start.
- **One measured mainnet catch-up finished in about eight hours.**
  This is one run, not a promise. A ThinkPad X1 Carbon Gen 13 (Core
  Ultra 7 258V, 32 GiB, Crucial T500 2 TB), with the scripthash index
  on, reached height 978,065 in 7 hours 44 minutes and left initial sync
  in 8 hours 11 minutes. The master tip is published nightly as `nightly`
  and `nightly-YYYYMMDD`, for `linux/amd64` and `linux/arm64`. This
  release's image is `ghcr.io/rbitcoin-org/rbitcoin:0.10.0`, with no
  leading `v`.

Thanks to @MrHodl for reviews, advisories, and contributions throughout this release, including the 2026-11-10 review of the compact-filter send budget, pong accounting, IBD stall progress, and header.adopt writes (findings 109–113 in docs/external_findings/). Thanks to Nitesh Balusu for the 2026-11-14 report and fix of a reconnected block losing the outputs it spent inside itself (finding 116). Thanks to @evoskuil for the discussion about data safety that pushed us to go the extra mile on improving data safety in rbitcoin. Thanks to the Internet Privacy Foundation for the donation of Claude tokens.


### Changed

- **Workspace version 0.10.0.** `v0.10.x` is the patch branch.
  The previous published release is 0.9.2 on `v0.9.x`.


- **Includes everything in 0.9.1 and 0.9.2.** Upgrading from 0.9.0, read
  those sections too: they turn Electrum and Esplora onion and I2P
  publishing into opt-in switches, add the `{datadir}/network` marker, and
  ask a datadir that connected the bad same-block re-spend to re-sync.
- **Store schema 30: spends are recorded in a spend delta.** Every spend
  is a note under `store/spent.delta/`, checkpointed every 10 minutes or
  at 2,000,000 open notes and folded into `spent.body` in the background,
  so a torn write can no longer lose a committed spend. Opening a 0.9.x
  datadir (schema 26 or 27) upgrades it in place with no reindex: open
  reads `spent.body` once and adopts it as the first delta generation.
  **A 0.9.x binary will not open the datadir afterwards.** Each checkpoint
  logs `store: spend delta …`, and `ibd: perf_full` gains
  `spend_room_wait_ms`. After 60 failed checkpoints in a row confirm stops
  waiting at the open-note cap and returns a store error instead of
  stalling.
- **An unknown conf key is a startup error.** A misspelled key used to be
  warned about and ignored, so a typo in a privacy or security setting
  failed open. The error names the file, line, and key.
- **A held P2P port fails startup with Core's bind error** (`Unable to bind
  to <addr> on this computer. rbitcoin is probably already running.`).
  Every listener on Windows sets `SO_EXCLUSIVEADDRUSE`, as in Core.
- **A restart with a known peers book dials it before the DNS seeds.** As
  in Core, the node waits 11 s (5 min with 1,000 or more rows) and asks the
  seeds only if fewer than two outbound full-relay peers are up. An empty
  book still asks at once. Start skips the fixed-seed table when the book
  already covers every reachable net.
- **A private broadcast is retried if it does not come back.** If no
  normal peer echoes the transaction, it is sent privately again to two
  peers every 2 to 3.5 minutes, up to 1,000 rounds, until it confirms.
- **Electrum and Stratum v2 connect and disconnect lines log at DEBUG,**
  so a reconnecting client cannot fill the log. Their max-connection
  refusals stay WARN. The RPC max-connections, self-connection, and
  header-reject lines are each logged at most once a second per thread.
- **Some IBD diagnostic lines are gone:** the "download gate closed" and
  15-second "tip stall" warnings, the slow confirm-write phase breakdown,
  and the rehydrate summaries.
- **The SV2 template provider uses the November 2026 Stratum crates.** Wire
  bytes are unchanged. A `SubmitSolution` time-window log line now says
  `ntime`. The AES-GCM crates leave the build.
- **IBD uses less memory and CPU.** At a ~962k tip, the confirmed-hash set
  (~66 MiB), the peer readers' header map (41–82 MiB), and most of the
  resume header index (~210 MiB → ~48 MiB) are gone, and each block's raw
  bytes are dropped as soon as they are decoded (25–60 MB per lookup
  wave). The body queue, in-flight tracking, and spend reads were reworked
  so a status tick, rewind, or stuck-gate check no longer scans every
  queued row. Removing a mempool transaction no longer rescans every
  accept time. Announcing a new tip reads parents from stored headers, not
  rebuilt blocks.
- **The open `tx.head` segment lives in memory.** It is written once at
  clean shutdown. After a crash, open rebuilds only that tail from
  `txid.body` instead of the whole index.
- **Core's tests run from Bitcoin Core master `e211dd01`**, after v32.1:
  `script_tests` 1280/1280, `tx_valid` 122/122, `tx_invalid` 97/97, plus
  the new functional checks. Release binaries are still compared against
  v32.1. The functional harness keeps Core's message text and counts in
  its shim and log map, so the node changes only where a peer would miss
  a block or transaction or a documented RPC code would differ.
- **Docs follow the code.** The Core, Fulcrum, Hornet, satd, and BLVM
  comparison pages, the Hornet rule cross-reference (35-rule spec), and the
  living operator docs were brought up to date.
- **Tests and CI.** The test guide names four layers; peer and RPC tests
  wait on conditions instead of sleeps; the default suite is faster.
  Nightly mutants found gaps that were closed with journeys or by deleting
  unobservable compares. Fixed-width store reads go through one typed
  helper, so an out-of-range window does not compile. A dozen flaky or
  macOS-only test failures were fixed.
- **Confirm queues measure a batch's wire size once.** The load, script,
  and write queue accounting each walked every transaction of every block
  in a batch (`Block::total_size`) to log its wire bytes, about four walks
  per batch. Load now measures it once and the batch carries it.
- **Sealed `tx.head` probes keep their MPHF page buffers.** Each probe of
  a sealed segment's FdOnly `g` allocated and zeroed a pool of up to 128
  page buffers (512 KiB), then zeroed each buffer again before its read.
  The resolve thread now keeps the pool between waves, and a page buffer is
  not zeroed before the read that fills it (a short read already re-reads
  the whole page).
- **A spend delta checkpoint reads merge records in one completion-session batch.**
  The merge used to `pread` each span on its own. A mainnet checkpoint
  does that for every sealed page that already has a record, on the order
  of a few hundred thousand reads, and confirm waits out the whole
  checkpoint. Those spans now go out together, at ring depth 128, into
  the one buffer the merge already sizes. Records that touch in a segment
  still share one span, so the gap between them is not read. `merge_reads`
  still counts spans. `RBITCOIN_IO=pread`, and a ring that will not open,
  keep the libc pread bulk fallback.
- **Confirm reads spend-delta records in one completion-session batch.**
  A lookup that missed the open notes used to `pread` each page's record
  on its own. Those records now go out together, at ring depth 128, on
  the same session as the `spent.body` peeks. Records that touch in a
  segment share one span. `RBITCOIN_IO=pread`, and a ring that will not
  open, keep the libc pread bulk fallback. A folded page with no record
  is still not read from the delta, and a RAM note is still not read.
- **A doc comment left on the wrong item fails `qc`.** Inserting an item
  between a `///` block or an attribute and its item, or deleting an item
  and keeping its block, moves that block onto another item with no
  warning. `./scripts/doc-attach.sh` compares a pull request with its base
  and fails on both. Three such blocks on master are back on their items,
  one of them a `#[doc(hidden)]` that had moved from a public function to a
  private one.
- `--external-ip` and `external_ip=` accept explicit public P2P ports for IPv4, bracketed IPv6, and Tor v3 onion addresses.
- Append `=onion` to a P2P listen address to dedicate it to Tor forwarding and keep source-IP permission rules on ordinary listeners.
- **Inbound loopback loses source-IP grants when onion or I2P forwarding is on.** That is `--listen-onion` with no `=onion` bind, `--i2p-accept-incoming`, or an onion `--external-ip` with no marked listener. A local wallet under `noban,relay,download@127.0.0.1` loses those grants; v0.9.2 applied them. A `--net-permission-bind` on that port keeps them, and it applies them to every inbound peer on that listener, including a forwarded onion or I2P peer. Put the wallet grant on a listener the forwarder does not use. An onion `--external-ip` with no marked listener also withholds self-announcements from inbound loopback. `--listen-onion` alone, or `--i2p-accept-incoming` alone, still announces that overlay address.
- **Confirm load chooses each parent's plan pin in one pass.** It walked
  the batch's parents three times (batch pins, in-flight creates, recent
  stamped pins), checking a growing map each time. One pass now takes the
  first source that holds the parent, into a map sized for the batch.
  `ibd: perf_full` drops `load_pin_recent_outs_ms`, the third walk's wall,
  which `load_thin_fill_ms` already covers.
- **Block filters are built without copying every script.** The BIP158
  encoder took rust-bitcoin's `GcsFilterWriter`, which copies each output
  and spent script into an ordered set. It now hashes borrowed scripts,
  sorts them by hash, and drops exact duplicates; the filter bytes are the
  same. The live filter job also stopped cloning every transaction's
  cached prevouts before encoding, and reads the block's txids from the
  batch instead of hashing each transaction again for in-block spends.
- **Integer-keyed maps no longer compare every slot on a probe.** The
  identity hasher behind `U64Map`, `U64Set`, `FkMap`, `FkSet`, and
  `U32Map` returned the raw key. hashbrown filters a probe group by a tag
  from the top 7 bits of the hash, and every fk, height, and offset is far
  below 2^57, so all entries shared one tag and each probe compared every
  full slot in its group. The hash now keeps the key in the low 57 bits, so
  buckets and locality are unchanged, and puts a multiplied tag in the top
  7. These maps sit on every confirm thread (pins, stamp, structural spend
  checks).
  The structural spend check's set of `spent.body` slot offsets (8 bytes
  apart) now uses the spend-delta's stride hasher, which spreads those
  keys over every bucket instead of one in eight.
- **Each `header.head` overflow generation is twice the one before it.** A
  header lookup probes every generation, and equal-size generations made it
  linear in the header count past the first: 10,000 headers on the 64-slot
  test scale were 179 files per lookup. They are now 8. Older stores with
  equal-size generations open as before; no schema bump.
- **Archive planning finds a spend's block by binary search.** For every
  input of a batch, the plan checked whether its parent sits in the same
  block by scanning the batch's per-block ranges from the start. The
  ranges are in height order, so it now searches them.
- **An anchor ask reads the ordered queue only when it can matter.**
  `unproved_anchor` read every ordered hash once per checkpoint, so a long
  queue with several look-ahead checkpoints rescanned it on each
  `send_getheaders`. It now reads the queue only when a checkpoint sits at
  or above the queue front, from the back, and stops at the first hash that
  reaches the lowest such checkpoint.
- **Merged body peeks reuse one bounce buffer.** A merged page-span read
  allocated and zeroed a fresh buffer on every wave. Each wave now carves
  its merged spans from one per-thread buffer kept up to 1 MiB; a wave that
  needs more gets a buffer of its own and the kept one stays.
- **IBD's work-path maps hash block hashes in a few operations.** The
  in-flight, ordered, height, parent, known-header, header-fk, and body
  presence maps used std's SipHash over every 32-byte block hash. The
  per-second hygiene sweep visits every slot of the download window with
  two or three of those lookups, and assign does the same per request.
  They now fold the hash's four words with a rotate and a multiply.
- **IBD logs less and says more.** A spend checkpoint now writes one compact
  INFO summary; its detailed timing is DEBUG (category `store`). Repeated
  checkpoint failures warn once a minute, with one recovery line.
- **`ibd: perf` is split by cadence.** The 5s line (category `ibd`) is a
  compact headline: pace, queues, stage totals, the spend window, and RSS. The
  full `ibd: perf_full` object is written every 30s or on a slow phase.
  `ibd: perf_full` gains a nested `spend` object with the checkpoint count,
  worst wall time, and `spend_notes_ram`.
- **The 5s RSS path no longer reads `smaps_rollup`.** `rss_kb` and the
  `RssAnon` / `RssFile` split stay fresh from `/proc/self/status`; the
  `smaps_rollup` fallback (and `Locked`) is on the 30s deep read.
- **A slow confirm phase warns on entry, once a minute, and on recovery**
  instead of every 5s.
- **Dropped duplicate `ibd: perf` keys:** the six `stamp_batch_*` child
  timers (use `arch_prep_*`), `plan_blks` / `plan_ms` / `plan_collect_ms` /
  `plan_head_ms` / `plan_cold_io_ms` (use the `lookup_*` names, including the
  new `lookup_blocks` / `lookup_ms` / `lookup_collect_ms` / `lookup_head_ms` /
  `lookup_cold_io_ms`), the duplicate `arch_prep_probe_ms` /
  `arch_prep_idx_ms` / `arch_prep_body_txid_ms`, the `_ns` twins of the
  `_ms` stage timers, `wf_body_store` / `wf_store_body_ms`,
  `rss_locked_kb`, the cumulative `uring_recover_n` /
  `uring_slow_drain`, and the duplicate age histogram
  (`arch_prep_age_hit_compact` plus `cdf7/15/31`; keep `cdf0`, `cdf3`, and
  `age_hit_n`). The full key list is `SAMPLE_FIELDS`.
- **IBD lookup no longer reads parents that are still in the confirm pipeline.** A lookup wave left out of its `tx.head` read only the transactions created in the same wave. A parent created by an earlier wave whose block was not yet connected was read, missed in every sealed `tx.head` segment, and then bound by load from in-flight anyway. Lookup now keeps the txids of the blocks it has decoded above its last drain+fence snapshot and leaves those parents out too. In a control sync, 30% to 50% of the txids lookup read between heights 400,000 and 850,000 were such parents. The set is one fixed table of 8 MiB: 2^20 slots, each a 40-bit tag of a txid hashed under a random per-process key and the height that created it. A slot is reused once its height has drained, a full bucket gives up its oldest create, whose spends are then read from `tx.head`, and every re-arm zeroes the table. The set binds nothing: load binds these parents from in-flight as before. Two txids with one tag in one bucket answer as one, so the set can hide a parent that is already on disk. Load then reads that one parent from `tx.head`, binds it, and logs a warning with the block hash, the height, and the parent txid. The table's heap counts toward the 1 GiB accounted heap the in-flight pin window is sized against. `ibd: perf_full` gains `lookup_undrained_skip` and `conf_pipe.undrained_bytes`. In 20-minute runs at heights 861,000 to 902,000 on a build where the write thread was no longer the limit, such parents were 12% of the txids lookup read, and leaving them out took the lookup thread's work from 25.1 ms to 21.8–23.0 ms per block. Those runs kept the set as one hash set with per-height txid lists; the table has not been timed on a node.
- **Confirm parent pins no longer pay a per-thread walk.** Each pin half
  (outs, layout) was an `ArcSwap` after its first publish. In `arc-swap` a
  store and a drop each visit every thread that has used the crate, so the
  IBD write thread paid that walk for every parent pin it filled and freed.
  A half is now one `Arc` behind a mutex. A publish and a pin drop cost the
  same at any thread count, and a pin keeps one snapshot per half instead of
  the first one plus the current one.
- **`create.loc` window decodes no longer start over at an overflow
  slot.** The 8-slot fast decode stopped at the first slot that needs an
  overflow row, and the scalar decode then redid the whole window. Now
  only that 8-slot chunk takes the scalar decode, and the fast decode goes
  on after it.
- **A `/metrics` scrape no longer walks the process page tables.**
  `process_resident_memory_bytes` read `/proc/self/smaps_rollup`, which
  the kernel builds by walking every mapped page, to report the resident
  size `/proc/self/status` already gives. It now reads `status` only.
- **The nightly image guard is a tested script.** The check that keeps
  `docker-publish` from moving `nightly` back to an older commit moved out
  of `release.yml` into `scripts/nightly-guard.sh`, with a self-test in
  `qc` that replays each way it broke before. No behavior change.
- **The overlay runner builds the node before it starts the meshes.** A
  broken build fails in seconds instead of after three minutes of daemons,
  and the TUN a journey binds no longer sits idle through the build.
- **`ibd: perf_full` shows what page-grouped body reads copy and drop.**
  `load_cold_range_read_kb` is what the confirm load's `txout.body` preads
  asked for (a merged group reads its whole page span, holes included);
  `load_cold_range_kept_kb` is what reached the parent jobs. The gap is the
  hole the grouping copied, the number a change to the merge limits needs.
  The write thread's `spent.body` slot peeks report the same pair as
  `meta_read_kb` / `meta_kept_kb`.
- **Merged spend-slot reads reuse the thread's kept buffer.** The write
  thread's `spent.body` peeks allocated and zeroed a fresh buffer for every
  merged group. They now read into the same per-thread bounce pool as the
  body peeks.
- **Confirm load borrows a pinned parent's output when scripts are not
  run.** Below the assumevalid milestone each spend of a batch-pinned parent
  took the pin's lock, cloned its outputs `Arc` twice, and looked the output
  up twice, then dropped the handle because no script job needed it. It now
  reads value and script under the batch's last-used outputs `Arc`. Script
  jobs still take their own handle.
- **`tx.head` insert overlaps confirm again.** `ibd-confirm-head` runs that insert beside structural work and Class C. `--datadir-hdd` still starts it after annotate. The insert stays outside the spindle hold.
- **Txid resolve walks sealed `tx.head` segments at the cost of the keys
  still open.** Each sealed segment allocated a candidate list per key of
  the whole wave (up to 256k) and made several passes over all of them,
  even when a handful were still unresolved. The walk now carries the
  unresolved key indices, a segment returns candidates only for keys that
  have some, and identity reads walk only those keys. The pick, fence, and
  fallback rules are unchanged.
- **A spend delta checkpoint merges into two buffers, not a map per
  page.** The merge read each touched page's committed record into its own
  copy, built a B-tree of its slots, laid the sealed notes over it, and
  encoded a new record per page: about seven allocations a page, and a
  mainnet checkpoint touches about 180,000 pages every 20 seconds in IBD.
  It now reads the committed records into one buffer sized from the
  directory and writes the merged records straight into one more, which
  the segment append writes from. Records that reclaim carries go into a
  buffer of their own, so they never regrow the merge's. Records are byte
  for byte what they
  were, and a committed record whose slots are out of order still refuses
  the merge. On a mainnet IBD, anonymous RSS stayed about 220 MiB higher
  for several seconds after each checkpoint while mimalloc held the freed
  memory; how much of that this removes needs the next IBD to tell.
- **Spend delta fold rounds reuse their buffers.** A checkpoint composes
  every folded page into one page buffer and every round into one `fold`
  buffer, emptied but kept after each round's copy. It used to allocate a
  4 KiB image per folded page and regrow the round's `fold` buffer (up to
  16 MiB) from empty every 4,096 pages: about 12.5 KiB asked of the
  allocator per folded page, now about 0.7 KiB. Peak RSS is unchanged:
  mimalloc already reused those blocks on the same thread.
- **The spend delta's in-RAM notes take about 100 MiB at the cap in IBD,
  peaking near 170 MiB while a checkpoint sorts, instead of several
  hundred, and a few hundred KiB at the tip.** Open
  notes were a SipHash map of pages, each holding a B-tree of its slots:
  about 34 bytes a note plus about 100 bytes a touched page. Open notes are
  now one hash map keyed by slot index, and a checkpoint sorts the notes it
  seals into a slot-ordered array of 16 bytes a note with a small
  key-range directory, read and merged in page order. Each checkpoint
  allocates the next window's map before the freeze, sized from the window
  it closes: after a window at the 2,000,000-note cap, a map of about
  68 MiB that holds the cap and a full write phase past it without
  regrowing. The freeze under the confirm exclusion swaps maps, and after
  a disconnect also copies the notes to judge them; the sort runs after
  it. The `store: spend delta` open and checkpoint lines gain
  `notes_ram=`, the RAM the notes allocate after the commit.
- **The confirm write thread reads a parent's spent range without a lock.**
  The spent-slot position of every spend was read through the pin's layout
  snapshot: a mutex and an `Arc` clone per spend, twice per spend per batch.
  Setting it cloned the whole layout, spender rels included. A create's
  spent range is fixed at its append, so the pin now holds it in a
  write-once cell beside the layout.
- **Library tests are out of production `src/` again.** The inline
  `#[cfg(test)]`
  modules that returned after the suite move now live in each production
  crate's `tests/suite` target, where the default `cargo test` runs them.
  Tests that only reached a private helper were dropped; the public journey
  already covered that line. `./scripts/src-test-modules.sh` fails `qc`
  when `#[cfg(...test...)]` returns to a production `src/` file;
  `rbitcoin-bench` is the exempt benchmark crate.
- **Store locator, spill, and durable-sidecar code has one implementation
  each.** `create.loc` and `seqsigwit.loc` share their append bookkeeping;
  the keys and postings spill directories share one protocol; and the RPC
  request envelope is parsed and answered once for both entry points.
- **Durable store sidecars fsync the parent directory.** Cold-progress,
  inclusion-HWM, phase-mark, and scripthash-occupancy writes now use the
  store's shared temp+rename helper instead of a private copy, so a renamed
  sidecar survives a power loss like the rest of the store.
- **Two equal-work tip siblings are scripted together.** A body already held
  for the same parent now runs its script wave beside the preferred block's,
  with each wave capped at half the worker pool while the other still claims.
  The first candidate whose strict scripts and write succeed is the tip; the
  other is parked. An invalid first block no longer delays a valid sibling for
  a full script wave.
- **A fully held, strictly heavier branch is connected before an expensive
  tip child** instead of after it.
- **A `tx.head` snapshot the store will not trust is not loaded.** At
  open, the footer generation and layout of the open tail snapshot are
  checked before its slots are allocated. A snapshot whose writer died
  before the footer commit no longer costs a zeroed table (128 MiB on
  mainnet) and a full read before it is dropped. A trusted snapshot is read
  straight into the table without zero-filling it first (#1717).
- **`tx.head` insert stores one slot.** A batch hops the live table and
  writes the empty slot. It does not copy the probe page.
- **Single confirmed-transaction lookups skip older index segments.** Once a
  transaction ID matches a row on the active chain, the lookup skips the
  remaining segments.
- **A `pub` item nothing names fails `qc`.** rustc does not report a dead
  `pub` item in a library crate, so the last caller could go and leave it
  behind. `./scripts/unused-pub.sh` now fails on a plain `pub` item in
  `src/` that no production file, test, or fuzz target names. Every such
  item on master is deleted, with the store's write-backend selector that
  no write path read and a directory-sync fault hook nothing could arm.
- **Script and witness XOR runs without a multiply per byte.** Every
  stored script and witness byte is XORed with a keystream whose mix byte
  came from a 64-bit multiply of its offset. Consecutive offsets differ by
  one, so the walk now adds the constant instead; the bytes are the same.
- **Mempool admission resolves a confirmed parent once per read and looks it
  up again if a block connects or disconnects during that read.**


- **A failed append refuses later writes to its files until reopen.** When
  a group of appends fails, a length may already be durable, so every file
  in that group refuses writes until the store reopens; reads continue and
  a flush may still republish the RAM length.


- **Class A keeps no page images.** Under the 512-byte sector rule an
  append leaves the sectors it shares with committed rows unchanged, and
  open keeps only the creates a durable `header_txs` range or
  `class_a.synced` names. A barrier now syncs the stems and writes no
  `tear_guard/` image. A leftover `tear_guard/` or `{stem}.kept` from a
  master build that imaged pages is written back to the stems, synced,
  and removed on open. The choice of what to write back is saved first,
  so an open after a failed write or sync finishes it. One that does not
  decode stops open as corrupt and stays on disk.


- **Class C flushes publish a forward page-guard mark.** `confirmed[]`,
  `header_txs` first+count, and `strong_tx` share `store/guard/class_c`.
  Open copies every named 4 KiB image onto its page before any read of
  those files, then removes the mark. A crash between the two
  `header_txs` columns cannot leave the pair split. Marks publish only
  after store `meta` is 31. A table fixture with no `meta` still arms.
  Creating `store/guard/` syncs the store directory. A `header_txs` pair
  whose two column lengths straddle the in-RAM cap refuses to open, since
  only a both-fd pair writes under one mark. Open refuses a leftover
  `confirmed.body.ahead`, `header_txs_first.body.ahead`, or
  `header_txs_count.body.ahead`. Scripthash `ingest.ahead` still replays.


- **Coverage LCOV floor 92%:** production `LH*100 >= LF*92` (was 91%).
  Master measured 92.91% at `883bc9047`.


- **Electrum closes a quiet connection after 600 seconds, not 120, and
  `--electrum-idle-timeout SECS` sets it.** Since one idle window began
  counting from the last request rather than restarting on every push, a
  wallet that subscribed and waited, or pinged less often than every two
  minutes (Electrum's header-only interfaces, BDK's rust-electrum-client),
  was closed and missed the pushes sent before it reconnected. The default
  is now ElectrumX's 600 seconds. `--electrum-idle-timeout` (conf
  `electrum_idle_timeout=`, NixOS `services.rbitcoin.electrum.idleTimeout`)
  takes 1 to 86400 seconds. A write to a client that stops reading still
  times out at 120 seconds, and Esplora's idle timeout is unchanged (#2080).


- **Startup warns when Tor or I2P forwarding drops a loopback
  `--net-permission` grant.** A rule such as `noban@127.0.0.1` does not
  apply on a P2P listener that a forwarder delivers into (see the 0.10.0
  security note). The warning names a `--net-permission-bind` port the
  forwarder does not use, and, without I2P incoming, a marked `=onion`
  bind.


- **A failed `guard/` sync now latches until restart.** After a page-guard
  mark change whose directory sync fails, the files it dropped refuse
  writes, new marks, and a mempool compact until the node restarts. A later
  sync that succeeds no longer releases them, because it cannot show the
  earlier unlink reached the device (#2209).


- **`header.body` appends with no page images.** A header batch writes its
  rows past the end, syncs, then publishes and syncs the length before the
  head insert. Only the first batch arms `store/guard/header.body`, now an
  empty flag that lets open index rows beside a still-empty head. A failed
  append refuses later header puts until the store reopens.
- **Open indexes every unnamed row of the last header batch.** A batch
  now commits in chunks of at most 2000 rows. Open looks up each row of
  the last chunk, so a crash inside a head insert that named a later row
  no longer leaves an earlier one out of `header.head`.
- **`header.head` rewrites slots under a forward mark.** One
  `header.head` generation uses `store/guard/header.head`; open copies it
  back before any head read. The first fill of an empty generation images
  and writes only the pages its keys land in. Open refuses a leftover
  `header.head.ahead` or `header.head.gN.ahead`, and only `meta` 24/25
  converts a 96-byte `header.body`; a later `meta` beside that length
  refuses to open.


- A confirm batch that seals filters and silent-payment tweaks syncs those
  appends in three waits: every payload, then both body lengths, then both
  index lengths. Payload bytes are durable before the length that publishes
  them, and a body length is durable before the index length that names
  those bytes.


- **A mempool flush appends its body with no page image.** It writes the new
  `tx.body` records past the durable length, syncs, writes and syncs the
  length, and only then arms `mempool/guard/flush` for slots and `meta`. A
  crash before the slots leaves records that no LIVE slot names, which open
  ignores.


- **`header.head.mlt` leaves the `header.head` mark.** The multi-list only
  appends, so its rows and then its length are synced before the head mark
  arms. The mark images head pages only. A crash after the rows and before
  the head leaves unreferenced rows past the last id the head names. They
  are never read.
  A failed `.mlt` length flush refuses later inserts until reopen.


- **The NixOS module eval checks testnet5 ports.** `network = "testnet5"`
  must default the P2P port to 18353 and the RPC port to 18352 and pass
  `--network testnet5`.
- **`p2p.openFirewall` no longer opens a `v1` `netPermissionBind` port.**
  That listener is plaintext P2P for a local wallet indexer. To reach it
  from another LAN host, open the port on that interface with
  `networking.firewall.interfaces.<name>.allowedTCPPorts`. Evaluation
  refuses a `v1` bind on the RPC, health, or SV2 port as well.
- **NixOS `p2p.onionListen` marks the Tor forwarding listener.**
  `p2p.onionListen = "127.0.0.1:8334"` passes `--listen 127.0.0.1:8334=onion`
  after the P2P listen flags, so `listenOnion` publishes that listener and
  source-IP grants stay on the P2P listener. Evaluation refuses a host that
  is not an IPv4 or bracketed IPv6 literal, an unspecified address in any
  spelling (including `::ffff:0:0`), a port outside 1–65535, a port shared
  with P2P, Electrum, Esplora, RPC, health, SV2, or a `v1` bind, `maxInbound = 0`, `trustPeer`, a missing `listenOnion` or onion
  `externalIp`, and I2P incoming without `p2p.listen`. The firewall never
  opens it, even when a `netPermissionBind` grant names its address or
  another address at that port. It
  replaces the `extraArgs` recipe in `docs/operator/operations.md`.


- **One measured mainnet catch-up.** A ThinkPad X1 Carbon Gen 13 (Core Ultra
  7 258V, 32 GiB, Crucial T500 2 TB) reached height 978,065 in 7 h 44 min
  and left IBD in 8 h 11 min. That store was 762 GiB.


- **Body peeks fill a smaller hole.** Pin and txout reads merge a hole of at
  most 4 KiB, or 64 KiB when `--datadir-hdd` is on, and still stop at a
  256 KiB span. Spend-slot peeks merge only when the slots share a page or
  straddle two.


- Structural spentness does not read a spend slot whose parent this
  confirm batch appended. That slot is still empty. A parent from an
  earlier batch, including one this batch is connecting again, is still
  read.


- **Opening a datadir rewrites store `meta` to schema 31.** Schema 31 adds
  page-guard marks under `store/guard/` and changes no table. A 0.9 binary
  refuses a datadir this build has opened.


- **Block-filter and silent-payment tweak puts keep no page mark.** Under the
  512-byte sector rule a put is an append: body and idx bytes are synced, then
  the body length, then the idx length. `store/guard/blockfilter` and
  `store/guard/sp_tweaks` are gone. A failed put still refuses later writes
  until restart.
- A first enable of either index that fails or crashes before it finishes, or
  a crash while a new segment pair is made, no longer leaves an index that
  refuses to open: the next start makes it again or drops the empty pair.


- **Crash safety rests on 512-byte atomic sectors.** The store now assumes the
  device writes a 512-byte sector whole and that nothing below the filesystem
  re-encodes larger units (for example dm-crypt with a 4 KiB sector on a
  512-byte disk, or a RAID 5/6 stripe without a write journal). An append, or
  a write inside one sector, needs no page mark, except that a file with a
  live mark still refuses an in-place write to a page outside it. `txstat` stamps no longer
  arm `store/guard/txstat`: each cell is synced in place.


- **Scripthash writes keep no page images.** Every scripthash commit,
  unlink, and deferred empty-head commit already runs under
  `scripthash.dirty`, and after a crash inside one a start with the index
  on refuses until it is rebuilt, so the per-commit `guard/sh-*` images and
  their syncs are gone (#2207). A published `guard/sh-*` mark left by an
  earlier development build is dropped without being copied back and marks
  the index dirty, so the operator chooses the rebuild. A dirty index whose
  open fails with `Corrupt` or a bad magic requests the rebuild at open
  instead of stopping it; that rebuild runs without the operator's go-ahead.
  An I/O error still stops the open. The ingest head keeps its `.ahead`
  journal: the cold pack path rewrites it without `scripthash.dirty`
  (#2208).


- **A finished scripthash append drops `scripthash.dirty` once that commit is synced.**
  Sorting and seeding do not mark the index. A stage that moves a body
  allocator and then fails holds the mark until a wipe. A flush waits while
  that stage has not published the move or put the words back, so it cannot
  store those words with no mark. The commit syncs the
  payloads, every head word it wrote, the free-list links, and the alloc
  header that names those frees, finishes a seal it started, syncs the index
  directories, and then removes the mark. A crash before that leaves the
  mark, and a start with the index on refuses until the index is rebuilt.
  An unlink still leaves the mark until `flush`. A later append or seal does
  not clear it. `scripthash.include_hwm` still advances only after that flush.


- **A start after an unclean stop with unsynced scripthash writes is
  refused.** Some scripthash index writes land in place over bytes the
  durable index still points at, so a power cut or kill mid-write could
  leave an index that reads as valid and answers address and scripthash
  queries wrongly, with no decode error to trigger a rebuild. Those writes
  now leave `store/scripthash.dirty` until the index is synced, and a
  clean shutdown syncs it. A mark left by a crash, or by a failed index
  write, stays until the index is rebuilt; running without `--sh-index`
  does not clear it. A start with `--sh-index` that finds the file
  stops with a message: start once with `RBITCOIN_SH_FORCE_REBUILD=1` to
  wipe and rebuild the index (address queries answer 503 until it is
  rebuilt at tip), or start without `--sh-index`. The node does not
  rebuild on its own (#2074).


- **Spend-delta checkpoint timing stays at DEBUG.** The detailed
  `store: spend delta gen=… timing …` line is no longer promoted to INFO
  when a checkpoint is slow. The compact checkpoint summary stays at INFO.


- **`spent.ovf` publishes its length only after its nodes are synced.** An
  overflow append writes past the durable length and moves only the RAM
  length. A spend checkpoint or store flush samples the length, syncs the
  nodes, then writes and syncs that length; an append that lands during the
  flush waits for the next one. A crash during the length write reopens at
  either length, and both name only synced nodes, so a torn tail is never
  read as the committed list. A failed sync still refuses later flushes until restart.
  No page mark is written.


- **Store integrity docs:** `docs/crash-recovery.md` now states the crash
  prefix guarantee, the `(D, tip]` revalidation window, the difference between
  authoritative and derived state, and the residual in-place Class C and
  derived-index cases (#2071–#2075).


- **A torn mempool page restores the committed bytes.** A mempool flush is one `mempool/guard/flush` mark for the new
  slots, durable deaths, and meta. `tx.head` seal always renames
  `NNNNNN.mlt` into place. The segment meta `mlt` flag says that file must
  exist; an older segment without the flag still loads a missing file as an
  empty map. Open refuses a leftover `txstat.body.ahead`.


- **A failed write or sync in a block-stats stamp stops the node.** The
  `getblockstats` stamp writes and syncs `txstat` files the Class A barrier
  also syncs. A failure there now latches Class A, as a failed barrier sync
  does, so no later barrier can succeed over pages the kernel dropped.

### Added

- **`--network testnet5`** (BIP 95). Genesis mined at mainnet height
  975,744, pow limit `0x1a0fffff`, no 20-minute
  minimum-difficulty rule, message start `FIVE`, P2P port 18353, RPC port
  18352, `tb` addresses. Conf takes `testnet5` or `testnet5=1`; NixOS
  `services.rbitcoin.network = "testnet5"`. There are no seeds yet, so name
  a peer with `--connect`.
- **BIP 54 (consensus cleanup) on testnet5 from block 1.** Timewarp and
  negative-interval headers, witness-stripped 64-byte transactions, a
  coinbase not timelocked to the previous height, and more than 2,500
  legacy sigops in one transaction's inputs are invalid. The mempool
  refuses the 64-byte and over-2,500-sigop transactions; the header and
  coinbase rules are block-only. `getblocktemplate` lists
  `!consensuscleanup` and requires the client to name it, and SV2
  `NewTemplate` hands out the coinbase fields for a conforming coinbase.
  Official BIP 54 vectors run in the consensus suite. Other networks are
  unchanged.
- **Version 3 (TRUC) and anchor packages, as in Core.** RPC submit takes
  `nVersion` 1 to 3. A version-3 transaction follows BIP 431: one
  unconfirmed parent and one unconfirmed child, at most 10,000 vB (1,000 vB
  with an unconfirmed parent). A second child that pays enough evicts the
  first under Core's replacement rules instead of failing
  `TRUC-violation`. A 0-fee transaction may carry one 0-value anchor
  output, which its child must spend (`missing-ephemeral-spends`).
  `submitpackage` admits the anchor parent with its fee-paying child, and
  peers relay the pair as 1p1c, so Bark's exit packages reach the network.
- **A v1 P2P listener for local wallet indexers.**
  `--net-permission-bind v1,noban@127.0.0.1:8335` (conf
  `net_permission_bind=`) accepts plain v1 P2P for NBXplorer, bitcoinj and
  similar clients; a BIP324 peer there still gets v2. Every other listener
  and every outbound connection stay v2 only. The bind needs its own port
  and a private address (loopback intended), is never advertised, and
  stays up under `--listen=0`. `getpeerinfo.transport_protocol_type` is per
  peer.
- **`--rpc-client-version N`** (conf `rpc_client_version=`, NixOS
  `rpc.clientVersion`) sets `getnetworkinfo.version`. The default stays
  190000. Bark's captaind needs 310000.
- **`--discover-from-peers`**, off by default: with no clearnet
  `--external-ip` and a non-loopback P2P bind, announce the IP outbound
  clearnet peers say they
  reached us at, as Core's `-discover` does behind NAT. Never over Tor,
  I2P, CJDNS, or `--proxy`.
- **Regtest can retarget like mainnet.** `--regtest-block-time` and
  `--regtest-retarget-interval` (e.g. `10` and `60`) run mainnet's
  difficulty adjustment with Core's clamp, so a dev stack can exercise a
  difficulty change on a CPU. Validation, `generate*`,
  `getblocktemplate`, and SV2 all follow it. Regtest only; not a Core
  option.
- **rbitcoin-cli gains `--named`, `--stdin`, `--rpcwait`, and
  `--getinfo`,** as in Core's client.
- **`getpeerinfo.last_block_announcement`**, as in Core.
- **Esplora `GET /block/:hash/txs/summary`.** One `[txid, fee, weight,
  value]` row per transaction, from stamped stats, so it is far cheaper
  than `getblock` verbosity 2 and still answers on a `--prune-seqsigwit`
  node. A dialect route, not in Blockstream's API.
- **Totals and full history above `--max-sh-creates` for a trusted local
  caller.** On the Esplora unix socket only, `GET
  /internal/address/:address` and `/internal/scripthash/:hash` return the
  totals, and `.../history` streams every confirmed transaction as
  Electrum `get_history` rows in 4,096-create waves. TCP Esplora and
  Electrum keep the cap.
- **Esplora serves blocks disconnected during this run**, with
  `in_best_chain: false`. A restart forgets them.
- **Silent Payments subscriptions follow the Frigate spec.** Sparrow
  wallets restore their history: a Unix-time `start` resolves to a height,
  the scan runs from where the client asked (not the last 256 blocks) in
  the background with `progress` notifications, and `"FROM-TO"` ranges
  work. A connection keeps up to 16 addresses
  (`--electrum-max-sp-subs`); the node runs at most 32 history scans at
  once.
- **Nightly container image.** The master tip is published nightly as
  `nightly` and `nightly-YYYYMMDD` for `linux/amd64` and `linux/arm64`,
  after a regtest boot of each arch.
- **`rbitcoin-cli --rpcclienttimeout` and `--rpcwaittimeout`.** Both take
  seconds, and `0` means no limit, as in Core. `--rpcclienttimeout`
  applies to TCP and the unix socket. It defaults to Core's 900 seconds
  on TCP, up from the fixed 30 seconds, and to no limit on the unix
  socket as before. It also bounds the connect and the host name
  lookup, as does what is left of `--rpcwait`. A timeout names the
  option that ran out. A negative value is refused; Core reads it as no
  limit.
  `--rpcwaittimeout` caps how long `--rpcwait` retries and still defaults
  to 30 seconds (Core waits forever) (#1705).
- **`rbitcoin-cli` takes Core's single dash for every option.**
  `-rpcwait`, `-named`, `-stdin`, `-getinfo`, `-datadir=PATH`,
  `-rpcclienttimeout=0` and the rest parse as their `--` form, so
  `rbitcoin-cli -rpcclienttimeout=0 importmempool PATH` runs as written.
  `-h`, `-V` and a negative number parameter are unchanged, and a Core
  option the client lacks is still an unknown argument. A switch given a
  value (`--rpcwait=1`) is refused.
- **`ibd: perf_full` meters the IBD heap that `accounted` leaves out.** Each
  full line has an `owned.heap` object: the in-flight pin estimate the
  retain governor charges (`pin_est`) and the heap its maps hold at their
  high-water capacity past that estimate (`pin_maps`), the decoded bodies
  alive in the confirm pipeline (`decoded_blocks`, `decoded`), the spend
  delta's notes and page directory (`spend_notes`, `spend_dir`), and the
  confirm header plans (`conf_plans`). `work.map_bytes` is the work-path
  maps' heap from their capacity. These are meters only; `accounted` and the
  retain governor do not change. `docs/ibd-memory.md` has a `jq` line for
  the anonymous heap no meter names. The 5 s compact `ibd: perf` line still
  prints only its RSS summary.
- **CI runs the workspace test suite on macOS.** The new `macos-test` job
  runs `cargo test --workspace --exclude rbitcoin-bench --features skip-flushes`
  on `macos-26`. Until now, macOS CI ran only the smoke test. The job is not a
  required check yet.
- **Esplora `GET /mempool/removed` says why a transaction left the mempool.**
  A dialect route on both Esplora listeners lists the recent committed
  removals, oldest first, each with its sequence, txid, and Core's reason
  (`expiry`, `sizelimit`, `reorg`, `block`, `conflict`, or `replaced` with
  the replacing txid). The route holds at most 16,666 removal rows and
  reports the lowest sequence it still covers as `oldest`, so a client
  must check that `oldest` is at or below its first pool snapshot before
  relying on the rows. To make the rows usable, `getrawmempool false true`
  now returns Core's `mempool_sequence`: it advances on every add and every
  removal, a mined block included, and is read with the txid list. A client
  that lists the pool at S1 and at S2 finds the reason for each txid that
  left in the row numbered `S1 <= seq < S2`, provided `oldest <= S1`.
- **Overlay journeys for daemon restarts.** The overlay-functional harness now restarts tor, i2pd and cjdroute under a running node and checks the node is reachable again at the same address without a restart: `tor_onion_comes_back_after_tor_restarts`, `i2p_destination_comes_back_after_i2pd_restarts` and `cjdns_listener_works_after_cjdroute_restarts`.
- **`--test bip94` enforces BIP94 on regtest.** It matches Core's
  `-test=bip94` (conf `test=bip94`): a difficulty period's first block
  more than 600 seconds before its parent is `time-timewarp-attack`, and
  a retarget starts from the period's first `nBits`. Another network or
  another option fails start. The Core-functional `bitcoind` shim
  forwards `-test=bip94` (#1779).
- **`logging` RPC.** Read or change debug categories at runtime, as in
  Core: `logging` lists each category, `logging '["mempool"]'` turns one
  on, `logging '[]' '["mempool"]'` turns it off. `"all"` covers every
  category, and an unknown name is refused without changing anything.
  The categories are rbitcoin's own log prefixes (`api`, `electrum`,
  `i2p`, `ibd`, `mempool`, `node`, `p2p`, `query`, `store`, `sv2`, `tip`,
  `tor`, `txrelay`). `--log-level debug` and `trace` start with all of
  them on, so startup output is unchanged.
- **Test suites can skip file flushes.**
  `cargo test --workspace --features skip-flushes` turns off every
  `sync_all` / `sync_data` in the `suite` target of the query, net, rpc,
  ibd, rbitcoin-test, electrum, esplora, sv2, and node crates. On macOS
  each flush waits on the whole drive, and those suites
  timed out. A node still flushes, and so do a node process a test starts
  and the crates' other test binaries.


- **The node logs how long each step of a stop took.** Before `node: clean
  exit`, a `node: shutdown steps` line gives the time since the stop was
  requested, the time since the shutdown tail began, and the time spent
  stopping the listeners, joining the write-behind threads, waiting for tip
  accepts, in the spend checkpoint (including the wait for one already
  running), in the store and mempool flushes, and stopping peer tasks.
  During catch-up the spend checkpoints are most of a stop (#2118). The
  operator setup guide now recommends `TimeoutStopSec=5min` for systemd
  units you write yourself.


- **`--sv2-tp-netgroup-sessions N` sets the SV2 netgroup share.** It is
  how many of the 8 template-provider sessions one IPv4 `/16` or IPv6
  `/32` may hold, 1 to 8 (default 4). Miners behind one NAT, one LAN or
  one loopback tunnel can set 8 to turn the share off. The NixOS module
  option is `services.rbitcoin.sv2.tp.netgroupSessions`.


### Fixed

- **A block that connects again keeps the outputs it spent inside itself
  spent.** After a disconnect and reconnect of the same block across two
  spend checkpoints, outputs that block both created and spent read
  unspent, so a later re-spend was accepted where Core rejects it. A node
  that already did this keeps the wrong spends until `store/spend_durable`
  is deleted and the node restarted, which revalidates the chain
  ([116](docs/external_findings/116-reconnected-in-block-spend.md)).
- **Power loss no longer leaves the chain naming lost transactions.**
  Before it writes the confirmed tip, the connect barrier device-syncs
  every archive file the block commit names, on the configured IO backend
  so the syncs overlap. A power cut used to leave the tip pointing at bytes
  that never reached disk; the node then refused to start, rejected the
  next valid block, or wedged until the store was wiped. On open, the
  archive keeps exactly the transactions a durable record names and cuts
  the rest, which then download again. A datadir torn below a committed
  block asks for a reindex instead. A failed archive write or fsync stops
  the node instead of failing every later block, so a full disk needs a
  restart once space is freed. The store's `meta` and `store.secret`, the
  unbroadcast list, and a first mempool `meta` are written whole by
  rename; later mempool `meta` updates rewrite the 24-byte image in place
  and sync it. A torn
  address index, an interrupted `tx.head` rebuild, or a torn
  `getblockstats` cell now rebuilds itself instead of refusing or failing.
- **A full disk fails the store grow on Linux, not a later page write.**
  `fallocate` ENOSPC or EDQUOT used to fall back to a sparse file, so the
  error surfaced mid-rewrite. The grow now fails up front and leaves the
  file length and capacity unchanged, or succeeds at the smaller size the
  caller needs; only a failed rollback truncate can leave the file longer.
  Filesystems without `fallocate` (and macOS, Windows) still
  extend sparsely.
- **A killed first start no longer bricks the datadir.** A partial create
  with no chain data is replaced on the next start.
- **A block rebuilt from the store is checked against its witness
  commitment before it is served** by P2P, Esplora, or `getblock` at
  verbosity 0/2+, when its coinbase carries a commitment and a 32-byte
  reserved witness item, so damaged witness bytes on disk are refused
  instead of served. A block with neither still serves, and damage to the
  commitment magic or the reserved value is not checked; verbosity 1 and
  the paths in `docs/errata.md` are also unchecked.
- **A scripthash history read no longer drops creates committed between
  its two lists**, and does not count them twice.
- **Headers and IBD:**
  - A header at or below its parent's median time past is a permanent
    reject, as in Core; only `time-too-new` stays temporary.
  - Outbound full-relay and block-relay peers whose short `headers` batch
    ends under `--min-chain-work` (Core `-minimumchainwork`), and whose
    earlier best-known chain does not already meet it, are dropped during
    IBD (bitcoin/bitcoin#36426). Inbound and manual peers stay.
  - Below the work floor, confirm follows a matched header lead of at most
    65,536 blocks or 1 GiB, a short header batch does not extend the walk,
    and a walk faster than six headers per second since genesis is
    refused. `header.adopt` is written when the walk is proved and then
    every 2,000 headers, not on every batch.
  - A full pending-header map still accepts the next connecting header,
    evicting failed proof of work, then unconnecting headers, then lighter
    forks, then equal-work forks.
  - An unconnecting `headers` message no longer clears our outstanding
    `getheaders` (bitcoin/bitcoin#36422).
  - IBD stall detection counts solicited block bytes, and a `block`
    message under 80 bytes counts against the peer's rate window.
  - Tip-follow no longer drops a fast peer for serving the blocks it was
    asked for.
- **P2P:**
  - A later ping's pong no longer overtakes the reply to an earlier
    message, a peer gets one pong per ping burst, and that pong is charged
    at its fixed 64-byte estimate on the per-peer send budget;
    compact-filter and `cmpctblock` replies are charged their payload
    size.
  - A compact block is relayed only after its body matches the witness
    commitment, and near the tip a block is also asked of other
    high-bandwidth peers. A `blocktxn` that cannot fill, or fails for a
    reason other than a consensus verdict, asks the announcing peer for
    the full block again.
  - `getblocks` is answered as Core answers it (`MSG_BLOCK`, stop before
    `hashStop`, continue a full page), so bitcoinj syncs from the v1
    listener.
  - The orphanage is keyed by wtxid, a re-parked orphan is not evicted
    first, and a just-rejected transaction is not requested again from
    another announcer.
  - A loopback peer that arrived through Tor or I2P no longer takes a
    `127.0.0.1` net permission.
  - A burst of unsolicited small blocks (e.g. 108 unsolicited bodies in
    the versionbits test, whose period is 144) no longer trips the
    decode-queue cap.
  - An inv of a tip that is not a descendant of the last tip offered is
    held 200 ms and sent once, the same as a reorg header announcement; a
    normal extend goes out immediately.
  - Idle listeners no longer exhaust file descriptors: health, Esplora,
    and unfinished BIP324 handshakes are capped and timed out, and
    descriptors are reserved for the store and RPC.
- **Tor, I2P, and proxy:**
  - Onion services and I2P sessions come back after tor or i2pd
    restarts, with saved keys and a 1 s / 1.5x backoff capped at 10
    minutes (Core's growth factor; the cap is ours); the node stops
    announcing the address while it is down.
  - `--tor-control` gives up after 20 s per step and bounds reply size,
    and SIGTERM during the Tor step exits at once.
  - A Tor control reply with a multi-byte character no longer panics,
    and a status code that is not three digits is an error.
  - `--proxy` uses the same DNS seed rules as a direct start (none with
    `--connect`, on a custom signet, or on regtest).
- **Mempool and mining:**
  - A restart after a reorg no longer reloads a child whose parent is
    gone, which made every template invalid.
  - `getblocktemplate` and `generate*` fail as Core does when the next
    block's earliest time is past the two-hour future limit.
  - Overlapping regtest `generate` calls no longer mine one transaction
    twice.
  - A multi-transaction `testmempoolaccept` leaves the mempool as it was.
  - `maxburnamount` checks each output, as in Core; the
    `sendrawtransaction` reject is now `-25`.
  - Unconfirmed admission keeps legacy scriptCode constant and charges
    each legacy sighash preimage against 32,000,000 bytes per
    transaction, so a standard multisig spend of any size fits. Block
    connect is unchanged.
- **RPC and CLI:**
  - `gettxout`, `waitforblockheight`, `gettxspendingprevout`,
    `getblockhash`, and `getblock`/`getrawtransaction` verbosity read their
    numbers as Core's `int`: out of range is `-1`, not a wrap to 0.
  - A refused request (401, 404, 405) gets its answer instead of a
    connection reset.
  - A non-object batch element gets Core's `-32600` reply.
  - Side-branch `getblock` verbosity 1 reports `size`, `strippedsize`,
    and `weight`; `getmempoolinfo.maxdatacarriersize` is `100000`, not
    `null`.
  - `getblockfilter` on a block that never connected answers Core's `-5`.
  - `disconnectnode` on a peer already leaving returns `-29`.
  - rbitcoin-cli accepts negative numbers and types each method's
    parameters, so a digit-only hex string stays a string.
  - `--help` and `--version` print to stdout, and help states the real
    per-peer download cap (64).
  - The startup line's `io=` names the backend in use.
- **Electrum and Esplora:**
  - Electrum outpoint subscribers hear a mempool spend at once.
  - Electrum `mempool.get_fee_histogram` answers in sat/vB with each
    bin's own size.
  - Electrum answers malformed JSON with `-32700` and keeps the
    connection, and its port is released when the node stops.
  - Esplora answers 404 on the transaction body, hex, raw, and outspend
    routes for a stored transaction that is neither confirmed nor in the
    mempool; `/tx/:txid/status` answers `200 {"confirmed":false}` for a
    txid that was never stored, and a reorg gets 503 `chain view moved`.
  - An outspend lookup past a transaction's outputs answers unspent
    instead of 500.
  - Bulk outspends requests are capped at 250,000 outputs, so a 3 KB URL
    can no longer exhaust memory.
  - `POST /txs/test` rounds vsize up, and merkleblock proofs use the
    stored header.
- **`--sp-tweaks-dust 545`, not 546, matches Cake's electrs.** Behavior is
  unchanged; only the help and docs were wrong.
- **A block body parked below `--min-chain-work` (Core `-minimumchainwork`) is fetched again after its
  peer leaves.** Tip follow parks a requested body while its chain is still
  under the floor. The body stayed asked after that session ended, after it
  was evicted from the parked set, or when it was too large to park, so no
  other peer was asked for it until 4096 other asks had gone out. Each body
  ask is now held by the session table, the parked body, or the accept in
  progress, and is released when that holder lets go.
- **Tip-follow reads a `block` message with bytes after its last
  transaction,** as Core does. The message was dropped as unknown, so a
  peer that sent one never delivered that block. `submitblock` and the IBD
  body path already ignored those bytes (#1773).
- **Electrum `blockchain.transaction.broadcast`, Esplora `POST /tx` and
  BlindBit `forward-tx` answer the txid for a transaction already in the
  mempool,** as `sendrawtransaction` does and as electrs and Esplora in
  front of Core do. They returned `duplicate <txid>`, so a protocol where
  both parties broadcast the same transaction (Bisq MuSig) aborted (#1701).
- **A broadcast no longer returns the txid of a transaction that a
  concurrent package then removes.** `sendrawtransaction`, Electrum
  `blockchain.transaction.broadcast`, Esplora `POST /tx` and BlindBit
  `forward-tx` could answer success for a transaction that a
  `submitpackage` or a 1p1c pair had just put in the pool and then took
  back, so the caller held a txid that was never relayed. A broadcast that
  meets such a transaction (or a spender of one) now waits until that
  admit is done, as Core does under `cs_main`, then answers from the pool
  or admits the transaction itself (#1856).
- **A torn Class A page no longer drops creates the tip already names.** Open keeps exactly the creates a durable `header_txs` range or `class_a.synced` names, and a still-zero `input.body`, `txstat.*`, `seqsigwit.body`, or `spent.body` tail is kept as data, because a coinbase edge, an unstamped txstat cell, an empty seqsigwit pad, and an unspent slot are zero bytes. On Windows a recycled `HANDLE` is bound to the completion port again; the old "already associated" hit left a read with no completion and the connect flush aborted.
- **A compact block whose reconstruct fails its witness commitment is asked
  for again as a full block from the same peer.** Only other high-bandwidth
  peers were asked, so a single `--connect` or noban peer left the node one
  block behind until another header or a child arrived. Core's `FillBlock`
  asks the same peer and does not score it, because a short-id collision is
  not the sender's fault. The peer is no longer scored (#1791).
- **Docs match the code for 0.10.0.** An audit before the release corrected
  stale names and numbers across the operator, schema, interface, test, and
  process docs: `tip: accept` JSON keys, the `run/*.addr` list, RPC default
  ports, refusal lines removed with flat `*.idx.meta`, the tx-head lookup
  order, renamed tests and functions, and the BIP54 rows in the BLVM
  crosswalk. `docs/esplora-openapi.yaml` gains the four output-by-position
  routes.
- **Docs name the current release and schema.** `README.md`, `SECURITY.md`,
  and the mainnet runbook said the published release was 0.9.0 and named
  schema 27 or 29 as the one an upgrade writes. They now follow the in-tree
  version and point at the schema table in `docs/operator/storage.md`
  instead of repeating it.
- **An IPv4 peer accepted on a `[::]` listener is an IPv4 peer.** Linux
  makes that listener dual-stack, and the peer was kept as
  `::ffff:a.b.c.d`. `getpeerinfo.addr` showed the mapped form, a local
  `127.0.0.1` client that misbehaved was discouraged (loopback is exempt)
  and refused on reconnect, and a discouraged remote IPv4 address did not
  match the same address seen elsewhere. The listener still accepts IPv4,
  as before.
- **`--net-permission` reads `::ffff:a.b.c.d` as IPv4 `a.b.c.d`, as Core
  does.** A grant written in the mapped form `getpeerinfo` used to show
  (`noban@::ffff:127.0.0.1`) still matches that peer, now that it is kept
  as IPv4. The prefix counts IPv4 bits, so `::ffff:10.0.0.0/8` is
  `10.0.0.0/8`, and a prefix over 32 such as `::ffff:0:0/96` is rejected
  at startup with "Invalid netmask".
- **Electrum keeps a request that arrives in pieces.** A request line
  split across TCP reads lost its first part when a push (a scripthash
  tick, a new tip, a mempool announce, a silent-payment scan step, or a
  tweaks wave) ran between the pieces, and the client got
  `-32700 parse error` instead of its reply. The bytes read so far now
  stay with the connection until the line ends. The request-line cap and
  its `-32600 request line too long` answer are unchanged (#1806).
- **Electrum `blockchain.silentpayments.unsubscribe` no longer waits on
  the scripthash index.** With `--sh-index` off it answered `scripthash
  index disabled`, and while the index rebuilt or froze it answered
  `scripthash index rebuilding` / `updating`, although the subscribe it
  ends was served: a silent-payment scan reads the tweak index, not the
  scripthash index.
- Electrum `blockchain.transaction.get` now returns Bitcoin Core's standard missing-transaction error text (`RAW_TX_NOT_FOUND`) instead of `tx not found` when a txid is absent from both chain and mempool.
- **Esplora `/scripthash/:hash` takes `sha256(scriptPubKey)` hex in digest
  order, as electrs does.** The path and the `POST /scripthashes/txs` entries
  were read byte-reversed (Electrum's scripthash order), so a client sending
  the electrs, blockstream.info, or mempool.space form got 200 with an empty
  history. This covers `/scripthash/:hash`, `/utxo`, `/txs`, `/txs/chain`,
  `/txs/mempool`, `/txs/summary`, the POST routes, and unix-socket
  `/internal/scripthash/:hash` and `/internal/scripthash/:hash/history`. A
  client that sent the reversed form now gets empty results: send the digest
  unreversed, or use `/address/:address`.
  Electrum is unchanged (#1662).
- **Esplora `/tx/:txid/status` answers `200 {"confirmed":false}` for a txid
  that is neither stored nor in the mempool, as electrs, blockstream.info and
  mempool.space do.** It
  answered 404, which `esplora-client`'s `get_tx_status` returns as an error,
  so a client asking before it broadcasts (rgb-lib's refresh after an RGB ACK)
  failed. `/tx/:txid`, `/hex`, `/raw` and the outspend routes stay 404 for that
  txid, and so does `/status?asof=`. A stored transaction that was reorged out
  and is not in the mempool answers the same `200 {"confirmed":false}`, as
  electrs does (#1916, #2092).
- Peers on a dedicated `=onion` listener no longer trigger IP discouragement or eviction cooldowns for other peers sharing a non-loopback Tor forwarder.
- **Nightly fuzz builds again.** `drain_pending_now` takes a `PeerOutTx`,
  so the block and compact drain harnesses build their writer channel with
  `peer_out_channel()`.
- **`getblockfilter` walks at most 10,000 stale blocks.** A stale block
  is rebuilt from its best-chain fork point. That walk had no depth bound,
  so a request for the tip of a long stored side branch rebuilt every block
  on it. Past 10,000 stale blocks, the same bound as Esplora's stored-header
  walk, the request now fails with "Filter not found. Stale branch is
  deeper than 10000 blocks." before any body is rebuilt. Core keeps every
  connected block's filter and has no such limit (#1684).
- **A block that connects during a getheaders reply is still announced.**
  An empty headers reply marked our current tip as sent to the peer. A
  block that connected while the reply was built became that tip, so its
  announcement was skipped and the peer waited up to two minutes for the
  headers poll. The reply now marks the block where the peer's locator met
  our chain.
- **`getpeerinfo.bytessent_per_msg` counts what was sent.** It was always
  `{}`: nothing wrote the per-message map. The session writer now counts
  each message it puts on the wire, so a v1 peer gets payload plus the
  24-byte header, the same rule `bytesrecv_per_msg` uses, and a v2 peer
  gets its BIP324 contents plus 20 bytes (see the v2 counter below). That
  includes `sendheaders`,
  `sendcmpct`, the first `ping` and `feefilter` at session start. The
  version handshake (`version`, `verack`, `wtxidrelay`, `sendaddrv2`) is
  not counted.
- **A panicked `tx.head` insert keeps the batch.** `ibd-confirm-head` leaves that batch parked until the insert returns `Ok`. The write puts it back on the pending list when the worker panics.
- **The header walk drops only its oldest dead end at the cap.** Past 1,024
  look-ahead tips that every peer left empty, the walk cleared the whole
  set, so one more mark forgot every earlier one. It now drops only the
  oldest, as the refused-tip set already does.
- **An empty headers reply no longer stalls the header walk until restart.**
  Before the work floor, an empty reply counted toward abandoning the walk
  tip even when we had not asked that peer. Once every taller peer had sent
  one, the walk could mark its own starting point dead, drop every later
  batch built on it, and stall until the node restarted. A reply now counts
  only while the walk is still at the tip its ask named, and the starting
  point is never marked dead.
- **An empty headers reply below the work floor no longer re-asks the peer
  that just answered empty.** The reservation now moves to another peer that
  has not answered empty at the walk tip, preferring one taller than the tip.
  The all-peers-empty rewind therefore hears from every taller peer still on
  the walk instead of waiting for the reserved peer to time out.
- **IBD `headers` and `notfound` frames take the peer's session window.**
  Both are charged to the same messages and bytes budget as any other P2P
  frame before their decode is spawned, so a peer that floods either one is
  disconnected. The one `headers` reply that answers each outstanding
  `getheaders` stays exempt, so header sync is not clipped.
- **IBD asks for an equal-work sibling block and stops re-getting a body that
  only arrives mutated.** A `--connect` or noban peer that answered a block
  getdata with a mutated copy re-opened that hash on every copy, so `ordered`
  never emptied and IBD never left catch-up; the sibling block, whose header
  breaks no rule, was never asked for. The sibling is now recorded and asked
  for once the occupying header is abandoned (Core asks at once, on
  `nChainWork >=`), and after three copies from a peer IBD keeps, the header
  is taken off the path instead of re-opened (#1811).
- **IBD keeps a `--connect` peer that sends a mutated block.** It used to
  disconnect it and dial it again, and with one peer that kept serving the
  block the node never settled. Core never disconnects a manual peer for
  misbehavior; tip-follow already kept one, and IBD already kept a stalling
  one (#1265). The block is still asked for again (#1772).
- **An IBD `notfound` is no longer block progress.** A peer that still owes a requested block now stalls out even while it keeps sending `notfound`. A `notfound` counts only for blocks the peer was asked for, and keeps the peer off each for 30 s unless it announces that block: padding the message or announcing other blocks no longer hands the block straight back. When the per-peer record is full, the block stays owed. The record expires its oldest answers in O(1) instead of scanning the whole map for every hash.
- **A rewind no longer disconnects a confirmed chain that grew during its
  search.** The rewind read the confirmed tip after selecting a heavier
  fork. If confirm extended the chain while the walk ran, that extension
  became the tip the depth check measured, and the rewind disconnected it
  even though the fork was now the lighter chain. Both the off-lock pass and
  the pass under the coordinator lock now read the tip before selection,
  compare it again under the tip commit before disconnecting, and hold that
  commit through the commit. A path that no longer disconnects is left for
  confirm, and a moved tip selects again on a later turn (#1736).
- **IBD selects a heavier fork as deep as the rewind cap allows.** Below
  the work floor a header rewind may disconnect 65,536 blocks, but the walk
  that finds the fork's connected ancestor stopped at 10,000 headers. A
  heavier fork that needed a longer walk was never selected, and the node
  stayed on the lighter chain. The coordinator's and the header thread's
  heavier-fork checks now walk as far as the rewind cap in force needs
  (65,537 headers below the floor; 10,000 above it, as before), pass over
  a fork deeper than that cap, and rewind to the candidate with the most
  work rather than the first heavier one. Checks that run under the
  coordinator lock, on a reject or a held side block, still walk 10,000
  headers. Below the floor they leave the choice to the next coordinator
  check when more than one candidate is in play, and they hand over what
  they miss and any fork whose rewind could not run yet. An unplanted
  header-walk tip 65,537 or more above the confirmed tip is not walked
  (#1691).
- **Refused listener sockets log at most once a second.** The health
  listener wrote one warning per refused connection past its cap, and every
  listener (P2P, Electrum, Esplora, health) wrote one per socket it refused
  to keep descriptors for the store, so a client that reconnected in a loop
  could fill the log. Those lines now share the per-thread limit the RPC
  max-connections line already has.
- **A full mempool no longer grows `mempool/tx.body` on every admission.**
  Each admit reused the slot its eviction freed but appended the new payload,
  leaving the dead payload in the body. Compaction only ran on block connect
  and only when dead slots were a large share of the table, so a pool that
  stayed near full kept every admitted payload and open read the whole body.
  An admit now compacts first when dead payloads reach the live payload bytes
  (#1674).
- **A full mempool evicts with one disk sync per pass.** Making room for a
  new transaction used to sync the mempool files once for every chunk it
  dropped, holding up other admits each time. The pass now syncs once,
  after its last chunk and before it returns, so an evicted transaction
  still does not come back after a crash.
- **A failed mempool compaction no longer revives a removed transaction.**
  Compact swapped in the packed body and slot table before the temporary-file
  writes could fail, so the graph kept the old slot numbers while the store
  used the packed ones. A later removal then marked the wrong slot, and the
  next successful compact reloaded the removed transaction from its still-LIVE
  slot. The images are now installed before the store adopts them, so a failed
  write leaves body, slots, and the live counts as they were. If the body
  rename lands and the slots rename fails, the pool follows the packed body
  and keeps writing the live table to `slots.tmp` until a later persist or the
  next open links it, so removals made in that window survive the restart.
- **Tip-follow asks a `--connect` or noban peer again for a block it sent
  as a mutated copy.** The copy was dropped and the request forgotten, and
  nothing asked for the block again until a later message from that peer,
  so a single `--connect` peer could leave the node one block behind. Core
  asks again at once. A copy whose witness bytes the block does not commit
  to is handled as mutated, as Core's `IsBlockMutated` does: the sender is
  punished like the other mutations, and the block is not marked invalid.
  A signet block with no witness commitment is a consensus failure (Core
  `CheckSignetBlockSolution`, `bad-signet-blksig`): the hash is marked
  invalid and is not asked for again. A signet body that still carries
  witness data and has no commitment stays a mutated copy, because Core
  reports `unexpected-witness` first (#1771).
- **A frame parked for the peer's send budget no longer hides a stalled
  writer from the ping timeout.** A decoded non-block frame is put back at
  the front of the decode queue while the writer is over budget. The
  heartbeat treated every non-empty queue as a frame still waiting on a
  decode permit, so the ping and block-download timeouts stayed suspended
  and the peer kept its slot until something else dropped it. A held frame
  now leaves those timeouts armed. A frame still waiting to decode at the
  front still suspends them, and request expiry stays suspended while any
  frame is queued, including one behind a held front.
- **A locator with the zero hash, or with no known hash, no longer serves
  genesis.** `headers_after_locator` treated the zero hash as "start at
  genesis" and broke out of the locator walk, so a valid hash later in the
  same locator was ignored. A locator that matched nothing also started at
  height 0. Both now skip unknown hashes, use genesis as the fallback fork
  point, and reply from the block after it. A known hash on a stale branch
  that contains our tip is still not mapped to that tip; the walk skips it
  and keeps looking for an active-chain entry, falling back to genesis only
  when none matches. The header-cache fallback starts after genesis the
  same way, at `chain[0]` when its window no longer includes genesis.
- **NixOS module fixes.** `sv2.tp.authoritySecretFile` is loaded as a
  systemd credential, so a root-only path such as `/run/keys/...` works
  (the unit used to restart forever). `silentPaymentIndex` with
  `pruneSeqSigWit` is allowed, as the node has allowed it since 0.9.1. A
  `$` in `alertNotify`, `startupNotify`, or `extraArgs` reaches the node
  instead of being expanded by systemd. `rpc.rest` works with only the
  unix socket. A `v1` `netPermissionBind` on the P2P, Electrum, or Esplora
  port, or with `p2p.maxInbound = 0`, fails evaluation instead of startup.
- **An IBD peer's ping that lands while its pong is written is answered.**
  The IBD pong slot used release/acquire ordering, so the reader and the
  writer could each miss the other's store and the ping was never answered.
  The tip-follow session had the same race fixed earlier. Both now share one
  pong type.
- Evicting a peer on a marked onion listener no longer pauses new connections through the same loopback forwarder.
- **Forwarded Tor peers can use the shared inbound limit.** A P2P listener marked `=onion` uses the node's inbound connection limit and handshake timeout for all forwarded peers. Ordinary TCP listeners still cap unfinished handshakes per source IP.
- **The overlay cjdns mesh survives a `cjdroute` crash.** `cjdns-run.sh`
  restarts the angel and its core as a pair after the runner's cjdns 22.3
  segfaults around the first TCP, so a journey is never handed a dead TUN.
  The restarted pair reclaims the same address, and the runner fails with
  the cjdns log when the device cannot come back.
- **The overlay cjdns supervisor no longer exits with the TUN down.** The
  angel can die alone and leave its core behind. The supervisor used to call
  that survivor healthy and exit; the core then exited 232 at the 20-second
  `Security_setupComplete` deadline, the TUN went with it, and nothing
  restarted the pair. It now kills the orphan core, clears the device and
  starts a fresh pair on the same address. `run.sh` also waits for both
  cjdns addresses to bind before each journey, so a dead TUN fails the
  harness with the daemon logs instead of panicking in a journey that means
  to bind it.
- **Missed mutants through nightly run 44483845560.** Pins and equivalent rewrites cover every `missed.txt` line after the merged kill at run 43385435784.
- **Pruned RPC answers match Core's codes.** `getblock` at verbosity 0 or
  2+ below `pruneheight` returns `-1`; verbosity 1 still answers with the
  txids. An unstamped `getblockstats` below `pruneheight` returns `-1`; a
  stamped block still answers. A blockhash-scoped `getrawtransaction` below
  `pruneheight` returns `-1`; an unscoped one returns `-5` with Core's
  no-txindex text. LND can restart after more than 288 blocks offline on a
  pruned backend.
- **Regtest's difficulty period is 144 blocks, as in Core.** Its target
  timespan was rust-bitcoin's two weeks, so the period was 2016 blocks.
  The minimum-difficulty walk now stops at a multiple of 144.
  `getnetworkhashps` with `nblocks` at or below 0 counts back to the last
  multiple of 144. `getblocktemplate` sets `mintime` from the new period:
  the timewarp floor applies at a multiple of 144, and the floor that keeps
  a period's last block from being earlier than its first applies one height
  before it. With `--regtest-pow-bits`, a block at a multiple of 144 now
  keeps its parent's bits. Two kinds of block mined there before this change
  no longer pass: one with the `--regtest-pow-bits` bits whose parent has
  the pow limit, and one with the pow limit, more than two spacings after a
  harder parent. A datadir holding such a block still opens, because open
  does not check `nBits` again, but a node syncing that chain rejects the
  block, so the chain needs to be mined again. A chain whose blocks all have
  the pow limit is unaffected (#1775).
- **The GitHub Release thanks contributors again.** `release-notes.sh`
  started its range at the newest tag, which in `release.yml` is the tag
  being released, so the automatic thanks line was empty (0.9.0's Release
  has been corrected by hand). It now starts at the newest release tag the
  commit descends from, and the Release job fetches full history. The
  release playbook also runs `release.yml` on the ship branch before
  merge, so a Windows, Darwin, image, or NixOS VM failure shows before the
  tag is pushed.
- Remove the test wave from the shared script pool after the republish test finishes, so later tests cannot mistake it for their own wave.
- **Every outbound message kind takes its own size on the send budget.**
  `getheaders`, `getblocktxn`, and `version` were charged a flat 64 bytes
  whatever their length. The size table now lists every message kind, so
  a kind it does not list fails the build.
- **The 4 MiB per-peer send budget counts every queued message.** Block
  announces (`headers`, `inv`, `cmpctblock`), `getheaders`, pings,
  `getaddr`, `feefilter`, `sendcmpct`, and our own `addr` announce were
  queued without a charge, yet the writer still subtracted their size, so
  a session read new requests while replies past the budget were still
  queued. Every message is now charged when it is queued and released
  once it is written, as Core's `nSendSize` does. A peer that stops
  reading now pauses at the budget, counting those messages too.
- **A scripthash index fault no longer wedges the chain.** A `Corrupt` or I/O error from the SH index during a disconnect, from a write-behind append, or from a history, listunspent or count read of a torn key used to fail the block or every read of that key (`scripthash extent last page not ver=2`) and leave the node unable to disconnect or connect, with `RBITCOIN_SH_FORCE_REBUILD` unreachable below tip. The index is now marked degraded: blocks keep connecting and disconnecting with SH deferred, Electrum returns `scripthash index rebuilding` as a JSON-RPC error and Esplora answers 503 with the same text, and a background supervisor waits for in-flight reads, wipes the index, rebuilds it from Class A, and re-arms write-behind. A read that overlaps the fault, the rebuild, or a disconnect's unlink batch is refused instead of returning a partial answer (503 on Esplora, the same JSON-RPC error on Electrum). A `store/scripthash.degraded` marker, published with a synced rename and directory fsync, makes a restart wipe the broken index at open; it is removed only after the replacement head's `SEAL` and `include_hwm` are durable. `RBITCOIN_SH_FORCE_REBUILD` now also wipes at open, not only at tip entry. `RBITCOIN_SH_AUTO_REBUILD=0` (a new flag, default on) leaves the index degraded until a restart. A write-behind error that is not a scripthash `Corrupt` or I/O error still halts as before. No schema change. The wipe also clears the ingest and sealed overflow heads, which a cold rebuild used to leave in place. Tip entry and the in-place rebuild take one owner lock for the SH build, so they never write the run and unsorted files together; a degraded index at tip entry is left to the supervisor. The wipe disarms an unlink undo record left armed by a failed unlink. An Esplora request the timeout layer drops keeps its read guard until its blocking read returns. `blockchain.scripthash.unsubscribe` works while the index rebuilds, and a refused Electrum read drops the join it filled. `scripthash index rebuilding` and `scripthash index updating` are documented in COMPAT.md and the OpenAPI `Unavailable` response.
- **A zero scripthash occupancy sidecar does not wipe a live head.**
  A kill between the slot-table write and the sidecar rename used to
  leave `.occ` at 0. Open treated that large head as empty, so the next
  insert bulk-filled over the live slots and a packed shard skipped the
  ingest soft-clear. Open scans that head and keeps the count it finds.
  An empty large ingest is removed instead, and the file is created on the
  first insert rather than when the store is created.
- **Core's `wallet_txn_clone.py` passes again.** The functional test
  wallet left an Esplora 404 response open. Python 3.14 then printed a
  finalizer error to the wallet's stderr, and Core's harness fails any
  node that writes to stderr. Esplora answers 404 for a conflicted
  transaction since this release.
- **Silent-payment labels are read as BIP-352 `u32` values and capped as
  they are read.** `blockchain.silentpayments.subscribe` folded a label of
  2^32 or more into a smaller one (2^32 became label 0), and it
  deduplicated the whole label list before refusing more than ten, so one
  long list cost quadratic CPU. A label past `u32` is now refused, and the
  eleventh distinct label stops the read.
- **The leftover tweak-file notice names the real flag.** Opening a store
  that still had pre-schema-17 `sp_tweaks.idx` / `sp_tweaks.body` files
  printed "--sptweaks backfill regenerates", a flag the node refuses. It now
  says `--sp-tweaks`, and the three leftover-file notices on open are WARN
  log lines instead of bare stderr.
- **The strong-bit image no longer stops the node at 2^31 creates.** `strong_tx`
  is one bit per create and was sized by the 256 MiB Class C load cap, which
  holds exactly 2^31 bits. The create past that index asked for a page beyond
  the reservation and failed with `strong bit image exceeds the reservation` on
  every retry, so the node could not confirm the block that carried it. The
  image now reserves address space for 2^33 creates from a constant of its own;
  the Class C load cap keeps its original job for `confirmed` and
  `header_txs_*`. Only address space is reserved, so resident memory stays one
  bit per create and operators see no change at today's chain height.
- **`submitpackage` names Core's package reason in `package_msg`.** When
  the package evaluation refuses a 0-fee parent because its child leaves
  the ephemeral anchor unspent, `package_msg` is `unspent-dust`; when the
  package would exceed the cluster limit, it is `too-large-cluster`. Both
  were `transaction failed`. The per-member errors are unchanged. Checks
  run in a different order than Core's, so a package that fails several
  rules, or a script, may name a different reason.
- **Three races in shared counters and flags:**
  - Two peers' heartbeats could both time out a noban peer's headers sync
    and both release the one sync slot. The count wrapped, so no headers
    sync could start again until restart while the header tip was more
    than a day old. A late heartbeat could also end the sync the peer had
    just restarted, so a second getheaders went out.
  - The IBD confirm queues counted a batch after handing it over, so the
    next stage could count it out first and leave a batch that was never
    there. Lookup's room for new work shrank by one each time.
  - A mempool change during a fee or transaction snapshot refresh could be
    lost, and that snapshot stayed stale until it aged out.
- **The Class A tear-guard copy no longer locks the append.** One thread appends each stem and publishes that length after the pwrite. The tip flush reads only up to the length it loaded, writes the inactive tail slot, and fsyncs that slot in the same sync as the stems. The next body write no longer waits out that copy, so the confirm write queue is not stuck behind it. A page-0 image stores that loaded length before its checksum. Open writes the tail slot's length into that same page once, including when the page already holds the image without that length, so a length torn in during the copy does not hide a zeroed tail.
- **A replay of a known-invalid body costs no lane slot.** `on_block` drops it
  after the header checks, before relay and enqueue. A bad-proof-of-work
  header still scores the peer.
- **A rejected tip block no longer runs index work.** The tip path publishes
  the index wave only after the script wave passes.
- **`getblockcount` does not stall on a tip-pair script race.**
- **A crash just after a `tx.head` roll no longer fails the next start.**
  When the open cut dropped the new tail, the segment whose seal was still
  running became the tail without a table, and open failed with
  `tx.head insert: open missing OA`. Open now rebuilds that segment from
  the archive.
- **A peer that did not send `wtxidrelay` hears of a transaction as
  `MSG_TX` by txid.** Every peer was sent `MSG_WTX` by wtxid, which BIP339
  allows only after `wtxidrelay`. A pre-70016 client such as bitcoinj could
  not parse the inventory type and dropped the connection on every relayed
  transaction. The per-peer announced set now holds the hash the peer was
  sent, as Core's known-inventory filter does (#1700).
- **`getdata` `MSG_TX` is answered without the witness,** as Core does.
  Only `MSG_WITNESS_TX` and `MSG_WTX` carry it, so a client that asks by
  `MSG_TX` gets a transaction it can parse (#1700).
- **A peer that sends `wtxidrelay` after `verack` is disconnected,** as
  Core does. The relay mode is fixed when the handshake ends, so a tx INV is
  never matched against the other hash (#1700).
- **A `wtxidrelay` from a peer below protocol 70016 is ignored,** as Core
  does. We send our own only from that version up, so such a peer still
  hears of a transaction by txid (#1700).
- **A transaction announced by txid that confirms in the tip block before
  the peer's `getdata` is still served,** from that block, as one announced
  by wtxid already was. `MSG_TX` gets it without the witness,
  `MSG_WITNESS_TX` with it (#1700).
- **`getpeerinfo` counts a v2 message as Core does.** `bytesrecv_per_msg` and
  `bytessent_per_msg` added the 24-byte v1 header to the payload for every
  peer, so a message with a short id read 3 bytes high and one in the long
  form (`sendheaders`, `verack`, `version`) read 9 bytes low. A v2 message is
  now its BIP324 contents plus the 20-byte cipher expansion, and the sums
  follow. A v1 peer keeps payload plus 24.


- **Admission asks what needs only the transaction and the tip first.**
  Every admit (P2P, `sendrawtransaction`, `testmempoolaccept`,
  `submitpackage`, Esplora, Electrum) now checks Libre standardness of
  shape and locktime finality before the mempool and the coins, as Core
  does. A non-final transaction with a missing parent is `non-final` and
  no longer parks as an orphan, unless the trusted peer sent it. A package
  member that is non-final or non-standard and clashes with a mempool
  transaction reports that, not `bip125-replacement-disallowed`. A spend
  that fails both BIP68 and coinbase maturity is `non-BIP68-final`. On
  testnet5 a 64-byte coinbase is `coinbase`, not `txn-size-64`.
  A loose coinbase is `coinbase`, Core's reason, not `bad-txns-is-coinbase`,
  from `sendrawtransaction`, `testmempoolaccept` and Esplora, and one whose
  scriptSig is not 2 to 100 bytes is `bad-cb-length`, as Core's
  `CheckTransaction` asks.


- **Balance, UTXO and outspend reads no longer fail at every block.** Each
  block connect holds the mempool for a moment, and an Esplora or Electrum
  read that arrived then answered "chain view moved" (Esplora 503) at once.
  That hit Electrum `get_balance` and `listunspent`, Esplora `/utxo`,
  address stats, `/outspend(s)` and the tx routes about once per block. The
  read now waits for the hold to end, up to 5 s, and then answers. A longer
  hold, or a tip move during the read, still answers "chain view moved",
  except that Electrum `get_balance` and `listunspent` read once more on a
  new sample when the settle check refused them and the tip has moved.
  `/metrics` counts the waits (`rbitcoin_api_settle_waits_total`,
  `_wait_seconds_total`, `_gave_up_total`, `_refused_total`), and a 5 s window
  with a wait or a refusal logs one INFO `api: settle waits=` line.


- **Electrum `blockchain.transaction.broadcast` and Esplora `POST /tx` refuse a
  transaction with the reason `sendrawtransaction` gives, as electrs reports
  it.** They answered internal text (`broadcast reject: policy: min
  relay fee`, `orphaned <txid>`, `missing prevout <txid>:0`), so a client that
  matches Core's reason, such as rgb-lib's `min relay fee not met`, missed it.
  Electrum's message is the bare reason at electrs's daemon-error code 2
  (a malformed request is still 1). Esplora answers 400
  `sendrawtransaction RPC error: {"code":-26,"message":"min relay fee not met"}`;
  BlindBit `forward-tx` carries the same reason inside its `{"error"}` body.
  A transaction whose outputs are still coins is
  `-27 Transaction outputs already in utxo set` on all three, as on RPC with
  the tx index on (#1904). Electrum (single tx and package), Esplora
  `POST /tx`, and BlindBit `forward-tx` apply the same nonstandard-version
  and default max-fee rejects as `sendrawtransaction` (`"version"`; `-25`
  `Fee exceeds maximum configured by user (e.g. -maxtxfee, maxfeerate)` at
  0.10 BTC/kvB) (#2020). A one-parent one-child submit whose parent is only
  in the extra pool is held to that same cap (the caller's `maxfeerate` on
  RPC): the parent rolls back and the answer is the same `-25`. A child
  whose parent is already in the mempool at admit time is held to that cap
  before it commits. An Electrum package over 25 transactions or 404,000
  weight is refused with the package-too-large reason before the fee walk.

- **Class C and derived writes survive a torn in-place page.** A
  `header_txs` append rewrote the block holding the previous tip's committed
  range; both columns now arm one mark, so open restores the pair whole.
  `header.head` rewrote a 3 KiB chunk beside committed slots, and
  `txstat.body` stamped cells in place. A power cut could tear those pages, and
  open accepted a missing `header_txs` range as `Ok` or served a
  well-formed wrong stats or filter value. Those writes now arm a synced
  page-guard mark of the intended pages first and open restores it
  (`class-c-guard.md`); a txstat stamp is a one-sector write synced in
  place. A torn
  strong flush is repaired from the confirmed fence instead. `txstat.blk`
  and `txstat.ovf` are unchanged ([#2071],
  [#2072], [#2073], [#2075]).
- **A later write keeps outstanding page images.** Replacing a mark merges
  every image the new write does not cover; new images win on overlap
  ([#2108]).
- **Header and scripthash ingest heads become durable after their bodies.**
  `HeaderTable::ensure_batch` syncs `header.body` before `insert_many`.
  Scripthash ingest syncs slabs and the alloc header before
  `ingest_insert_many`.
- **Scripthash free-list links become durable before the allocator header.**
  Ingest, unlink, suffix free, and undo recovery sync the body after
  `free_slab` before `write_alloc_header`. An unlink batch syncs each body
  once after every free on that file, then writes its header once. Ingest
  rewrites in that batch share one `*.ahead` image; the home flush syncs
  the head file and then drops the sidecar. A batch that does not sync
  ingest leaves an outstanding ingest image in place. Covered ingest keys
  cleared for a packed shard share one head barrier. A full head-page
  cache syncs and drops its image before the next wave starts. `bump`
  and free heads must be in
  range, a popped link must be in range, and a slab's decoded count must
  match its head's `used`. A same-class slab rewritten in place can still
  pass that `used` check; copy-on-write is not in this change ([#2074]).
- **A served block filter is checked against its index hash.** A torn body
  no longer returns filter bytes that do not match the stored
  `filter_hash`. A by-height read that sees that mismatch recomputes the
  filter and writes it back when the hash matches the idx slot and that
  slot is still the row. A slot that moved is left alone. The read takes
  the replacement row, and errors if the row keeps moving. A by-hash read
  returns that error instead of a filter the idx rejected. If the height's
  block changed during the read, the by-hash read rebuilds the requested
  hash instead of returning the replacement row. It returns a stored row
  only when that row's idx slot still names the block and the body matches
  the slot. A block that leaves the best chain during the read counts toward
  the stale-block budget, including a budget of zero.
- A torn block-filter parent rebuild is still deferred ([#2109]).

[#2071]: https://github.com/rbitcoin-org/rbitcoin/issues/2071
[#2072]: https://github.com/rbitcoin-org/rbitcoin/issues/2072
[#2073]: https://github.com/rbitcoin-org/rbitcoin/issues/2073
[#2074]: https://github.com/rbitcoin-org/rbitcoin/issues/2074
[#2075]: https://github.com/rbitcoin-org/rbitcoin/issues/2075
[#2108]: https://github.com/rbitcoin-org/rbitcoin/issues/2108
[#2109]: https://github.com/rbitcoin-org/rbitcoin/issues/2109


- **`rbitcoin-cli --stdin` can supply the method name.** `echo
  getblockcount | rbitcoin-cli --stdin` failed with usage because stdin
  lines were only appended as parameters after the method was chosen
  from argv. Stdin lines are now taken in order, so the first line is
  the method when argv has none, and stdin lines stay parameters when
  argv already names a method.


- **`testnet4=` with an empty value selects the network again.** The
  network keys (`regtest`, `signet`, `testnet`, `testnet4`, `testnet5`) in
  `rbitcoin.conf` and as `--key=` flags refused an empty value and stopped
  startup. Core reads it as true, and so did 0.9.x for the four keys it had.
  Other values still have to be `0`, `1`, `true`, `false`, `yes`, `no`, `on`
  or `off`.

- **`confirmed[]` survives a torn page, and open refuses a hole in it.**
  Every `confirmed[]` flush rewrites the length in page 0 and the 4 KiB block
  that holds the previous tip, with no image. A torn page 0 failed open with
  `BadMagic`. A torn tip block zeroed committed heights; the tip-seal clamp
  could leave that null run untrimmed and shrink the tip onto a null slot.
  A null below the revalidation window was skipped by the height fence, and
  open then cleared the strong bits of that block's transactions. The flush
  now arms a synced page-guard mark of those pages first and open restores
  it (`class-c-guard.md`). Open clamps to the seal, compares the sealed hash, then trims null
  slots. Before it builds the fence it cuts the tip below a null in the
  block that holds the sealed tip (a crash under an older binary) and
  refuses a null anywhere else. An array flush images page 0 even when a
  shrink ends on a block boundary or empties the table, which covers
  `header_txs` too.


- **Load and the write thread hear the lowest height a reorg disconnected.**
  Both drop in-flight blocks from the disconnect height they are told up.
  Before, they were told only the latest disconnect, so a disconnect at 8,
  a reconnect, and a disconnect at 11 before their next poll left the
  first branch's blocks at 8 to 10 in flight. A poll that overlapped the
  next disconnect could also get the newer height twice and never the
  older one. A poll now reports the lowest height disconnected since that
  stage's last poll, from a short record kept with the disconnect count.
  A stage too far behind for the record drops everything it holds; load
  already does that after a rejected wave (#2113).


- **A lagged Electrum session no longer loses a reorg for silent-payment
  and outpoint subscribers.** When a slow connection dropped tip events,
  only scripthash statuses were sent again: a lost reorg left live
  silent-payment subscriptions scanned above the fork, running scans were
  not restarted, and outpoint subscribers got no push. A lag now sends the
  outpoint, silent-payment and scripthash notes for the store's tip; the
  queued events still push their headers. When the last tip the session
  handled is no longer on the chain, the lag counts as a reorg from where
  that tip's stored header leaves the chain (six blocks below the lowest
  silent-payment height when the header is not stored), and those blocks
  are scanned again.


- **An Electrum outpoint subscribe no longer cancels a pending restatus.**
  When a status read failed at a tip, or tip events lagged, the next tip
  was meant to restatus every subscribed outpoint. A
  `blockchain.outpoint.subscribe` in between reset that, so the next block
  restatused only the outpoints it touched, and a spend made in the failed
  block was never pushed to that connection (#2081).


- **Electrum `get_balance` and `listunspent` answer across a block
  connect, disconnect or reorg.** A tip move during the read made it
  answer "chain view moved", and after a disconnect or reorg the read
  first pinned again on the settle sample taken before its first pin, which
  was refused too. A read the settle check refuses now stops at once,
  samples the settle generation again, pins once more and answers at the
  tip the move left (#2160). `rbitcoin_api_settle_refused_total` counts the
  refused attempt, and the give-up WARN no longer says the read answered
  "chain view moved".


- **Esplora `POST /txs/test` tests two or more transactions as a package.**
  mempool/electrs forwards the array to bitcoind `testmempoolaccept`, which
  does. rbitcoin tested each one alone, so a child of a parent in the same
  request failed `missing-inputs`. The route now uses the same checks as
  RPC `testmempoolaccept`. `reject-reason` is Core's text, `vsize` rounds
  up as Core does, `fees` adds `effective-feerate` and
  `effective-includes`, and a package-wide failure such as
  `conflict-in-package` is one row per transaction with `package-error`.
  An empty array is `400` with bitcoind's `Array must contain between 1
  and 25 transactions.` error, as mempool/electrs relays it, not `200 []`.


- **A `getaddr` reply carries each row's learned time, not the reply time.**
  Every row used to be stamped with `now`, so a receiver stored a dead
  address as freshly seen and kept it in its book and on the wire (addr
  stamping). A row now keeps the `addrv2` time a peer gossiped, inside
  Core's window (after 1973, at most ten minutes ahead), discounted two
  hours as Core charges a source's claim; an untrusted time is five days
  back. The backdate is fixed on the row's first serve, so the row ages.
  The catch-up dial book keeps the same time, and a catch-up flush merges
  only the time, so it keeps a normalization and a session's cleared flags.
  A full outbound session refreshes the time after twenty minutes when it
  ends (Core `Connected_` via `FinalizeNode`); a live session is never
  advertised as just seen. Newer gossip refreshes the time after Core's
  one-hour (online) or one-day (offline) interval. A stored time more than
  ten minutes ahead is backdated, never served as now. The relayed `addrv2` row carries the same sanitized time.
  The time survives a restart in `rbitcoin-peers-v3` (v1 and v2 still
  load). A 0.9.x binary does not know the v3 header, starts with an empty
  book, and its next save replaces `{datadir}/peers`. Copy that file before
  rolling back. `getnodeaddresses` reports the stored time instead of `now`.
  `addpeeraddress` stamps the node clock, as Core does.


- **A `getcfilters` range past 4 MiB is sent whole.** A compact-filter
  reply stopped at the 4 MiB per-peer send budget with no `notfound`, so
  a request for 1,000 recent mainnet blocks got the first few hundred
  filters and then nothing, and BIP157 clients such as Neutrino and Kyoto
  waited until their timeout or dropped the peer. A request that arrived
  while the writer was over the budget got no reply at all. The rest of a
  range is now parked and sent in order once the writer drains, as a
  paused `getdata` is, and a later compact-filter request waits its turn.
  Only one range's filters are held per peer at a time.


- **A peer that builds on a side block this node holds is no longer
  disconnected.** A `submitblock` side block that lost a race was kept as
  a body with no header row, while the node still counted it as a known
  header. When the network built on it, the child's header was refused
  as "header parent unknown", or the child was judged hopeless at height
  1, and its sender was discouraged and disconnected, so a solo or SV2
  miner could lose every peer announcing the chain it should reorg to.
  A held body whose parent has a header row now gets its own row, as Core
  stores a side block's header. A held orphan has none and no longer
  counts as a known header, so a header built on it is answered with
  `getheaders` instead of a penalty.


- **A header-walk rewind gives back the lead bytes its dropped plan reserved.**
  `ConfirmFeed::drop_plan` keeps a height's reservation while the in-channel
  write may still commit, but a stale batch that drops before writing sends no
  Accepted event to release it. Those bytes stayed charged to the unproven
  lead, so a later body at the same height skipped the byte charge even with
  the lead spent. Dropping a stale claim now returns its reservation, both
  when load drops the plan and when write drops it.


- **One kept peer's mutated copies no longer retire a block for every
  peer in IBD.** After three mutated copies from a `--connect` or noban
  peer, IBD abandons that header so catch-up can end (#1811). It then
  refused the hash from every peer, even one that announced it later
  with the honest body. A peer that sent none of those copies now puts
  the header back by announcing it, alone or at the start of a heavier
  fork, and IBD asks that peer for it. The peers that sent the copies (by
  address, so onion peers stay apart; kept or dropped) are kept off it for
  one stall window, even when
  they announce it again or reconnect, the next mutated copy abandons it
  again, and a header reopens at most three times.


- **Peers from an operator's own Tor hidden service that connect during
  startup are no longer capped as one loopback source.** The P2P
  listeners accepted before the node had installed its permission table,
  its `=onion` bind and its forwarding setting, so peers forwarded from
  loopback in that window (which includes the mempool load) counted
  against the 8 unfinished handshakes allowed per address. Listeners now
  bind at start but accept once that state, the asmap and the prune flag
  are in place. Connections that arrive earlier wait in the listen
  backlog (128); past that, new connection attempts are dropped and
  retried by the peer.


- **A filter or tweak index whose files cannot be checked is kept.** On
  open, a block-filter or silent-payment tweak index is started again only
  when its files are confirmed missing. Any other error while checking
  `meta` or the index directories (an I/O error, a permission error, a
  symlink loop) now stops the open with that error, and nothing is deleted.
  Before, that error was read as a missing index and every stored row was
  removed.


- **The open-time input backfill syncs its rows before their lengths.**
  Upgrading a store with legacy inline prevouts rebuilds the `input.*`
  edges at open. Each append wrote its header length right after its rows,
  with no sync between them, and these creates are already synced Class A,
  so no later open cuts them. A crash could leave a length naming rows that
  never landed: zero bytes read as coinbase edges, or a zero locator
  refused open. The backfill now stages its rows in RAM lengths only. It
  syncs them, then publishes the body, checkpoint, and locator lengths.


- **A corrupt saved mempool no longer stops the node from starting.** A
  persisted record whose witness item count ran past its bytes sized an
  allocation from that count and aborted startup with a capacity overflow.
  Input, output and witness counts are now checked against the bytes left
  in the record (this replaces the fixed 100,000 input and output cap). An
  upgrade from an older mempool file no longer overflows on a slot whose
  offset is near `u64::MAX`, and a `meta` slot capacity above the growth
  limit no longer sizes a new slot table. Either way the files are moved to
  `torn-*`, the node logs it, and it starts with an empty pool (#2116).


- **A recomputed mempool sigop cost no longer tears into a wrong value.**
  After a schema 2 migrate, open recomputes each unknown sigop cost and
  writes it back in place. A cost whose 8 bytes crossed a 512-byte sector
  could tear on power loss into a value under the block limit, which the
  next open trusted. Such a cost is now written in two parts: the lower
  sector first, synced, then the upper one. A crash between them leaves a
  value above the limit, which reads as unknown and is recomputed.


- **Esplora `GET /tx/:txid/merkleblock-proof` builds its header and its
  txids from one block.** It read the txids at the transaction's height and
  then the header at that height. A reorg between the two reads answered
  `200` with the new block's header over the old block's txids, a proof
  that does not verify. The route now reads the block at that height once
  and takes both from it.


- **Esplora outspends no longer call a coin unspent when a block spends
  it mid-request.** The outspends routes read the pool's settle generation
  after pinning the chain view. When a block that spent the coin connected
  and the pool settled in between, the spender was above the view and gone
  from the mempool, so `/tx/:txid/outspend/:vout`, `/tx/:txid/outspends`,
  `/txs/outspends` and the internal outspends routes answered
  `{"spent":false}`. The generation is now read before the pin, and that
  case answers 503 `chain view moved` (#2082).


- **Esplora answers a failed txid lookup as a store error, not as an
  unknown or unspent tx.** Bulk `/txs/outspends` and the internal
  outspends-by-txid route wrote `[]` for it, `/tx/:txid/merkle-proof` and
  `/merkleblock-proof` answered 404, an `after_txid` cursor got 422 `after_txid
  not found`, a confirmed cursor past the mempool page restarted the
  page, a script's mempool rows dropped or misdated a tx whose lookup
  failed, and `POST /internal/txs` left out a confirmed row it could not
  build. They now answer the store error. A confirmed tx whose wire body
  is pruned is still included, as the pruned partial `GET /tx/:txid`
  returns. A txid that is neither confirmed nor in the mempool is omitted.


- **The tor restart journey no longer caches a dead onion descriptor.**
  After the client tor comes back, `tor_onion_comes_back_after_tor_restarts`
  waits for `HS_DESC UPLOADED` before it SOCKS-connects. The node's control
  reconnect waits until that subscription is on the new process. Tor does
  not replay the event, and the local descriptor cache is filled before a
  directory stores the upload. A connect in the gap stores the previous
  descriptor, whose introduction points are gone, and the connect keeps
  failing for the rest of the refetch wait.

- **Neutrino docs name the private v1 listener.** The public P2P listener
  stays BIP324. `--net-permission-bind v1@` is a separate bind on its own
  port, loopback or a private address, and it is not advertised. Neutrino
  can use that bind. It still cannot use the public listener.


- **A built REST reply waits for its share of the byte budget instead of
  being refused at once.** A built reply that did not fit the 64 MiB REST
  reply budget was answered 503 at once, so a reply over 64 MiB (such as
  `/rest/mempool/contents.json` on a full mempool) failed whenever any
  other REST reply was still unwritten. A built reply now waits up to 30
  seconds for its bytes, and takes them ahead of later requests, which
  are 503 before anything is built while it waits. After 30 seconds it is
  dropped and answered 503 as before (#2088).


- A confirm that rolls a filter or tweak segment syncs the earlier
  segment's index length before it writes the next segment's index
  length. A crash cannot publish the new segment's rows under the old
  segment's slot count.
- A confirm that seals filters and tweaks on different segment ids
  still publishes both index lengths in one wait when neither table
  rolls.
- A tweak plan that rolls a segment and then does not commit rebases
  that empty segment before the next plan. The next heights stay on the
  slots just written.


- **A crash during a scripthash append no longer serves another key's
  creates.** An append wrote a free-list link over a slab the durable head
  still named, and wrote a new slab over a free offset the durable alloc
  header still named, then synced both before the heads moved. After a
  power cut the index could read as valid and answer address and
  scripthash queries with the wrong transactions. An append now syncs a
  header that stops naming a reused offset before it writes there, and
  frees a replaced slab only after the head that named it is synced
  (#2145).


- **A crash during the scripthash cold build no longer seals a shard whose
  body never reached the disk.** Sealing a packed shard wrote its
  `scripthash.head/NN.packed` mark before the shard body, its length, or
  its alloc header were synced. After a power cut the next start could
  trust chains whose bytes were lost, and a later append could reuse space
  those chains still occupy. The seal now syncs the shard body first.


- **A scripthash index rebuild no longer serves a short history for a
  moment.** A rebuild let Electrum and Esplora readers back in before it
  re-queued the blocks that connected while it collected, so a
  subscribed wallet could be sent a status, and `get_history` a list,
  missing payments confirmed during the rebuild until the next write
  caught up. Readers are now admitted only after those blocks are
  queued.


- **A failed step at shutdown no longer leaves `scripthash.dirty` behind.**
  With `--sh-index`, an error in an earlier store flush step (headers, the
  tip seal, a failed IBD tip flush or a missing keep-window file) returned
  before the scripthash sync. So did a failed node task after start, which
  skipped the whole shutdown tail. The next start then refused until a full
  index rebuild. Every shutdown step now runs, costliest first: the
  scripthash index, the chain tip, Class A writeback, the `tx.head`
  snapshot, the mempool, then the address book (`peers`). A failed step is
  logged and the next one still runs. The tip is still not sealed over a
  failed header sync, a failed IBD tip flush or a missing keep-window file.
  A disconnect whose tip shrink did not reach the disk keeps the mark, since
  the index then no longer matches the disk tip.
- **A store flush that fails at shutdown now exits non-zero.** It used to
  log a warning and exit 0. A task that fails after start no longer binds
  the SV2 listener on its way out.


- **A schema-30 datadir that lost `spent.delta/` refuses to open instead
  of forgetting spends.** Open refused a populated `spent.body` with no
  delta only when the file was shorter than its published end. A sparse
  body whose last written page reached that end passed as a 0.9.x body
  and was adopted, leaving every spend the delta held unspent. Open now
  decides by the schema `meta` held when it started: only a datadir from
  before schema 30 adopts its body. An upgrade moves `meta` to 30 only
  after that adoption is durable, so one killed partway adopts again.


- **The operator schema table names schema 31.** It said this binary opens
  meta 30 and rewrites older meta to 30. Open rewrites 22–30 to 31, and a
  30 binary then refuses the directory. `SCHEMA.md` open steps that still
  named 30 as the final stamp now name 31.


- **A vanished SV2 client frees its session in about a minute.** A client
  that dropped without closing its connection kept its slot and netgroup
  share until a template write failed in the kernel, about 15 minutes, so
  four such drops locked its netgroup out that long. Sessions now use TCP
  keepalive and, on Linux, a 60 s TCP user timeout for unacknowledged
  data. These are best effort: if the system refuses an option, the
  session is still served and the failure is logged at debug.


- **`testmempoolaccept` reports Core's reject reasons.** RPC
  `testmempoolaccept` and Esplora `POST /txs/test` now give
  `package-too-large` for a package over 404,000 weight units, and
  `package-not-sorted` before `conflict-in-package` when both apply, as
  Core checks order first. A package member already in the mempool is
  `txn-already-in-mempool` (or `txn-same-nonwitness-data-in-mempool`), not
  `bip125-replacement-disallowed`, with Core's `reject-details`. RPC `testmempoolaccept` refuses an empty
  array or more than 25 transactions with Core's `Array must contain between
  1 and 25 transactions.`, and checks that before `maxfeerate`, as Core
  does.
  An input repeated inside one member is that member's
  `bad-txns-inputs-duplicate`, not `conflict-in-package`, here and in
  `submitpackage`. In `submitpackage` a child of a member that fails
  `CheckTransaction`, or that spends an output found in neither the chain,
  the mempool nor the package, is `bad-txns-inputs-missingorspent`, as in
  Core, not `max feerate exceeded` priced from that member's outputs.
  A transaction the active chain already holds is `txn-already-known` on
  every admit: a package member now says so, as a single transaction did,
  and so do `submitpackage`, P2P, Esplora and Electrum, where it was
  `missing-inputs` or `bad-txns-inputs-missingorspent`. `sendrawtransaction`
  of one with every output spent is `-26 txn-already-known`, not `-25`.
  A package member that clashes with a pool tx and also fails
  `CheckTransaction`, such as a repeated input, reports the
  `CheckTransaction` reason, not `bip125-replacement-disallowed`.
  A package with a member that has no inputs is `conflict-in-package`, as
  Core `IsConsistentPackage` refuses it, here and in `submitpackage`, which
  admitted the other members.
  The cluster cap holds for each cluster a package would make with the
  mempool, and only that cluster's members are refused, with
  `reject-reason` `too-large-cluster` as a single transaction over the cap
  gets, once that member passes its checks before scripts. As in Core, the
  cluster comes before scripts and `maxfeerate`, so a member that fails
  its scripts or is over `maxfeerate` still counts, and its over-cap
  cluster is `too-large-cluster`. A member that fails earlier is not
  counted, and a member already in the mempool brings its pool cluster to
  a later member that spends it.
  It used to add every member onto every pool parent's cluster and
  give every row `package-error`, so a member that touches none of them
  failed too. Core gives every row `package-error`.
  Unlike Core, a multi-transaction call does not stop at the first failed
  member: every member still gets its own row.


- **A multi-transaction `testmempoolaccept` no longer touches the
  mempool.** Each member was admitted for real so the next one could spend
  it, then taken back. Before pool maintenance starts (IBD, relay off) the
  take-back did nothing, so the members stayed in the pool and later
  relayed. With maintenance on, it dropped the members'
  `prioritisetransaction` deltas, fed them to the fee estimator as confirmed
  samples, and could leave behind an orphan the parent had promoted. Peers
  and Electrum subscribers could also see a member while the rest were
  checked. A later member now sees the earlier ones as unconfirmed parents
  without any of them entering the pool. A member refused by its own
  checks does not count: a child of a member over `maxfeerate` is
  `missing-inputs`, not allowed beside a parent that is not.


- **Concurrent block reads no longer overwrite each other's fee stamps.**
  Esplora `/block/:hash` routes (including `/txs/summary`), `getblock`
  at verbosity 1 and `getblockstats` stamp an unstamped block's fee and
  size overflow on first read, as the archive writer does during sync.
  Two stamps at once could write their overflow at the same offset of
  `txstat.ovf`, so one block decoded as corrupt and was stamped again,
  or, with equal-length overflows, served another block's fee or size.
  Appends are now serialised (#2093).


- **Confirm asks a second peer to extend the unproven lead, and says when
  it is still waiting.**
  Once the tip is three quarters of the way through the current 65,536-block
  lead, or the next block does not fit in the remaining byte lead, one other
  peer is asked for a
  checkpoint a full headers reply ahead. A full matching reply moves the
  lead forward by another 65,536 blocks. The header walk is not that reply.
  A restart under the floor asks for the header 2,000 below the first
  checkpoint when that header is still inside the lead. About every 30
  seconds while confirm is still held, the status line names the cap, the
  matched height, and the header height. It names the byte lead when that
  is what stopped confirm, and it names a refused clock or a missing anchor
  instead of calling the work finished.


- **A coin is not called unspent while its spend re-enters the mempool.**
  After a block is disconnected, its transactions are briefly neither
  confirmed nor back in the mempool. In that window Esplora
  `/tx/:txid/outspend/:vout`, `/outspends`, `/txs/outspends` and the
  internal outspends routes answered `{"spent":false}`; `/utxo`, address
  and scripthash stats, and Electrum `blockchain.scripthash.listunspent`
  and `get_balance` counted the coin again; and Electrum
  `blockchain.outpoint.get_status` and `subscribe` called it unspent. A
  client could sign a conflicting spend. Those answers now wait for the
  pool to settle, as the tx routes already did: Esplora answers 503
  `chain view moved` and Electrum that error. An empty UTXO list, a zero
  balance, and a spent answer are unchanged.


### Security

- **One sender can no longer replace the whole address book.** In a full
  book, a source netgroup (IPv4 /16, IPv6 /32, or ASN with `--asmap`) that
  already taught 512 of the 8,192 rows cannot evict another row. Before,
  one IP could replace every untried row in about six minutes. A book with
  room still takes every address from one peer, so a seed or addr-fetch
  reply can fill an empty book. Sources are kept in memory only; rows
  loaded from `peers` after a restart start uncharged.
- **Automatic outbound peers take one netgroup each, grouped as Core's
  `GetGroup`.** Refill, stale-tip replacement, and IBD dials open at most
  one automatic outbound connection per IPv4 `/16`, IPv6 `/32`, or asmap
  ASN, and leave a slot empty rather than reuse a group. Inbound peers no
  longer hold a group. Manual peers are exempt from the rule, though a live
  manual peer still holds its group for automatic dials; Tor, I2P, CJDNS,
  and unroutable peers are exempt. IPv6 addresses that embed an IPv4
  (mapped, NAT64, 6to4) group as that IPv4, Hurricane Electric
  `2001:470::/32` groups by `/36`,
  and an address the asmap does not cover keeps its prefix group. After an
  outage, a paced refill pass redials one clearnet peer and may add one Tor
  or I2P row.
- **A peer's parked headers are walked once per message.** An `inv` or
  `headers` message used to walk the peer's unconnected header chain once
  per item, so one 50,000-item `inv` cost about 17 s of CPU and thirty
  peers could stall the node for half a minute. A message now costs its
  items plus the parked headers.
- **One group of peers can no longer stop the node from requesting other
  peers' transactions.** The process-wide cap of 200,000 announcements is
  gone. Each peer has its own cap of 5,000 (Core
  `MAX_PEER_TX_ANNOUNCEMENTS`), and its rows go when it disconnects.
- **A `getdata` of many announced wtxids reads the tip once.** Block,
  compact block, and `getblocktxn` requests for a stored side block 30 days
  or more behind the best header return before the body is read.
- **A wide Esplora history page stays inside `--max-sh-creates`.** A
  `from_height` window, and a newest-first page of a script with more
  creates than the page limit at any cursor (including a bound inside the
  8,064-block history window), take the same cap and heavy-join turn as an
  unpaged read. A script above the cap gets Esplora 503 on every such
  page, including the first. A newest-first page of a script with no more
  creates than the limit is still served. Electrum
  `blockchain.scripthash.subscribe` records a hash only after its status is
  computed, so a refused status is not left watched.
- **API transaction tests and broadcasts can no longer fill the script
  pool.** Esplora, Electrum, BlindBit and RPC transaction tests,
  broadcasts and packages ran their script checks on the pool block
  validation uses, with no limit beyond the listeners' request caps. They
  now share one lane of half the script workers, at least one, so on a
  pool of two or more workers block validation keeps the rest.
  Peer-relayed transactions are not affected.
- **A peer that sends invalid headers is disconnected.** A `headers`
  message whose headers connect to our chain but fail the header checks
  (proof of work, difficulty bits, or a time at or below the median) was
  dropped without scoring the peer, so it could resend such batches
  forever and keep its slot. As in Core, that peer is now disconnected
  and discouraged; manual and `noban` peers stay. A time too far in the
  future is still not the peer's fault.
- **Esplora `/block-template` builds are shared and reused.** The cached
  template was dropped on every mempool change, and concurrent requests
  that missed it each built their own, so a few hundred parallel requests
  could keep every core busy. As in Core's `getblocktemplate`, a template
  is reused for a mempool change until it is 5 seconds old, and a request
  that finds a build running waits for it, holding no store-read permit,
  and shares its result.
- **Compact filter requests are served off the network threads.**
  `getcfilters`, `getcfheaders` and `getcfcheckpt` read up to 1,000
  filters (or 2,000 filter headers) from disk on the async worker that runs
  every peer session, so a few peers asking for large ranges could stall
  all P2P traffic. With `--block-filter-index`, those reads now run on the
  blocking pool under the header-work permit, and a peer past its send
  budget is not served.
- **An Electrum idle deadline survives a passive push.** A client that
  subscribed to one scripthash and then sent nothing was never closed: the
  50 ms scripthash tick and every tip or mempool push ended a select pass, and
  the next pass rebuilt the read timeout. One deadline now covers the
  connection; only a complete request line or a silent-payments history step
  clears it, so a slow scan is not cut mid-history.
- **An Esplora response has a minimum drain rate.** The no-progress deadline
  reset on any accepted write, so a reader that took a few bytes before each
  deadline held its socket and accept slot for as long as it chose. A response
  write may now spend at most the request-timeout grace plus
  `bytes-written / --esplora-min-drain-rate` (default 16 KiB/s; NixOS
  `services.rbitcoin.esplora.minDrainRate`) in stalled time. Server compute
  between writes is not counted.
- **The discourage list keeps recording when full.** Misbehaving
  addresses, rate-limit strikes and paused netgroups were kept in maps of
  at most 10,000 entries that ignored new keys once full, so one IPv6
  network could fill the list and nobody who misbehaved in the next day
  was kept out. A new entry at the cap now evicts the oldest, as Core's
  rolling filters do.
- **An oversized Electrum batch is refused before it is parsed.** A batch
  line was turned into a full JSON tree before the 345-item limit was
  checked, so a 1 MiB line of tiny items took about 16 MiB per connection
  before it was refused. The items are now counted without building
  anything, and a batch past the limit gets `batch too large` at once.
- **An Electrum batch holds at most 1 MiB of unwritten replies.** A batch
  ran up to half the blocking pool's reads at once, and the replies that
  finished waited in memory while the first one was written. A client that
  asked for a large transaction several times in one batch and read
  slowly held several copies of it per connection, which across many
  connections could take gigabytes. A finished reply that would take a
  connection past 1 MiB beside the others is now dropped and read again
  when its turn to be written comes.
- **A new block checks Electrum scripthash subscriptions with a set lookup.**
  Each block loaded the full history list of every subscribed script that
  had any history, to see whether the block touched it. One connection
  could hold 10,000 busy public scripts, and many connections could do the
  same, so every block cost millions of list entries. Each block's script
  hashes are now read once, shared by every connection, and a subscription
  is checked against that set without loading its history.
- **A new block restatuses only the Electrum outpoint subscriptions it
  touches.** Every block looked up and pushed every outpoint subscription
  of every connection, up to 10,000 each, so a few clients could turn each
  block into millions of store reads. Each block's created transactions
  and spent outpoints are now read from the store and cached for every
  connection, and only the subscriptions they touch are looked up and
  notified, with those whose mempool spender changed since the last
  notification (a pool lookup, no store read). A reorg, a skipped or
  missed tip, or a block that cannot be read still restatuses every
  subscription, and so does the tip after a status that could not be read.
- **An Electrum outpoint's confirmed-spent status reports the spending
  block's height.** It reported the current tip, so the status changed on
  every block without anything happening to the outpoint.
- **One Electrum connection runs at most 3 silent-payment history scans at
  once.** The process runs 32 scans, and each connection could subscribe
  16 addresses that scanned at the same time, so two connections could
  take every slot for hours and refuse everyone else. A connection's
  fourth and later subscribes are now accepted and scanned in turn with
  the slots its own scans finish with. Filling every slot takes 11
  connections instead of 2.
- **An empty `headers` message no longer runs a header job.** Each one
  cloned the peer's map of up to 8,000 parked headers twice, cloned its
  requested-block set, and waited for a header-pool permit that honest
  header sync shares. A peer could send empty `headers` in a loop to burn
  about a core. An empty reply now just answers the getheaders.
- **Slow Esplora uploads no longer hold request slots.** A `POST` took one
  of the `--esplora-max-inflight` slots before its body arrived, so clients
  that sent their bodies very slowly could hold every slot for the
  two-minute request timeout and lock everyone else out of Esplora. The
  body is now read first, under its own permit and a 30-second deadline,
  and only then does the request take a slot.
- **Esplora outspends look up a transaction once, not once per output.**
  `GET /tx/:txid/outspends`, and each transaction of `/txs/outspends`,
  resolved the transaction id again for every output before reading its
  spend. A transaction with tens of thousands of outputs made each request
  repeat that lookup per output. It is now resolved once and each output
  reads only its own spend.
- **An Esplora response write has a timeout.** A client that stops reading
  can no longer hold the connection and its accept slot. A write that makes
  no progress is cancelled at the request timeout, the same bound the
  internal history body uses. Electrum's writer uses its idle deadline over
  the whole write.
- **Messages sent during the handshake get the same size checks as after
  it.** Before `verack`, frames were decoded without the checks that
  refuse an oversized `headers`, inventory or transaction count before
  allocating, so a peer could make the node allocate for counts its
  payload could never hold. Such a frame now closes the connection, as it
  does after the handshake.
- **A history window reads spends per create, not per block.** An Electrum
  `get_history` with a `from_height`, or an Esplora newest page whose page
  bound fell within 8,064 blocks, read the inputs of every block in that
  window to find spends. A script with one output made every such request
  cost up to 8,064 blocks of reads. Those spends now come from the spend
  slots of the script's own outputs, so the work follows the script's
  create count, which `--max-sh-creates` already bounds.
- **Inbound eviction follows Core's `SelectNodeToEvict`.** When inbound
  slots were full, the peer to drop was predictable. Among equal netgroups
  the one with the lowest network prefix lost, and the netgroup protection
  favoured the lowest prefixes. A peer connecting from chosen networks
  could push out honest peers one by one. Netgroups are now ordered by a
  secret per-process key. A tie goes to the group with the newest member.
  Half of the remaining peers are kept by uptime, with a share reserved
  for onion, local, I2P and CJDNS peers, and up to 8 block-relay-only peers
  that send blocks are kept. The 10-minute refill wait for an evicted
  netgroup is unchanged.
- **More P2P item counts are checked against the frame before decode.**
  An `addr`, `addrv2`, `inv`, `getdata`, `notfound`, `getheaders`,
  `getblocks`, `cfheaders`, `cfcheckpt` or `getblocktxn` whose
  count needs more bytes than the frame has left is now refused before the
  decoder reserves memory for that count, as `tx`, `block`,
  `cmpctblock` and `blocktxn` already were. The peer is disconnected
  like for any oversize message. Core decodes the frame, fails at the end
  of the data, and keeps the peer (#1988).
- **A headers message no longer copies the peer's pending headers.** Each
  non-empty `headers` message cloned the sender's parked headers (up to
  8,000) several times, and each compact block once more. A peer that kept
  that map full and then sent one-header messages made every message cost
  those copies. The map now moves into the header job and back, and the
  batch is staged in place and undone. A message that evicts nothing costs
  its own headers. One that must make room in a full map still scans the
  parked headers once, as before.
- **Repeated handshake messages no longer flood the log.** A redundant
  `version` or `verack`, and every received `addrv2`, each wrote an INFO
  line, so peers could make the node log at their message rate. As in
  Core, these are now `p2p` debug lines, and an oversized `addrv2` is
  refused before it is serialized to count its bytes.
- **Replacement and cluster checks run before script checks.** A
  transaction that conflicts with the mempool but pays too little to
  replace it, or that would overfill its cluster, used to be refused only
  after its signatures and scripts were verified. A peer could resend such
  a transaction and make the node verify it again each time. Both checks
  now run first, as in Core, so the refusal costs no script work. A
  transaction that fails both is now reported with the replacement or
  cluster error, as in Core.
- **The recent-rejects filter no longer fills up.** It stopped recording
  after 4,096 rejected transactions until the next block, so a peer could
  fill it with cheap junk and make the node download and check every later
  rejected transaction again. It now holds up to 120,000 entries, as Core
  does, and drops the oldest when full.
- **A peer can no longer grow `bytesrecv_per_msg` without limit.** Every
  received command name got its own key, kept for the life of the
  connection, so a peer that sent made-up commands grew the node's memory
  by about a gigabyte an hour. A command outside Core's message list now
  counts as `*other*`, as in Core.
- **One replacement may conflict with at most 100 clusters, as in Core.**
  There was no limit, so one transaction could evict any number of cheap
  transactions it conflicted with, along with all their descendants, under
  the mempool write lock. A replacement whose conflicts sit in more than
  100 distinct clusters is now refused with `too many potential
  replacements` (Core `MAX_REPLACEMENT_CANDIDATES`).
- **REST can no longer take every store-read permit.** With `--rest`,
  each REST request held a permit from the store-read budget that
  Electrum, Esplora and RPC share while it built its reply, so a few large
  requests such as `/rest/mempool/contents.json` could stall every other
  store read. REST's reads now count against its own limit of that budget,
  as every API surface's do (see the store-read budget entry), and a
  budget of one still gives REST the only permit in turn.
- **TCP RPC clients can no longer lock out the local RPC socket.** The TCP
  listener and the unix socket shared one 256-connection cap, taken when a
  connection was accepted and before authentication, and a `401` kept its
  connection open. Anyone who could reach `--rpc-listen` could hold every
  slot without a password, so `rbitcoin-cli` (including `stop`) on the unix
  socket was refused. Each listener now has its own cap, and a `401` closes
  its connection.
- **RPC and REST replies have a write deadline.** A client that asked for
  a large reply (for example `/rest/block/<hash>.bin` with `--rest`) and
  then stopped reading kept the reply in memory and its connection slot
  for as long as it liked. As on Esplora, a reply write that makes no
  progress for 30 seconds now closes the connection, and so does a reply
  whose writes spend longer blocked, in total, than 30 seconds plus one
  second per 16 KiB written.
- **Transaction announcements share one global rate limit.** A burst of
  accepted transactions no longer queues one INV per peer. A count bucket
  (14 tx/s, 420 capacity) and a size bucket (20 kB/s, 50 MB capacity) release
  wtxids once for every peer; outbound peers refill both buckets at 2.5x.
  Excess transactions wait in one backlog per direction (inbound and
  outbound) instead of a per-peer queue, so a
  flood cannot multiply INV work by the peer count. A full bucket may
  overdraw to Core's -70 count / -50 kB size floor. Incoming INVs still
  handle each txid and wtxid once per message.
- **Inbound peers no longer win every transaction request.** The node
  asked the first peer to announce a transaction for it at once and waited
  up to a minute before asking anyone else, so an inbound peer that
  announced first and never answered could delay most new transactions by
  about a minute. As in Core, an inbound peer without `noban` is now asked
  only 2 seconds after its announcement, so an outbound peer that
  announces in that time is asked instead.
- **Block size and weight on an unstamped range are rebuilt once.**
  Esplora's block summaries fell back to rebuilding the whole block when a
  block's `txstat` rows were not stamped (ranges left by an older store),
  and nothing stamped them, so every request rebuilt it again. The rebuild
  now stamps the rows of an active-chain block, as `getblockstats` does.


- **One API surface can no longer take every store-read permit.** RPC,
  Electrum, Esplora, and BlindBit drew from `--store-read-budget` with only
  their request caps, so on a 4-core node three concurrent RPC calls, or a
  burst of Electrum or Esplora reads, held all three permits and every
  other API read waited. REST was already held to half the budget.
  JSON-RPC (long-polls and templates included), REST, Electrum, and the
  Esplora listener with BlindBit are now each sure of an even split of the
  budget among the surfaces the node serves (at least one permit, when the
  budget has one for each), and a busy surface borrows idle permits up to
  one short of the budget, or all of it when it is the only surface on. A
  freed permit goes first to a surface below its split, in turn when
  several are; running reads are not taken back, so a surface whose
  permits are lent out waits for them to finish. A surface that is off
  reserves nothing. With a budget of 1 (`--datadir-hdd`) the surfaces that
  wait take turns at the one permit.


- **Forwarded I2P and unmarked onion peers no longer lock each other out.**
  With `--i2p-accept-incoming`, `--listen-onion` without its own bind, or
  an onion `--external-ip` served by an operator's own Tor,
  every overlay peer reaches the P2P listener from the forwarder's
  loopback address. Eight unfinished handshakes there refused every later
  I2P or onion inbound, and one evicted overlay peer refused all of them
  for ten minutes. Loopback inbound on that listener now uses the shared
  `--max-inbound` limit and skips the netgroup wait, as the marked onion
  listener already did.


- **Non-handshake P2P frames are ignored before `verack` without
  decoding.** Before `version`, only `version` and `verack` are decoded.
  Before `verack`, only `version`, `verack`, `wtxidrelay`, `sendaddrv2`,
  `sendtxrcncl`, and `ping` are decoded (and feeler connections decode only
  `version`). Other frames are dropped by command without decoding their
  payloads; the version and verack waits log them at debug level, and the
  feeler does not (#1988).


- **A heavy address history no longer freezes every API read while it
  waits.** A request for a script above `--heavy-sh-creates` waited for
  the node's one heavy turn on a blocking-pool thread while holding a
  store-read permit. The pool is the core count and the budget one less,
  so a few concurrent big-address requests (the documented explorer
  setup with `--max-sh-creates 0`) stalled Electrum, Esplora, and every
  other API read. The wait now happens on the request's task with no
  thread and no permit held. Heavy joins still run one at a time.


- **A parked header chain is not walked again on the next message.** A peer
  could send 8,000 headers that do not connect, then one more header on
  that chain. Each later message walked every parked header and allocated
  a path through them. A header parked off any header this node has is
  remembered with that distance. The next message stops there, so it costs
  the headers it brought. Supplying the missing parent, while that parent
  is still unresolved, leaves marks already parked on it alone. A later
  page that reaches a header this node has drops those marks, including
  marks parked on a header in that page.


- **Built REST replies share a byte budget until they are written.** With
  `--rest`, slow readers could each hold a full verbose
  `/rest/mempool/contents.json` reply in memory, up to the 256-connection
  cap. A built reply now holds its bytes of a 64 MiB budget until it is
  written or its connection closes. A reply larger than the budget takes all
  of it, so one still goes out at a time. While the budget is spent, a new
  REST request is HTTP 503 `Work queue depth exceeded` before anything is
  built. Core has no such budget.


- **One network can no longer fill the SV2 template provider.** Eight
  silent clients used to hold every session, and since SRI pools are
  silent between shares no idle deadline can tell them apart. A netgroup
  (IPv4 `/16`, IPv6 `/32`) now holds at most 4 of the 8 sessions; the
  next connection from it is closed before the handshake and existing
  sessions are not touched, and the refusal logs at most once a second.
  A fifth client from one `/16`, such as miners behind one NAT or one
  tunnel endpoint on IPv4 loopback, is refused too.
- **An SV2 session gets a template's transactions at most twice.**
  Each `RequestTransactionData` reply serializes every template
  transaction. A third request for the same template is answered
  `RequestTransactionData.Error` `stale-template-id`, and the session
  stays open. The bound is per template and per session: a client that
  reconnects gets new templates, and asking for those serializes the
  same transactions again. The netgroup share above limits how many
  such sessions run at once.


- **`GET /tx/:txid/outspends` no longer costs several random reads per output, without limit.** It resolved the txid again and read each output's spender, spender txid and block status separately, for up to ~111,000 outputs in one request. It now resolves the txid once, reads the spent slots in one batch, and reads each spending tx's txid and each block's status once. Unpaged, it still answers every output, as Esplora does. An outspends reply over 10,000 entries, from this route or the bulk outspends routes, is built under the node's single heavy turn (the one heavy unpaged scripthash joins take), so only one such reply is built at a time and the others wait. `?start_index=N` (dialect) answers the 10,000 outputs from `N` without the turn. The bulk outspends routes take the same batched read. ([#1953](https://github.com/rbitcoin-org/rbitcoin/issues/1953))


- **A flooded or txid-only peer is now asked for a transaction later.** The
  node asked a peer for a new transaction at once, even when that peer
  already had 100 requests waiting for an answer, or announced it by txid
  while peers that relay by wtxid were connected. A peer that never
  answered could still hold a transaction back for up to a minute. As in
  Core, each of these adds 2 seconds to the wait before the node asks: a
  peer with 100 or more requests outstanding and no relay permission, and a
  txid announcement while a wtxid-relay peer is connected. They add to each
  other and to the 2 seconds a non-preferred peer already waits.

## [0.9.2] — 2026-11-12

### Highlights

- **A datadir that already connected the bad re-spend needs a re-sync.**
  IBD could connect a block that spent an output a lower block in the
  same write had already spent. After a disconnect, that output read as
  unspent. 0.9.2 does not connect that block. A store that already did
  keeps the wrong spent slot. Schema stays 27, so a 0.9.1 directory
  opens in place.
- **IBD no longer stops on a spend of a later block's transaction.** A
  valid block in front of that spend used to halt with "engine fault
  repeated" until restart. The bad block is marked invalid and IBD
  continues.
- **`submitblock` no longer caches a valid block as invalid when a
  sibling connects mid-check.** The check reads one tip. A competing
  block that lands during the check no longer leaves the submission
  `bad-txns-inputs-missingorspent` until restart.
- **A restarted `--prune-seqsigwit` node can reorg back.** It used to
  drop the block a peer sent and stay on the lighter branch until the
  next restart.
- **Silent-payment subscribe addresses decode.** The address includes
  the BIP-352 version: `sp1q` on mainnet and `tsp1q` on test networks,
  including regtest.
- **A signet datadir is recorded on first start.** `{datadir}/network`
  stores the network and its message start. A later start with another
  challenge refuses before the store opens. A 0.9.1 datadir has no
  marker. Start it once with its original `--signet-challenge`, or that
  first start is the one it keeps.
- **RPC auth schemes match in any case.** A crash can no longer leave
  an empty `rpc.token` that blocks the next start.
- **An I2P SAM reply with a non-ASCII character no longer panics the
  node at startup.**
- **`getindexinfo` lists the basic block filter index** when
  `--block-filter-index` is on.
- **`submitpackage` reports `other-wtxid`** when the txid is already in
  the mempool under another witness.
- **A lost outbound onion or I2P peer is replaced.** Stale-tip rotation
  no longer treats every overlay peer as one network group.

Thanks to @niteshbalusu11, @erskingardner, @w3irdrobot, @SovereignTechnology for changes in this release.

### Fixed


- **A datadir created for one signet no longer opens under another.** Every
  signet shares one genesis block, so the stored-genesis check let a datadir
  open under a different `--signet-challenge`, or under the default one.
  `{datadir}/network` now records the network and its P2P message start on
  the first start, and logs `datadir: no network marker in …; adopting …`.
  Once it exists, a start on another network or challenge refuses with
  `Wrong datadir for network?` before the store opens, before any peer, and
  before RPC serves.
- **Upgrade note for signet:** a datadir from before this release has no
  `network` file. Its first start after the upgrade records whatever
  network that start uses. A signet datadir can't be told apart by its
  genesis, so start it once with its original `--signet-challenge`.
  Started with another challenge first, it keeps that one and refuses the
  original from then on.


- **`getindexinfo` lists the block filter index.** With `--block-filter-index`, it
  now reports `basic block filter index` beside `txindex`, as Core does with
  `-blockfilterindex`: `synced` once the committed filters reach the tip, and
  `best_block_height` the last filtered height. `getindexinfo "basic block filter
  index"` answers that entry alone. Clients that check it before using
  `getblockfilter` or BIP157 peers no longer see the index as missing.


- **Consensus: IBD no longer halts on a spend of a later block's
  transaction behind a valid block.** When one write held a valid block
  and then a block spending a transaction that only a later block
  creates, the write was rejected, the valid block connected on its own
  retry, and the invalid block then halted IBD with "engine fault
  repeated" until a restart. Bitcoin Core rejects that block with
  `bad-txns-inputs-missingorspent` and carries on. The rejected write had
  already inserted its transactions into `tx.head` but did not record
  that, so the missing-parent check could not tell the index had caught
  up. A write now records its `tx.head` insert whether or not it is
  rejected, and the block is marked invalid
  ([089](docs/external_findings/089-missing-parent-verdict.md)).


- **A pruned node reorgs back onto a block it left.** With
  `--prune-seqsigwit`, a node that had restarted and then reorged away from
  a block kept saying it already had that block. It dropped the body a peer
  sent back and stayed on the lighter branch until the next restart. Core
  keeps the last 288 blocks on a pruned node and completes that reorg. The
  in-memory block cache now records the real height of each block, so a
  disconnect removes exactly the blocks it took off the chain, and a later
  connect no longer leaves the cache stuck on the old branch. Each
  disconnected block also leaves the set of best-chain hashes, not only the
  old tip.


- **A lost outbound onion or I2P peer is replaced.** The refill after a drop
  and the stale-tip rotation each dial one peer, and that one dial always went
  to clearnet. It now goes to an onion or I2P address when no outbound onion
  or I2P peer is live. While one is live, it stays on clearnet as before.
- **Stale-tip rotation no longer drops onion and I2P peers first.** It counted
  every onion and I2P peer as one network group, so with two of them it chose
  one of those before any clearnet peer. Each network now has its own groups,
  split by the first four address bits as in Bitcoin Core.


- **IBD no longer connects a block that re-spends a same-block spend after
  a rejected write.** When IBD merged two load batches into one write and
  that write rejected a block that spent an output a lower block in the
  write had already spent in its own block, the one-block retry connected
  the bad block. If that block was later disconnected, the output read as
  unspent (`gettxout`, Electrum, Esplora, mempool admission) and another
  re-spend connected. The archive's spent slot for an output spent inside
  the write now names the first spender in chain order, not whichever map
  entry came last. A store that already connected such a block keeps the
  wrong slot; re-sync it.


- **RPC auth schemes match in any case.** `Authorization: BEARER …` and
  `basic …` are accepted, since RFC 9110 makes auth schemes
  case-insensitive. Before, only `Bearer`/`bearer` and `Basic`/`basic`
  passed.
- **An empty RPC token file no longer blocks start.** A crash between
  creating and writing `rpc.token` left a zero-length file, and every later
  start failed with "empty". The node now replaces a zero-length
  `rpc.token` with a new token. A new token is written whole to a
  sibling file, synced, and renamed into place, so a crash can no longer
  leave a partial token that later starts accept.


- **An I2P SAM reply with a non-ASCII character no longer panics the node.**
  The SAM key-value parser sliced a reply token at the key's byte length, so a
  multi-byte UTF-8 character across that index panicked at startup. It now
  skips that token (#1361).


- **`blockchain.silentpayments.subscribe` returns a valid address.** The
  `address` in the result left out the BIP-352 version character, so it
  was one character short and did not decode. It now starts `sp1q` on
  mainnet and `tsp1q` on every test network. Regtest used `sprt`, which
  is not a BIP-352 prefix.


- **`submitblock` no longer marks a valid block invalid when a competing
  block connects during its input check.** The check read spentness at the
  live tip on every input. A sibling from a peer that connected mid-check
  and spent one of the same coins made the submitted block
  `bad-txns-inputs-missingorspent`, cached invalid until restart or
  `reconsiderblock`, and its children were `bad-prevblk`. The check now
  reads the tip once and reads every input at that height. Its reject
  stands only if the tip is unchanged and no block was disconnected while
  it ran (a reorg undone before it finished counts). Otherwise the block
  takes the serialized accept path, and an equal-work sibling is
  `inconclusive`, as in Core.


- **`submitpackage` reports `other-wtxid`.** A member whose txid is already
  in the mempool under another witness now returns Core's
  `{"txid", "other-wtxid"}` entry naming the live wtxid, instead of fee and
  size fields.

## [0.9.1] — 2026-11-10

### Highlights

- **Opening a data directory with 0.9.1 is one-way.** Any open rewrites
  `store/meta` to schema 27, whether or not `--prune-seqsigwit` is set.
  The table bytes stay as they were. A 0.9.0 binary will not open that
  directory.
- **`--prune-seqsigwit` now drops witness history.** The flag keeps
  scriptSig and witness for the last 288 blocks and deletes the rest of
  `seqsigwit.body`. A directory that 0.9.0 already marked pruned is
  rewritten into that window, and then the old body is freed. Later
  blocks do not grow that file.
- **Silent-payment tweaks can run on that prune.** Turn `--sp-tweaks` on
  before taproot, or later once the index covers every height the cut
  will drop. Sealed rows still serve. A scan that cannot read a height
  returns that error.
- **Wallet services stay off Tor and I2P unless you ask.** Electrum and
  Esplora are no longer published from `--tor-control` or
  `--i2p-accept-incoming` alone. Set `--electrum-onion`,
  `--esplora-onion`, `--electrum-i2p`, or `--esplora-i2p`. Saved keys
  are kept. A switch without its overlay, or without a TCP listener on
  `127.0.0.1` or `0.0.0.0`, refuses to start.
- **Names behind a proxy are no longer looked up on the host.**
  `--connect` and `addnode` hostnames go to the SOCKS proxy.
  `--only-net onion` does not query clearnet seeds. I2P tunnels use the
  router default of three hops.
- **A bad Tor onion key stops startup.** An `ADD_ONION` reply and a
  saved `onion/*.priv` key must be a v3 service id and an `ED25519-V3`
  key of 64 bytes. Remove the named file to generate a new key.
- **`estimatesmartfee 1` answers as target 2 until the mempool is busy.**
  Electrum `blockchain.estimatefee 1` does the same. Once flow is full,
  target 1 is the 1-block quote. Electrum target 0, `estimaterawfee 1`,
  and Esplora key `1` stay on the 1-block quote.
- **A memory limit bounds the worker pools.** On Linux, the scripthash
  build and the transaction-head rebuild use the smaller of host memory
  and the cgroup limit (`MemoryMax=`, `docker --memory`).
- **NixOS can set the operator flags.** Peering, mempool, RPC, indexes,
  and Tor control are `services.rbitcoin` options. Wallet onion and I2P
  forwards pass the new switches only when that listener is enabled.
- **`cargo install --locked` matches this release.** The 0.9.0 tag left
  the lock at 0.8.99. This tag's lock names 0.9.1.

Thanks to @erskingardner, @botcount for changes in this release.

### Added


- **The NixOS module accepts the operator flags.** Peering, mempool, permission, index, RPC, signet, and notify settings are `services.rbitcoin` options. `p2p.maxInbound` defaults to 200 and omits `--max-inbound` at that value. `netPermissionBind` requires `p2p.listen`, is refused with `trustPeer`, and its port is opened when `p2p.openFirewall` is set. `rpc.tokenFile` and `rpc.workQueue` require an RPC listener. `esplora.hiddenService` requires `esplora.enable`. `electrum.hiddenService` requires `electrum.enable`. When an onion flag implies Tor control, the module enables `services.tor`, listens on `127.0.0.1:9051`, and writes a group-readable cookie at `/run/tor/control.authcookie`. A custom cookie must be a file in `/run/tor` or `/var/lib/tor`, because the tor unit cannot write anywhere else. The `tor` group uses the NixOS tor gid. `p2p.listenOnion` requires `p2p.maxInbound` above 0. `apiLog` outside the datadir is writable. The datadir, cold datadir, log, token, and socket paths are refused when they would take ownership of a system directory such as `/`, `/run`, `/tmp`, `/srv`, `/var`, `/var/log`, or `/var/lib`, or of another service's tree such as `/run/tor`, `/var/lib/tor`, `/var/lib/i2pd`, `/run/systemd`, or `/nix/store`. A `--connect` or `--trust-peer` address in `fc00::/8` requires `cjdns.reachable`. `onlyNet` onion requires `proxy` or `onionProxy`, and `onlyNet` i2p requires `i2p.sam`. `esplora.blockTemplate` and `esplora.socketPath` require `esplora.enable`. `ExecStart` writes each `%` as `%%`, so systemd leaves `%s` in `alertNotify` and `startupNotify` for the node. `extraArgs` remains for `--conf`, test knobs, and secrets that must stay off argv.


- **`--sp-tweaks` can run beside `--prune-seqsigwit`.** Turn it on before
  taproot, or later once every height from that origin through the dropped
  range is sealed or still in the last 288 blocks. Prune can be turned on
  after the index is built when the index covers every height the cut will
  drop. Sealed rows keep being served from the index. A pruned
  `blockchain.tweaks.subscribe` reads an unsealed tip from the keep window.
  A confirm batch does not delete a witness until that height's tweak row
  is sealed, and only through the tip whose flush has landed. A crash that
  cut the witness stem before saving the prune height is treated as those
  heights already dropped. A silent-payment scan that cannot read a
  height returns that error and does not report the scan finished.


### Changed


- **NixOS module eval is its own CI job.** `nixos-module-eval` starts with `pread` and `rust-forward`, after `qc` and `test`, and does not gate `coverage`. It does not block merge until the Protected ruleset names that check. Assertion and argv checks evaluate the rbitcoin module without a full NixOS system for each case. The unix-socket argv is checked against a real NixOS `ExecStart`.


- **`--prune-seqsigwit` keeps scriptSig and witness for the last 288 blocks.**
  Turning the flag on removes the rest of `seqsigwit.body`, and later blocks
  do not grow that file. That cut logs the size it freed. Opening a datadir that 0.9.0 already pruned rewrites
  those 288 blocks into the new window and then frees the old body. Opening
  any datadir, pruned or not, updates the store to schema 27. A 0.9.0 binary
  will not open it.


- **Electrum and Esplora go on Tor and I2P only when asked.** Before, a
  listening Electrum was always published as an onion once `--tor-control`
  was set, Esplora too unless `--esplora-onion=0`, and `--i2p-accept-incoming`
  gave both their own I2P destination. Now each is a switch, **off by
  default**: `--electrum-onion`, `--esplora-onion`, `--electrum-i2p`,
  `--esplora-i2p` (config `electrum_onion=`, `esplora_onion=`,
  `electrum_i2p=`, `esplora_i2p=`). `--i2p-accept-incoming` is P2P only.
  **Upgrading:** a node that relied on `--tor-control` or
  `--i2p-accept-incoming` alone to publish its wallet services stops
  publishing them until the matching switch is set; the saved keys under
  `onion/` and `i2p/` are kept, so the addresses come back unchanged. A
  switch needs its overlay (`--tor-control` or `--i2p-sam`) and a TCP
  listener on `127.0.0.1` or `0.0.0.0`, or the node refuses to start.
- **NixOS.** `electrum.hiddenService` now passes `--electrum-onion` (it had
  no effect before), and new `electrum.i2p` / `esplora.i2p` pass the I2P
  switches. A NixOS node that set `tor.control` or `p2p.listenOnion` without
  `hiddenService` no longer publishes its wallet onions.


### Fixed


- **Worker pools respect the cgroup memory limit.** The scripthash extract
  and `tx.head` rebuild sized their workers from host `MemAvailable`, so a
  node under systemd `MemoryMax=`, `docker --memory`, or a Kubernetes limit
  could start more workers than the limit allowed and be OOM-killed during
  the first scripthash build. On Linux the probe now takes the smaller of
  `MemAvailable` and the cgroup v2 headroom. Reclaimable page cache counts as
  headroom, so a cgroup full of file cache after IBD still gets its workers.


- **`estimatesmartfee 1` and Electrum `blockchain.estimatefee 1` answer as
  target 2, like Core, until mempool flow is warm.** Before flow fullness
  reaches 1, the 1-block quote still blends in the cold 99.9% history: on
  signet, where flow rarely warms, it was ~76x the 2-block rate.
  `estimatesmartfee 1` then reports `"blocks": 2`. At full flow, target 1
  is the warm 1-block quote. Electrum target 0 stays the 1-block quote.
  `estimaterawfee 1` and Esplora `/fee-estimates` key `1` keep the 1-block
  quote, as Core's `estimaterawfee` does (#1437).


- **`--locked` builds work again** (#1448). `Cargo.lock` still listed the
  workspace crates at `0.8.99` after the 0.9.0 cut, so `cargo build --locked`
  and `cargo install --locked` refused the lock. The lock now names the
  workspace version. The `qc` job now runs `cargo metadata --locked`, so a
  release bump that leaves the lock behind fails CI.


- **`--proxy` now resolves `--connect` and `addnode` names.** The node
  hands the name to the SOCKS proxy (address type 3). Before, the OS resolver
  looked it up first, so clear-text DNS queries for the peer left the host
  outside the proxy, again every two seconds while the dial failed. The
  name is also the key of its session now: a redial pass no longer opens a
  second session to a name that is up, two names on one port stay apart, a
  `--trust-peer` hostname's session is the trusted one, a `--connect`
  name is dialed by catch-up and tip-follow, `disconnectnode` takes the
  name `getpeerinfo` lists as `addr`, and a peer reached by name is told the
  onion address we listen on, as a proxied IP peer is. Past 1024 distinct
  proxied names a new one is refused instead of sharing one key (#1348).
- **`--only-net onion` no longer asks clearnet seeds.** With no IPv4 or
  IPv6 reachable, the node sends no DNS seed query, local or through
  `--proxy`, and adds only the fixed onion seeds. Before, it looked up the
  seed hostnames anyway and dropped the answers. With `--proxy` it added no
  fixed seeds at all, so it had no first peer (#1348).
- **The I2P session uses the router's tunnel length.** The node no longer
  sets `inbound.length=1 outbound.length=1` in `SESSION CREATE`, which made
  one-hop tunnels. The router default (three hops) applies, as in Core
  (#1348).


- **A release cut updates `Cargo.lock`.** `--minor`, `--major`, `--patch`,
  and `--dev-next` rewrite each workspace crate's version in the root lock
  and in the `fuzz` and `script-oracle` locks. A crate that is not a
  workspace member keeps its version, including one that happens to use the
  same version string. A quoted `name version` dependency spec moves with
  that member. `third_party` locks are left alone. The cut fails when the
  lock was not already on the pre-cut version, so a stale lock is not
  committed as the new version. `./scripts/release.sh` refuses the tag
  unless the lock matches. The 0.9.0 cut left the workspace crates at
  `0.8.99`, so `cargo build --locked` failed. `release-gate` rejects a lock
  that still names the old version.


### Security


- **A forged Tor control reply can no longer plant an onion key or address.**
  The node checks each `ADD_ONION` reply before it saves or advertises
  anything. The `ServiceID` must be a valid v3 onion address. A `PrivateKey`
  must be `ED25519-V3:` followed by Base64 of 64 bytes. A saved
  `onion/*.priv` key gets the same check before it goes into `ADD_ONION`, so
  a key with a space or a line break cannot add arguments or a second
  control command. A bad saved key stops the start with an error that names
  the file to remove. Port of bitcoin/bitcoin#36142 (#1475).

## [0.9.0] — 2026-11-06

### Highlights

- **The consensus rules have been reviewed since 0.8.** This code was
  used to add a rule and tighten others in Hornet's written rules. It
  was compared with Rob Hamilton's btc-lean description of Bitcoin's
  rules, and that comparison helped specify those rules more completely.
  Matt Corallo attempted to prove that the compiled code matches
  Bitcoin. The rules held up. A split from Bitcoin Core on mainnet is
  very unlikely. Signed release files and a support window remain the
  plan for 1.0.
- **0.9 is easier to install, and a 0.8 data directory still opens.**
  This release adds a Linux ARM build and a container image:
  `docker pull ghcr.io/rbitcoin-org/rbitcoin:0.9.0`. The tag has no
  leading `v`. A 0.8 directory opens unchanged. A 0.7 directory is
  upgraded on open. A directory from 0.6 or earlier is refused: delete
  it and sync again. Do not open an upgraded directory with an older
  release.
- **Mainnet skips historical script checks through a later block.** The
  default is block 966143, the same block Bitcoin Core 32.1 uses. 0.8
  stopped at block 840,000. The node still checks that inputs exist,
  have not been spent twice, and that the fees are correct. Set
  `--milestone 0` before the first sync to check every historical
  script. Changing that setting later does not recheck blocks already
  stored. Signet still checks every script. `--network testnet4` is
  new, and it also checks every script.
- **Wallets that use Bitcoin Core's interface can publish again.** The
  fee cap on `sendrawtransaction` is interpreted the same way Bitcoin
  Core interprets it. LND was sending `0.1` and having the transaction
  rejected. Broadcasting a transaction that is already confirmed, and
  still has an unspent output, returns `-27` instead of "missing
  inputs." A missing or already-spent input returns `-25`. A request
  for an unknown transaction returns `-5`.
- **Electrum and Esplora answer a page of address lookups together.** A
  batch of history requests no longer runs one address at a time.
  Clients can also request history as of a specific block without
  negotiating a special protocol version.
- **The node is harder to identify from network traffic.** An encrypted
  connection begins with a random amount of extra data, as Bitcoin Core
  does, rather than a fixed length. A private broadcast uses new peers,
  omits this node's name from the first message, and does not connect
  directly over the clearnet.
- **A crash during sync is less likely to leave a damaged tip.**
  Startup repairs a tip that was only partly written. A data directory
  for another network is refused. If the address index has no progress
  mark, it is rebuilt from blocks already stored. SIGHUP, SIGUSR1, and
  SIGUSR2 shut the node down cleanly, as Ctrl+C and SIGTERM do.
- **macOS sync is faster.** Reads of the data directory no longer pass
  through a single lock. The previous path was about 20% slower on a
  signet sync. It remains available with `RBITCOIN_IO=pool`.
- **Fee estimates remain useful when the mempool is busy.** A near-term
  target no longer falls back to the minimum relay fee when every
  higher rate is already full. The estimate is at least the mempool's
  minimum fee. Block templates order transactions as Bitcoin Core does:
  a transaction together with the unconfirmed parents it depends on,
  ranked by their combined fee rate.
- **An arbitrary peer cannot force a compact-block rebuild.** Only a
  peer this node selected for compact blocks can send one the node did
  not request. From any other peer, that message is treated as a header
  announcement. Once this node has the block, it can send the compact
  form to those peers immediately.
- **Trusted-peer mode follows one peer and still checks the rules.**
  `--trust-peer` connects only to that address. It is not a faster way
  to sync. Listening, seed nodes, and every other peer stay off. Some
  failures from that peer are accepted and written to the log, including
  a script failure. Proof of work, the required difficulty, and a block
  body that does not match its header are still rejected. Transactions
  and blocks you submit yourself are still checked in full. Do not point
  a wallet at this node unless you accept that peer.

### Changed

- **BIP324 handshakes include random-length garbage, as Core's do.**
  BIP324 lets each side send up to 4095 random "garbage" bytes after its
  public key. The point is that the start of an encrypted connection has
  no fixed length a network observer could match on. rbitcoin sent none,
  so every v2 connection it opened or accepted started with exactly 64
  bytes and finished the handshake in exactly 100 bytes per side. Someone
  who only watches traffic (an ISP, or anything on the path, without
  connecting) could therefore spot rbitcoin's v2 connections and tell an
  rbitcoin node from a Core node, whose openings vary in length. Each
  side now sends 0 to 4095 random bytes, as Core's
  `GenerateRandomGarbage` does. Peers see no other change. Decoy packets
  stay off, as in Core.


- **One thread writes each in-memory chain table.** Confirm, accepting a tip block, and startup are the writers. Clearing archived bodies waits until the in-flight tip flush finishes. A block body can still be appended while that flush runs. If the block is then rejected, its header range is stored after the flush, so a retry still finds the body. Sync of that chain data to disk stays on its own thread, about every 10 minutes. The in-memory tables still flush once per confirm batch.
- **Readers of those tables do not take a lock.** A reader that overlaps a write retries, and it does not observe a new length before the bytes are stored. Growing a table keeps the previous buffer until readers finish with it. The transaction-id bitset is one 256 MiB reservation. Growth commits the used prefix and does not keep a retired copy.
- **A script-check wave is not finished while a worker still holds a chunk.**
- **A disk-only append publishes its length after the bytes.** A reader that sees the new length does not read zeros. A read that races a shorten is empty when the index is past the new length.


- `rbitcoin-cli --rpc-url` takes `host:port` (plain HTTP). A scheme, path, or
  userinfo is rejected, including `https://`, which used to be stripped and
  then dialed without TLS. A numeric host must be a strict IP. Leading zeros,
  short quads, and hex forms are rejected so the bearer token is not sent to
  the address `getaddrinfo` would rewrite them into.


- **Unsolicited compact blocks are reconstructed only from high-bandwidth
  peers.** As in Core
  ([bitcoin/bitcoin#32606](https://github.com/bitcoin/bitcoin/pull/32606)),
  a `cmpctblock` this session did not ask for is reconstructed only when we
  sent that peer `sendcmpct(1)`. From any other peer it is a header
  announcement: the header is stored, and a block that path makes
  fetchable is asked with a full-block `getdata`, with no `getblocktxn`
  and no mempool walk. A
  `cmpctblock` from a peer that never sent `sendcmpct` version 2 is
  ignored, as one already was under `-blocksonly`.


- **Consensus rules no longer open the store.** `rbitcoin-consensus` decides header, block, and transaction accepts and rejects from bytes and caller facts. `rbitcoin-query` loads rows, writes Class A, Class C, and spend annotations, and calls those functions. A disk, io_uring, or cancel fault stays a pipeline error and is not cached as an invalid block.


- **Default milestones match Bitcoin Core 32.1.** An omitted `--milestone` on mainnet anchors block 966143 (`00000000000000000000748969ec33043c0e52a763c6dd5193861f559f2c72e3`) and on testnet3 anchors block 5128859 (`00000000b318a3703d14a844c55ef507f4c2fc8f8766e24271fd43c180c51637`), Core’s `defaultAssumeValid` blocks. `--min-chain-work` defaults remain Core 32.1 `nMinimumChainWork` on mainnet, testnet3, and testnet4. Signet and testnet4 still check every script. The skip is still the two header-path lookups. It is not Core’s assumevalid predicate.


- **Unknown version bits follow BIP 323.** Only bits 0–4 can raise
  "Unknown new rules activated". Higher bits stay quiet.
- **A block-relay-only peer's transaction `getdata` is ignored.** The node
  does not send the transaction and does not answer `notfound`.
- **A `sendcmpct` announce byte other than 0 or 1 disconnects that peer.**
- **`-blocksonly` ignores an incoming compact block,** including one it
  asked for as a full block. It still serves compact blocks.
- **`getblocktxn` is sent only to a high-bandwidth peer,** or for a block
  this node already asked for, and only after that peer sent `sendcmpct`
  version 2. A compact block whose transactions are already in the message
  is still checked. Bad proof of work still disconnects.
- **A filtered-block `getdata` disconnects the peer.** `NODE_BLOOM` is off.
- **`--external-ip` accepts a v3 onion.** It is listed in
  `getnetworkinfo` local addresses. That does not make onion reachable.
- **`estimatesmartfee` takes an `options` object.** `fee_rate_estimator`
  and `verbosity` are checked. The feerate stays the 10-minute product.
- **`echojson` is the same probe as `echo`.**


- **macOS reads with libc pread by default.**
  The worker-pool session handed every read to a pool thread through one
  shared lock. In signet IBD that cost more than the reads: about 20% slower
  end to end with a warm or cold cache, and four times the system CPU.
  `RBITCOIN_IO=pool` still opens the pool session. Linux and Windows are
  unchanged.


- The script-wave thread parks when it is not publishing a batch. It no longer runs signature checks beside the script workers.


- **`RBITCOIN_CLASS_C_INRAM_MAX_MB` is ignored.** `confirmed` and `header_txs_*` stay in RAM up to 256 MiB, then on disk. `strong_tx` stays in RAM.


- **IBD drops the decoded block from a create pin once Class A commit finishes.** Later spends still hit the retained outputs.


- **P2PKH verification keeps one copy of the signature and pubkey.** A write batch that spends two outputs of one in-window create widens the checked vout list without copying those scripts. A sparse pin that lists a vout and has no script for it still takes the other batch's record.


- **Mainnet headers are no longer rejected by historical checkpoint hashes.** Bitcoin Core v31.1 does not enforce `mapCheckpoints`. A header at one of the old heights (through 295000) is still rejected when its timestamp is more than two hours ahead of the node clock. Otherwise it is accepted when its parent, median time, version, `nBits`, and proof of work are valid. Initial-download lookahead checkpoints in `header.adopt` are unchanged.


- **`RBITCOIN_TX_HEAD_BITS` is ignored.** A new `tx.head` uses the layout width: 16 bits for a tiny store, 25 otherwise.


- **Electrum `asof:` needs no dialect.** A trailing `asof:<blockhash>` on
  `get_history`, `get_balance`, `listunspent`, `transaction.get` and
  `get_merkle` answers as of that block on any negotiated protocol. It was
  refused unless the connection had negotiated `1.4.2-asof`, which also held
  that connection to 1.4.x shapes, so a 1.6 client could not use as-of. Clients
  that negotiate `1.4.2-asof` keep working unchanged.


- **Electrum batches answer read-only items concurrently.** A batch
  line ran its items one after another, so a 100-address `get_history`
  page cost the sum of 100 lookups. Read-only items (scripthash history,
  balance, unspent and mempool, transaction and header reads, fee
  estimates) now run up to half the node's blocking pool at once per
  connection (2 on a 4-thread pool), so block decode and mempool accept
  keep the other half, and still land in request order. Each reports its
  own dispatch time to the API log and metrics. A subscribe, unsubscribe
  or other stateful item waits for the reads before it and runs alone.
  Slot `i` is written before read `i + window` starts, so a client that
  stops reading still stops the work (#1174).
- **One heavy scripthash join at a time.** An unpaged Electrum or Esplora
  join with more than `--heavy-sh-creates` creates (conf
  `heavy_sh_creates=`, NixOS `services.rbitcoin.heavyShCreates`, default
  10000, `0` off) now waits until no other such join runs anywhere on the
  node. One join near a raised `--max-sh-creates` can peak above 2 GiB,
  and a batch or a few connections could start several at once. Lighter
  joins stay parallel.


- **`getmininginfo` names its tip and the next block's work.** It returns
  `bestblockhash` from the same tip read as `blocks` and `bits`
  (bitcoin/bitcoin#36081). `next` now has the bits, target, and difficulty
  the next block must meet, as in getblocktemplate, not the tip's.
  `currentblockweight` and `currentblocktx` describe the last block a
  template, `generate`, or `generateblock` assembled, not a fixed empty
  block. `difficulty`, `next.difficulty`, and `networkhashps` print at
  Core's 16 significant digits.


- **Transaction-id lookup during initial download reads the open `tx.head` segment from a shared memory map.** A probe no longer reads a 4 KiB page per key. Each slot also stores a short fingerprint of the id, so most misses skip the full id read. Signet initial download on a Mac mini ran about 20% faster. Sealed segments are unchanged.
- **`tx.head` metadata is version 2.** An existing head opens as before. The first open writes fingerprints into the open segment and records that. A downgrade to a binary that expects version 1 rebuilds `tx.head` from the chain data.
- **`tx.head` slots are 4 bytes.** The 8-byte width is gone. There is no env override for the width.


- **Hex failures use hex-conservative's own text.** Electrum, RPC id
  parsing, Esplora broadcast, and `decodescript` no longer rewrite those
  errors into `invalid hex digit`, `odd hex length`, or `must be 32 bytes
  hex`. Esplora still prefixes `invalid hex`. A short non-hex id is the
  library's length error.


- **I2P SAM sessions request leaseset encryption types `6,4`.** As in Core
  (bitcoin/bitcoin#35696), `SESSION CREATE` sends
  `i2cp.leaseSetEncType=6,4` (ML-KEM-768 hybrid, then ECIES-X25519) instead
  of `4,0`. ElGamal (type 0) is dropped. Java I2P routers older than 2.10.0
  reject type 6 and fail the session; upgrade the router. i2pd ignores
  unknown types, and has supported type 6 since 2.58.0. The node no longer
  talks to I2P peers whose leasesets offer only ElGamal (Core before
  v26.1).


- **IBD in-flight outputs keep a 50 MiB floor.** The allowance is the
  larger of 50 MiB and the room left under 1 GiB after every other
  accounted byte. The window grows one step only when a prune would drop
  packs. When that room is already under 50 MiB, the floor still applies,
  so the accounted total can pass 1 GiB. The 1 GiB release of older
  outputs does not count this floor.
- **Each IBD block-download connection keeps one 4 MiB ciphertext buffer**
  for the life of that reader and decrypts into a buffer sized to the
  message. Tip-follow connections allocate ciphertext per packet and do
  not keep that buffer.


- **The scripthash index thread starts when that index is at the tip.** With `--sh-index`, a head that is already durable starts it before catch-up. A catch-up that has to build the index starts it only after that build. It stays down when the build is cancelled or fails, and when the index is off.
- **Heavy CPU leaves the blocking pool for the script workers (`rbtc-scripts-*`).** That is a heavy v2 encode, compact-block short ids after the body is in hand, and an Electrum or Esplora JSON body of at least 4 KiB, including `GET /block-template`. Shorter encodes stay on the caller. Block and header decode stay on the blocking pool. Block templates still send `cache-control: no-store`.
- **A panic in one script job does not kill the worker.** A JSON encode that is dropped is an error, not `{}`. A compact-block encode that is dropped is a peer protocol error, not a fallback to headers.
- **Initial-download tip flushes share one thread.** Tip mode still flushes on the thread that accepts the tip.


- **IBD overlaps each batch's tip flush with the next batch.**
  The fsyncs that make a write batch's tip durable now run on a helper
  thread while the next batch is archived and checked. A crash can lose one
  more batch, which is downloaded again. A failed tip flush stops block
  confirmation until restart.


- **Catch-up waits for peers instead of exiting.** A node that still has catch-up indexes no longer stops when every peer is gone. It used to give up after the initial dial waves (`no peers connected`) or after four empty redial rounds in the middle of catch-up (`all peers dead mid catch-up`), then exit with `restart to resume IBD`. Behind a SOCKS proxy that restarts, those rounds were refused within milliseconds, so the node exited before the proxy came back.
- **Empty rounds back off, and only shutdown stops the wait.** The pause is 1 second, then 2, 4, and so on up to 60 seconds. A node whose indexes are already at the tip still hands a peerless catch-up to tip follow. That supervisor's one-wave retry of a stale tip still returns on its own clock.
- **An empty address book stays in catch-up while discovery is still in flight.** Proxy seed names are queued again, and dialing resumes when a target appears. The process does not exit, and it does not enter tip mode on a partial chain.
- **RPC starts before a catch-up that may wait.** `stop`, `addnode`, and status stay available during the wait.


- **A missing fact is no longer treated as success, or as the peer's fault.** Output amounts stay unsigned after they are decoded. A confirm or index step that was promised a row and does not have it fails that step. It does not skip the row, zero it, or blame the peer.


- **IBD keeps recent in-flight outputs while the accounted heap is under 1 GiB.**
  A lookup wave that would drop outputs retains 64 more blocks below the
  normal drop. Over 1 GiB, each wave releases 64 blocks. That line counts
  the accounted heap other than the in-flight pin floor (body queue, write
  locations, hash index, height fence, confirm wire, and fuse/MPHF/Class C
  heap), not a separate `ibd: sizes` line. The pin floor can carry the
  total past 1 GiB.


- **Isolated broadcast picks fresh peers for each transaction.** It used
  to send every one of your transactions to the same first two addrman
  peers, which tied them together. Each transaction now draws a network
  and then a peer in it at random, as Core's private broadcast does.
  Only networks reachable through the proxy are drawn.
- **Isolated broadcast sends a VERSION that does not identify the node.**
  It used to send this node's user agent, clock, service bits, and
  relay flag, then `wtxidrelay` and `sendaddrv2`. It now sends Bitcoin
  Core's private-broadcast VERSION (no services, time 0, no addresses,
  `/pynode:0.0.1/`, height 0, relay off) and nothing else before
  `verack`. A peer whose own VERSION turns relay off is skipped, as Core
  does. Ordinary peers see the same handshake as before.


- **A private broadcast ends when the transaction comes back.** The node
  used to stay silent toward ordinary peers after the network already had
  the transaction, so it stood out. When a normal peer sends that
  transaction back, the private broadcast ends and the transaction is
  announced on the normal timer. A txid announcement from a wtxid-relay
  peer is ignored for every transaction, whether or not this node already
  has it. If the first peer does not send the transaction, the next
  standing peer who announced it is asked. Inbound peers wait 30 seconds
  from that echo, not from submit.


- **Isolated broadcast waits for the peer to take the tx.** It used to
  send `tx` and close straight away, so the peer could drop it and the
  node never knew. It now offers the tx with `inv`, sends it when the
  peer asks with `getdata`, then waits for `pong` after a `ping`, as Bitcoin
  Core's private broadcast does. A peer that never asks, or never answers
  the `ping`, counts as a failed send.


- **A listener that cannot bind stops the node.** A busy `--rpc-listen`,
  `--electrum-listen`, `--esplora-listen`, or `--sv2-tp-listen` port, or an
  `--rpc-socket` directory that cannot be created, used to log a warning
  while the node kept running without it. A busy RPC port also took the
  unix socket down. The node now exits 1 with
  `configuration error: <name> start: …`, as `--health-listen` and
  `--listen` already did. `/readyz` no longer has a `not listening` reason.


- **Mainnet runbook.** `docs/operator/mainnet.md` is the runbook.
  `docs/experimental-mainnet.md` only points there. Status text no longer
  tells operators to treat mainnet as early or to run signet first. A
  consensus split is vanishingly unlikely. 1.0 remains the release planned
  for further hardening, a support window, and signed release binaries.
  The default milestone skip is unchanged: two header-path lookups, and
  stored minimum chain work is not that gate.


- **IBD keeps a `--connect` peer that stalls block download, as in Core.**
  As in [bitcoin/bitcoin#34743](https://github.com/bitcoin/bitcoin/pull/34743),
  a `--connect` or `--trust-peer` peer that trips the IBD stall check is no
  longer disconnected and its address is not cooled. When another
  connected peer could fetch its blocks, its block requests go to the
  other peers, and it is sent no block `getdata` for two minutes on the
  node clock, then it is asked again. INFO `ibd: Pausing block downloads
  from stalling manual peer=<id> for 120 seconds` marks the pause. With no
  such peer (a sole `--connect` or `--trust-peer`, or every other peer is
  paused), it keeps its requests and is not paused, and the stall check
  looks again after another 30 seconds. If every peer still taking block
  requests leaves while a peer is paused, the pause ends at once (INFO
  `ibd: Resuming block downloads from manual peer=<id>: no other peer
  takes block requests`) instead of after two minutes. If a paused peer
  then sends the blocks it was released from, they are accepted (or
  dropped as duplicates) and do not count as unsolicited. Any other
  stalling peer is still disconnected.
- **An IBD peer's answer to a block it was asked for is not unsolicited.**
  When another peer's copy landed first, or the request was moved off a
  paused peer, a later answer from the peer that was asked counted against
  the 16 MB/s unsolicited cap, and a fast peer could be disconnected for
  it. For two minutes after its request is withdrawn, that answer is now
  taken as a body and dropped if it is a duplicate, as in Core.


- **`maxfeerate` is Core BTC/kvB.** `sendrawtransaction`,
  `testmempoolaccept`, and `submitpackage` read it as a BTC/kvB number or
  string, like Core. LND sends `0.1` there and could not publish a funding
  or cooperative-close transaction (`-8 maxfeerate must be an integer
  sat/vB`). The default is still 0.10 BTC/kvB (10,000 sat/vB) and `0` is
  still unlimited. `1` BTC/kvB or more is `-8`, so a caller still sending
  a whole sat/vB number other than `0` gets `-8`, not a different cap.
- **`maxfeerate` and `maxburnamount` parse like Core.** Exponent forms such
  as `1e-05`, which Python and Go clients write for small values, are read.
  A bad or negative amount is `-3`, not `-8`, and leading spaces, leading
  zeros, `.5`, and `1.` are refused.
- **`submitpackage` applies `maxfeerate` like Core.** Each member's fee
  includes its `prioritisetransaction` delta and is measured over its
  sigop-adjusted size, as `testmempoolaccept` already did.


- **Regtest and testnet header batches reuse the min-difficulty walk.** An
  easy header no longer walks back to the retarget boundary when its
  parent in the same batch already did. Mainnet still takes the parent
  bits directly.


- **A malformed `RBITCOIN_*` value stops the node.** `rbitcoin-node` exits 2 with `error: configuration error: RBITCOIN_…` when `RBITCOIN_P2P_MAX_INBOUND`, `RBITCOIN_BLOCK_QUEUE_BYTES`, `RBITCOIN_BLOCK_QUEUE_GB`, `RBITCOIN_SH_FORCE_REBUILD`, `RBITCOIN_RPC_PACKAGE_DIALECT`, `RBITCOIN_RPC_WAIT_TIP_IDLE`, or `RBITCOIN_TEST_DROP_STORE` is set to a value it cannot parse. It used to ignore the value and run with the default. Flags take `1` or `true` (on) and `0` or `false` (off); an empty value is the same as unset. `RBITCOIN_P2P_MAX_INBOUND=0` now means no inbound slots, as `--max-inbound 0` does, where it used to keep the default 125.


- **During initial download one peer is asked for the next header that is not already stored.** A peer answers after the first locator hash it already has. While the queue can take headers, that hash is the stored tip, which can sit below the candidate. A lighter fork still being weighed comes next when it is taller than the confirmed tip, so that peer sends the next window instead of repeating headers that did not beat the candidate. A queue that is not proved yet then names the proved points under it, highest first: the confirmed tip when it is above the anchor, then the anchor. A peer that does not have that guess still sends the gap from the highest hash it shares. A peer that already has the candidate does not answer above the guess.
- **The candidate, its lighter fork, and the checkpoints follow in height order, and that list stops at eight hashes.** The confirmed chain is ordered with them. A full queue does not send the stored-tip prefix. It starts from this height-ordered list.
- **A refused low-work batch is not fetched page by page.** Only one connecting peer starts header sync. An unknown block announcement from outside that slot does not retire the reserved peer. After initial download, the headers sync at connect time is unchanged.


- **Redial, I2P retry, and the Stratum v2 budget wait use one interval in every build.** A debug node used 250 ms, 50 ms, and 100 ms. The binary now uses 2 seconds, 500 ms, and 1 second, and it no longer warns about short test timings. Shutdown still wakes on the stop signal and on the 750 ms grace.


- **Repository home.** Clone, issues, and the coverage badge use
  [rbitcoin-org/rbitcoin](https://github.com/rbitcoin-org/rbitcoin).


- **The P2PKH fast path still hashes the scriptCode left after `FindAndDelete`.** It does not walk the script to do that. A signature that is the 20-byte pubkey hash hashes `OP_DUP OP_HASH160 OP_EQUALVERIFY OP_CHECKSIG`. Every other signature hashes the 25-byte template, which `FindAndDelete` would leave unchanged.


- **The ping timeout waits while a peer is sending us blocks.** A peer
  answers our block requests before our ping, so on a slow link it could
  miss the 20-minute ping timeout and be disconnected while doing nothing
  wrong. As in Core
  ([bitcoin/bitcoin#36080](https://github.com/bitcoin/bitcoin/pull/36080)),
  the timeout is skipped while a requested block or a compact block that
  waits on `blocktxn` is in flight from that peer. After the last new block
  it sent, the peer has one minute to answer before the timeout applies
  again.
- **A tip-follow peer that stops delivering requested blocks is
  disconnected.** As in Core, a peer that keeps a block in flight for one
  block interval (10 minutes on mainnet), plus half of one for each other
  peer we are downloading from, is dropped and its requests go to other
  peers. Before, an announced body the peer never sent was asked again
  every 10 seconds from that peer alone.
- **`getpeerinfo` `last_block` counts new blocks only.** As in Core, it
  is set when a block from that peer is new to us, not when the peer
  re-sends one we already have. The ping timeout's one-minute grace and
  inbound eviction read the same time.


- **Confirm pin probes spent parents, then in-flight creates at or above the window's lowest id.** `ibd: perf` splits `load_thin_ms` into edges, fill, and reject.


- **`--rpc-cookie-perms owner|group|all`** (conf `rpc_cookie_perms=`, NixOS
  `services.rbitcoin.rpc.cookiePerms`). Default `owner` refuses a cookie
  with group or world bits at startup. `group` allows a 0640 file shared
  with another service and refuses group write. `all` allows world read
  (0644) and refuses group or world write. The check is Unix mode bits;
  Windows ignores the flag. The node still does not create or chmod the
  cookie. A group- or world-readable cookie used to warn once and start.


- **An existing `{datadir}/rpc.token` must be mode 0600 on Unix.** Group or world bits refuse startup. The node still creates a missing token at 0600 and does not change the mode of a file that is already there. Windows has no mode bits.
- **A token file that was group- or world-readable stays refused until you delete it.** chmod to 0600 passes the check and keeps the secret that was already readable. Delete the file and start again to mint a new token. The node mints one only when the file is gone.


- A script check resolves each spent output once and records at job build whether the transaction needs BIP143 midstates.
- Native P2WPKH borrows the pubkey hash and reads the witness once.


- **DNS and fixed seeds match Bitcoin Core v32.0.** The DNS seed lists for
  mainnet, testnet3, and signet are Core's lists in Core's order.
  `seed.bitcoin.sipa.be`, `seed.bitcoinstats.com`,
  `dnsseed.bitcoin.dashjr-list-of-p2p-nodes.us`, and
  `testnet-seed.bitcoin.schildbach.de` are gone; the `achownodes.xyz` seeds
  are new. Each name keeps Core's trailing dot (`dnsseed.bluematt.me.`),
  so a resolver with a search list and a high `ndots` (Kubernetes) does
  not try the search domain first, and the `--proxy` addr-fetch sends
  the same name to SOCKS that Core does. The fixed seeds were two hostnames resolved through DNS. They are
  now Core's `contrib/seeds` lists (IPv4, IPv6, Tor v3, I2P, CJDNS; 2,057
  mainnet entries), embedded under `crates/rbitcoin-net/seeds/` and
  refreshed with `scripts/core-fixed-seeds.sh COMMIT`. As in Core, after the
  DNS seeds a reachable network with no address in the peer book gets that
  network's fixed seeds. `--only-net onion` gets only onion seeds. A
  network this process cannot dial gets none.


- **SOCKS dials get 30 seconds to connect.** Each isolated SOCKS dial builds its own Tor circuit, and a 32-dial wave queues in Tor for longer than the 8 second clearnet bound, so whole waves timed out. Clearnet dials through `--proxy` and onion dials now get at least 30 seconds. Direct and CJDNS dials keep 8 seconds. I2P keeps 90 seconds.


- **A restart whose stored tip is already current goes straight to tip follow.** The tip must be above genesis, meet minimum chain work, and sit inside the configured max tip age (24 hours unless the operator set another). A heavier header chain still in the store, including a fork more than 32 blocks below the tip, still runs catch-up. How far peers advertise their height does not decide this.


- **Store-free RPC calls do not take a disk permit.** `getblockcount` and the other methods that never read the store finish while every `--store-read-budget` permit is held. A batch takes one permit only when some call in it reads the store.
- **Template selection does not hold a disk permit.** `getblocktemplate` and Esplora `GET /block-template` keep one permit for the tip confirm and the header reads, then drop it before choosing transactions. The 15-second Esplora cache is not locked across that selection.


- **Shutdown wakes dial, accept, and connect-retry.** Those tasks were blocked on a channel or a timer, so every shutdown waited out the full 750 ms grace and then aborted them. The grace remains for a session that is still unwinding.
- **`--max-run-secs` exits when the deadline is reached.** The tip loop used to notice it only on the 5 second progress tick.


- **The node waits 1 second after a Stratum v2 miner changes its coinbase budget.**
- **Electrum tweak subscriptions are sent in 60-second chunks.**


- **SV2 builds one template at a time for the same tip, coinbase budget, time, and difficulty.** A second session with the same previous-block hash, coinbase size, coinbase sigops, `nBits`, header time, and mempool template-update counter waits and reuses that build. A different budget, time, difficulty, or template-update bump builds on its own and does not evict the others. A build that does not produce a template is not reused.


- **Block-relay-only peers get their own inbound slots (Core #28463).** The
  default `--max-inbound` rises from 125 to 200, and peers that relay
  transactions may hold at most half of the inbound slots. A new
  tx-relaying inbound past that half evicts another tx-relaying inbound
  under the usual eviction protection. If every one is protected, the new
  peer is closed. Block-relay-only inbounds are never evicted to make that
  room.
- **A peer that sent `relay=false` no longer gets mempool INVs.** The
  periodic and forced tx announcements went to it anyway; only our own
  unbroadcast transactions are announced to it now, as on the immediate
  announce path.

### Added


- **RPC, REST, Electrum, Esplora, and BlindBit share one budget for store reads.** Each read takes a permit from one semaphore.
- **The default budget is 1 on rotating media, otherwise one less than the core count.** The minimum is 1. `--datadir-hdd` selects 1 only when `--store-read-budget` is omitted or `0`. `--store-read-budget N` (conf `store_read_budget=`) overrides that, including on rotating media.
- **The Esplora in-flight cap and the RPC work queue sit in front of this budget.** A full RPC work queue is still HTTP 503 before any call in that POST runs, and before a long-poll checks the tip. After a long-poll, the next call in that POST waits for a work-queue slot. A long-poll does not hold a disk permit while it waits.
- **A `getblocktemplate` without a `longpollid` keeps its work-queue slot.** It is not a long-poll. The build reads the template tip on a worker, with no disk permit, takes one permit, and reads the tip again without waiting on block connect. It builds only when both reads match. A long-poll's wait still samples the tip off the permit.
- **Esplora `GET /block-template` uses that same build read, before its 15-second cache lock.** The cache time is unchanged.


- **BlindBit oracle v1 over HTTP.** With `--sp-tweaks`, the Esplora listener serves `/blindbit/v1/` for silent-payment wallets on the BlindBit v1 backend (Dana): `info`, `block-height`, `block-hash`, `tweaks` and `tweak-index` with `dustLimit`, `utxos`, both BIP158 filters, `spent-index`, and `forward-tx`.
- **Filters and the spent index are built for that request.** They come from the block's own outputs and the inputs it spends. The request does not read the parent outputs, and nothing new is stored.
- **Those routes share one limit of requests in flight.** The limit is half the blocking pool, and it is taken before a listener slot, so a wallet rescan does not fill the listener.


- **`--datadir-hdd` marks the main datadir as rotating media.** Default off. The node does not probe the block device. NixOS `services.rbitcoin.datadirHdd` passes the flag.
- **Confirm writes that body data as separate waves and holds the disk across them.** Each of `txout`, `seqsigwit`, and `spent` is its own write. The confirm thread holds the disk across those writes and across the spend-annotation sweep. The `tx.head` insert starts after annotation returns.
- **Lookup and load wait before each bulk read.** Script threads, RPC, scripthash extract, and the index builder do not.
- **Spend annotation is a 4 KiB page update on every device.** That sweep asks the kernel for random access. On every device, pin reads also join a hole of at most 64 KiB when the merged span stays at most 256 KiB.


- **Container image and aarch64 Linux binaries.** Each release tag
  publishes `ghcr.io/rbitcoin-org/rbitcoin` (and Docker Hub
  `reardencode/rbitcoin` once enabled) for `linux/amd64` and
  `linux/arm64`: the Release musl binaries on `FROM scratch`, running as
  uid 10001 with the datadir at `/data/datadir`. Tags are `X.Y.Z`, `X.Y`,
  and `latest`; a patch on an older line does not move `latest`. The
  GitHub Release adds static musl
  `rbitcoin-{node,cli}-aarch64-linux` and `SHA256SUMS.linux-musl-aarch64`,
  built on a native arm64 runner. Each arch's image is booted on regtest
  before the Release is created. Run notes: `docs/operator/setup.md`.


- `docs/esplora-openapi.yaml`: an OpenAPI 3.1 description of the Esplora REST
  surface, including the `?asof=<blockhash>` routes, the chain-tip headers,
  and the unix-only `/internal/*` routes.


- `GET /block-height/{height}/tx/{index}/out/{vout}` returns a confirmed
  output by short channel id, and still includes the script and value when
  `spent` is true. The same object is on `GET /tx/{txid}/out/{vout}` and
  `POST /block-heights/txs/outs`. `GET /block-height/{height}/tx/{index}`
  matches `GET /tx/{txid}`. All four accept `?asof=`.


- Mempool RPCs expose `vsize_bip141` and `vsize_adjusted`, with deprecated `vsize` retaining its sigop-adjusted meaning. Verbose `getrawtransaction` adds `vsize_adjusted` for mempool transactions, and `getorphantxs` adds `vsize_bip141` (Bitcoin Core #32800).


- **Startup names the open work before spend replay.** After a kill, tip revalidation and the confirmed height-index walk log their height window and a progress line every 10 seconds. Class C repair logs one line, `rbitcoin: class_c repair cleared=… ranges=… ms=…`, including when it clears nothing.


- **`--regtest-pow-bits` fixes regtest difficulty.** `--regtest-pow-bits 0x1f7fffff` (conf `regtest_pow_bits`) makes a regtest block at height 1 and above expect those compact bits instead of the trivial `0x207fffff`, so a CPU miner no longer finds a block with every share. A block more than two spacings after its parent, which includes block 1 on a real clock, may still use the pow-limit bits, as in Core. A retarget height keeps the parent's bits, including the pow limit. Validation, `generate*`, `getblocktemplate` and the SV2 Template Provider all follow it. `generatetoaddress` returns an error when one nonce span cannot meet the target. That check is the regtest miner only; an `OP_TRUE` signet grinds the target on its header. An SV2 solution whose timestamp needs different bits than the template pinned for that prev hash is dropped. Regtest only: startup fails on any other network, and for bits that are zero, negative, overflowing or not harder than the pow limit. A hand-set field on another network does not change that network's next-work bits. A chain that already carries harder bits keeps them whatever the flag says, so a new value needs a fresh chain. This is not a Bitcoin Core option.


- **`scriptPubKey` carries Core's `desc`.** `getrawtransaction`,
  `decoderawtransaction`, `getblock` verbosity 2, `decodescript`,
  `gettxout`, and REST `getutxos` now return the inferred output
  descriptor with its checksum: `pk`, `multi`, `rawtr`, `addr`, or `raw`,
  as Core infers it with no keystore.


- **`getblockchaininfo` `size_on_disk` can be 30 seconds stale.** The node reuses the last datadir walk for 30 seconds. A new or grown store file shows up on the next walk after that interval.


- **`--network testnet4`.** Core's testnet4 chain (BIP94): P2P port 48333,
  RPC port 48332, Core's DNS and fixed seeds, `getblockchaininfo.chain`
  `testnet4`, and `tb` addresses. The conf file takes a bare `testnet4`
  line or `testnet4=1`, and NixOS `services.rbitcoin.network` takes
  `"testnet4"`.
- **BIP94 is enforced on testnet4.** A retarget multiplies the `nBits` of
  the period's first block, so a min-difficulty parent does not lower the
  next period. A period's first header more than 600 seconds before its
  parent is `time-timewarp-attack`. Mainnet, testnet3, signet, and regtest
  are unchanged. There is no `-test=bip94`.
- **Testnet4 runs every script by default.** The default milestone is 0,
  as on signet, and `--min-chain-work` defaults to Core's testnet4
  `nMinimumChainWork`.


- **`--trust-peer ADDR` (conf `trustpeer=`) dials only that peer and still runs consensus checks.** This is not a faster sync. The address grammar matches `--connect`.
- **Listen, seeds, and extra peers are off.** The node turns P2P listen off, sets `max-inbound` to 0, and does not use DNS seeds, fixed seeds, `--seed-node`, or rows from the peers file. A missing address, a second address, a different `--connect`, `--seed-node`, `--listen`, `--listen-onion`, or `--max-inbound` greater than 0 is a start error before the store opens. Giving that same address again as `--connect` is accepted. `addnode` and `addconnection` of any other address fail and name the trusted peer.
- **Some faults from that peer are applied and logged.** A warn-and-apply fault from its current session is logged `trust-peer: applied` when that transaction is kept. A script fault, and a lookup or load warning, are logged only after that block connects. A header fault is logged when that header check is kept. Proof of work, `nBits`, and a body that does not match its header are not applied.
- **Local submissions stay strict.** A local submit, a block proposal, a Stratum v2 submission, and a wallet broadcast do not log a `trust-peer:` line. A signet block that does not parse is warn-and-apply from that session. Encoding a signet commitment stays a hard error.
- **This node's own transactions go out on that one session when `--proxy` or `--onion` is set.** Isolated broadcast stays off.
- **A script or non-final transaction admitted from that session is kept across a reorg, and across a replacement that does not commit.** Opening with the mode off removes those transactions. If a marked transaction or one that spends it cannot be removed, open fails and the mark stays. The mark is loaded again only while the mode stays on.
- **A block template skips a marked transaction.** A locally submitted block checks that transaction's script again. The trusted session is not a high-bandwidth compact-block peer. A hostname keeps one current socket.
- **`warnings` names that peer while the mode is on.** `getnetworkinfo` and `getblockchaininfo` include the line. It does not run `-alertnotify`. The block template includes it, and omits the `warnings` key when the list would be empty. The fault list is `COMPAT.md`. NixOS `services.rbitcoin.trustPeer` passes the flag with listen off and `max-inbound` 0.


### Removed


- **`RBITCOIN_SH_UNIQUE_HINT` is ignored.** Cold scripthash open no longer pre-sizes from that hint. Packing is unchanged.


- **`scantxoutset`.** Descriptor expansion and the `miniscript` dependency leave the node. `gettxout` stays. The functional proxy answers MiniWallet `raw()` from Esplora scripthash unspents. `rpc_scantxoutset.py` and `rpc_signrawtransactionwithkey.py` are inventory skips.


- **Scripthash head cache.** Tip append locates each scripthash head from disk for that batch. The process no longer keeps 65,536 head values between blocks. `tip: perf` and the `owned` object on `ibd: perf` no longer report `sh_heads`.


- **Electrum binds when the scripthash index covers the tip this node already has.** It no longer waits up to 20 seconds for a follow `getheaders` round. That wait could still open on a history one block short.


### Fixed


- **`addnode` rejects a blank node.** An empty or whitespace-only `node`
  was accepted, and `addnode "" add` kept the empty string on the redial
  list. As in Core
  ([bitcoin/bitcoin#35787](https://github.com/bitcoin/bitcoin/pull/35787)),
  every command now fails with `-8` `Error: Node address cannot be empty`.


- **An addr-fetch session keeps the addresses it asked for.** The `getaddr`
  reply from an addr-fetch peer (the `--proxy` DNS seeds, `-seednode`) was
  dropped before AddrMan and scored as misbehavior. As in Core, the
  `getaddr` now buys `MAX_ADDR_TO_SEND` more tokens, the reply (`addrv2` or
  v1 `addr`) is learned and not relayed, and from 2 through 1,000 addresses
  ends the session with a plain disconnect. More than 1,000 is misbehavior
  and is not learned.


- **Initial download connects archived blocks that spend an output created in the same archived batch.** A retry found no range for a parent created in that batch, or in an earlier chunk of the same wave. It logged `lookup stage miss` and stopped below blocks that were valid. The retry follows an invalid block in a batch, or a restart after a crash between writing the block and advancing the tip.


- **A BadPrev that races its parent's commit is fetched again.** Load can
  stamp tip+2 while tip+1 is still being written, and that reject can
  reach IBD before tip+1's `Accepted`. IBD then treated the block as a fork,
  dropped it from the path, and never asked for it again, so catch-up
  stalled. A BadPrev whose parent is the path's own block at the height
  below is now fetched again. It does not count toward the tip-child
  three-strike halt, since the tip has not moved.


- **BIP30 turns off inside the write that contains the BIP34 block.**
  The skip used to wait until that block was committed. A later block in
  the same write still ran BIP30. One-block connect already skipped.


- **BIP30 sees a duplicate created earlier in the same confirm batch.**
  A batch's earlier blocks are not connected yet, so the store lookup missed
  their creates. The check runs whenever BIP30 is not skipped. Regtest and
  signet never skip it. Mainnet skips it only above the BIP34 height, below
  1,983,702, when the header at the BIP34 height matches.


- **Promoting an orphan walks one list.** The mempool and the relay hub both admit a parked child and then its descendants, without one stack frame per descendant. A parent published inside that walk, including a one-parent package, releases its parked spends on the same list. A child that still misses another parent stays parked. A package admits its own members before that walk, including on the path `submitpackage` and Electrum use, so a parked child included in the package is not rolled out of the mempool. A failed package puts that child back under the parents it still does not have, keeps the peers who announced it, and admits it when those parents are already in the mempool. That admit uses the child's `prioritisetransaction` delta, so a fee under the raw relay floor is not thrown away.
- **Electrum history refuses a window wider than 8,064 blocks.** A `from_height` of 1 or more still scans that window and does not use the scripthash create cap.
- **An Electrum response write uses the idle deadline.** A client that stops reading loses the connection. A scripthash status push uses that same deadline, and a timeout ends the connection.
- **The invalid-txid set stops at 4,096.** A newer id does not clear the ones already stored.
- **Onion and I2P misbehavior is remembered for a day.** The key is the overlay identity, not the port. Loopback is still not recorded, and nothing is written to `banlist.dat`. An outbound dial, including a feeler and an initial-download dial, is refused only for that key. A netgroup that just lost an inbound slot still cannot take another inbound slot, and it does not block dials to the rest of the prefix.
- **`GET /broadcast` is not served.** `POST /tx` remains the way to submit a transaction.
- **A panicking script-check chunk releases the wave.** The wait returns, and the worker keeps running.
- **Initial download can move to a stored sibling of an invalid tip block.** The header store supplies the parent when the download path has not recorded it yet, so download continues onto that sibling.


- **A fuse8 filter file that does not match its header is corrupt on open.** That is a declared body longer than the file, or a segment-count length that is not a multiple of the segment length.
- **A chain-data body read longer than 64 MiB is refused before the buffer grows.** Index write-behind is included, not only the variable-length table.
- **A scripthash page chain stops after 1,000,000 links.** The free walk also stops when a page offset repeats, so a cycle stays corrupt after the page header is overwritten.


- **A confirmed address cursor no longer builds mempool transaction JSON.**
  `GET /address/:addr/txs` and `GET /scripthash/:h/txs` load mempool
  bodies only for rows that stay on the page. A confirmed `after_txid`
  matches `/txs/chain`. A mempool-only cursor past the first 50 rows
  returns that confirmed page instead of 422.
- **A multi-script Esplora page is one newest window per script.**
  `POST /addresses/txs`, `POST /scripthashes/txs`, and the summary twins
  merge those windows into 25 confirmed rows, in the same order the
  next page walks. A later page sends that same cursor to every script.
  A script that contains it continues after it. A script that does not
  keeps rows strictly older than the cursor, still one window of 25.
  One script still rejects a cursor that is not in that script.
- **Electrum `get_history` from a later height scans that window.**
  `from_height` above 0 reads block inputs for `[from, to)` and is served
  above `--max-sh-creates`. A spend of a different output of the same
  transaction is not included. Open history, and a window that starts at
  height 0, still refuse above the cap.


- **Accepting a block during initial download no longer scans the body queue under the lock lookup uses.** Whether a hash is queued is a map lookup. Lookup's decoded blocks have their own lock, so that check cannot stall confirm.


- **A CPFP package is metered once, at the chunk feerate.** Fee
  estimates used to bucket each member at its own feerate, so a cheap
  parent with a paying child moved the low bucket and missed the rate
  the template mines. The package moves that chunk's bucket once,
  including a parent and child admitted together, and that sample is
  taken before orphan promotion. A child that joins a parent already
  in the pool adds only its own weight at that same chunk rate.


- **A Class C shrink flush keeps a dirty prefix below the new length.**
  The file shortens after that prefix is written. A truncate that did not
  store into the kept prefix only shortens the file.


- **A replacement may evict several mempool transactions that spend its unconfirmed inputs.** That is Core's cluster replacement. An unrelated unconfirmed input is still refused. Spending an output of a transaction the replacement evicts is `bad-txns-spends-conflicting-tx`. That spend used to enter the pool, so `getblocktemplate` could offer a block that fails `bad-txns-inputs-missingorspent`. A replacement that would exceed the cluster cap is `too-large-cluster`.


- **A high-bandwidth compact announce can be served immediately.**
  `getblocktxn` and full-block `getdata` for that block are answered
  before the body is connected, including when the tip is past the
  ten-block `getblocktxn` depth and the five-block compact depth, and
  when a sibling or a different held branch wins the tip. Once that
  loser is more than ten blocks below the tip, the answer is the full
  block. A side body whose confirmed ancestor is more than ten headers
  away keeps an unknown height, so the reply stays the transactions
  rather than a stand-in at height 0. A side body a month behind the best
  header is not served. The
  staged copy is dropped once the block is connected. A block that is
  not valid yet because its timestamp is too new, or whose parent was
  invalidated, stays servable. A mutated body does not.
  An invalidated block is not served. Peers that did not ask for
  high-bandwidth are not offered the block.


- **Every compact block that fails Core's `InitData` checks disconnects the peer (Core #35321).** A `cmpctblock` with no short ids and no prefilled txs, or with a prefilled null tx (no inputs and no outputs), now disconnects, the same as an out-of-range prefilled index already did. This holds for a requested block and for an unsolicited one. Before, such a block got a `getdata` reply and the peer kept its score.
- **A `cmpctblock` decodes a prefilled null tx the way Core does.** Core reads version, an empty vin, flags 0, and locktime as a tx with no inputs and no outputs. rust-bitcoin rejected those bytes, so the message was dropped as unknown and the peer kept its score. That tx now decodes and fails the `InitData` check. A witness flag followed by an empty vin, which Core refuses as a superfluous witness record and rust-bitcoin accepted, now fails the decode and is dropped with no score. No other message or tx decodes differently.
- **A `cmpctblock` with more than 65,535 txs is dropped with no score, as in Core.** It fails the decode, and the session ignores the message. A prefilled index whose absolute position passes 65,535 still decodes, as in Core, and disconnects as out of range. Before, up to 100,000 txs reconstructed and asked for the missing txs.


- **A confirmed-set seed does not put a disconnected block back.** The background fill copies the height index already built at open, under the same lock a reorg holds while it drops blocks. It does not read the header store again, and a block removed before the copy stays out of `has_block`.


- **Script checks stop once the milestone block is on the header path.** A block whose hash is that path's hash at its height skips scripts before chain work meets the minimum. A different hash at that height still runs scripts. Previous outputs are still checked.
- **A header batch that does not connect is ignored while the node is below the work minimum, even when the pending-header map is full.** That ignore does not walk parent headers.
- **A connected-block check uses the published height index.** Peer handling and initial download both do. A hash the index has not recorded is not connected. The check does not read headers to catch the index up.


- **A negative output is `bad-txns-vout-negative`.** Blocks, `submitblock`,
  `testmempoolaccept`, `sendrawtransaction` and peer transactions reported
  it as `bad-txns-vout-toolarge`. Outputs are now checked in Core's
  `CheckTransaction` order (negative, above `MAX_MONEY`, then the running
  sum), and before a repeated input, in a block as in the mempool.
- **A block on an invalid parent is `bad-prevblk`.** `submitblock` answered
  `inconclusive` and kept the block, and `reconsiderblock` of the parent then
  made it the tip. As in Core, it is refused and not kept.
- **Side blocks are checked against their parent.** A block that did not
  extend the tip was kept with a non-final transaction, a wrong BIP34
  height, or a header older than its side parent's median time. As in
  Core's `AcceptBlock`, these are rejected before the block is kept, from
  `submitblock` and from peers.


- **RPC amounts print with eight decimals.** `gettxout`,
  `decoderawtransaction`, `getrawtransaction`, `getblock` 2/3, `getpeerinfo`
  `minfeefilter`, `getnetworkinfo` `relayfee` / `incrementalfee` and
  `estimaterawfee` printed values like `50.0`, `0.999998` or `1e-6`. They now
  print Core's fixed eight-decimal number (`50.00000000`, `0.00000100`).
- **RPC asm matches Core.** Every `asm` field (`decodescript`,
  `decoderawtransaction`, verbose `getrawtransaction`, `getblock` 2/3,
  `gettxout`) is Core's `ScriptToAsmStr`: small pushes as numbers, Core
  opcode names, and `[error]` for a truncated push. A scriptSig signature
  that passes Core's strict encoding check ends in its sighash name, such as
  `[ALL]`.
- **`decodescript` returns Core's `p2sh` and `segwit` wraps.** A script Core
  would wrap now gets its P2SH address and a `segwit` object (P2WPKH or
  P2WSH, with `p2sh-segwit`). Like Core, the top level no longer includes
  `hex`.
- **`generate*` rejects a block count outside a 32-bit int.** The count was
  cut to 32 bits, so `4294967297` mined one block. As in Core, a count
  outside i32 or with a fraction is `-1 JSON integer out of range`, and a
  count of zero or below mines nothing.
- **`estimaterawfee` rejects a threshold outside 0 to 1** with
  `-8 Invalid threshold`, as in Core.
- **`prioritisetransaction` answers a wrong argument count with its help**,
  as Core does, and `dummy` may be `0.0` or null.
- **`submitpackage` admits a parent beside one over `maxfeerate`.** A member
  over the cap blocked the whole package and labelled the other members
  `bad-txns-inputs-missingorspent`. As in Core, the other members are still
  tried, and only those that spend the refused one are missing inputs. With
  `RBITCOIN_RPC_PACKAGE_DIALECT`, a package whose parents spend each other
  is `-25` with Core's message.
- **Raw transactions and blocks decode as in Core.** A null transaction
  decodes, a flag-1 transaction with an empty vin is refused, and an
  output-only transaction decodes only where the legacy form is tried.
  `submitblock` and proposals ignore bytes after the last transaction,
  decode errors carry Core's text, and a base58 address may have whitespace
  around it.
- **Clusters are linearized by ancestor-set feerate, as in Core.** A
  negative `prioritisetransaction` on a parent let a cheap sibling go
  first, so parent, child, and sibling shared one diluted chunk that
  `-blockmintxfee` could drop from `getblocktemplate` and `generate`.
  Clusters run Core's `PostLinearize` and chunking rule, and equal-feerate
  transactions stay separate chunks. The parent is mined with the child
  that pays for it. The remaining gap is in COMPAT.md.
- **`savemempool` and `importmempool`.** `savemempool` writes Core's version
  2 `{datadir}/mempool.dat`. `importmempool` loads a Core version 1 or 2
  file through normal admission and honors `use_current_time`,
  `apply_fee_delta_priority` and `apply_unbroadcast_set`.


- **A local transaction that a peer already requested stays broadcast.**
  `sendrawtransaction` and `submitpackage` record the unbroadcast set after
  the tx is announced. A peer that getdatas it in that window used to be
  ignored, and the later note put the tx back. `getrawmempool` and
  `getmempoolentry` could then disagree on `unbroadcast`. A getdata in that
  window now wins.
- **A transaction skipped for a peer's feefilter is not announced when the
  filter drops.** Bitcoin Core removes it from that peer's to-send set.
  Announcing it again made `p2p_feefilter.py` wait on an inv set that
  included the transactions the filter had already rejected.


- **A peer learns blocks mined during its handshake.** The outbound session
  subscribed to new tips only after the handshake returned, so those blocks
  waited for the two-minute headers poll. A tip already in place when the
  handshake started is not pushed.


- **A dropped package or test-accept request still rolls the mempool back.** Package accept, a one-parent-one-child admit, `submitpackage`, and a multi-tx `testmempoolaccept` finish abandon, parent rollback, the final trim, and removal of the test inserts after the caller is gone. That task keeps the caller's store-read budget. The coin re-read after script verify takes a permit again.
- **A dropped single-tx broadcast still finishes the commit.** `sendrawtransaction`, Electrum and Esplora broadcast, BlindBit `forward-tx`, and a P2P `tx` await a task that keeps publishing or restoring after the mempool write. Dropping the request does not leave the transaction unindexed or its replaced conflicts unrestored.
- **Orphan promotion does not hold that permit across script checks.** After an async admit commits, each promoted orphan, each package member put back after a failed package, and each replaced conflict put back takes a permit only for its coin read. Removing the transactions a multi-tx `testmempoolaccept` inserted promotes the same way. The sync admit path still walks orphans on the caller.
- **A queued decode does not pause the next TCP read or trip the ping timeout.** Bytes already on the socket, including a ping or a pong, are read while earlier frames wait for a decode permit. The ping timeout stays suspended until that queue is empty.


- **Sparrow batches address lookups.** Sparrow sends JSON-RPC batches
  only to servers whose `server.version[0]` it recognizes, so it sent one
  request per address against `rbitcoin-electrs <ver>`. `server.version[0]`
  is now `rbitcoin-electrs <ver> electrumx`: Sparrow batches on `electrumx`,
  BlueWallet keeps batching, and Cake still finds `electrs`. The Electrum
  listener now answers a JSON array line as a JSON-RPC 2.0 batch: one array
  line back, same order, a per-item error that does not spoil the rest,
  written one slot at a time. Notifications (no `id`) are skipped.
  Before, a batch got one `unknown method` error with `id: null`. An empty
  batch, or one over 345 items, is one `-32600` error. The two streaming
  subscribes (`blockchain.tweaks.subscribe`,
  `blockchain.silentpayments.subscribe`) get a per-item error inside a batch
  (#1152).


- **Electrum scripthash status is the protocol's `txid:height:` again.** Confirmed rows also hashed the confirming block hash, so Electrum desktop, which recomputes the status from `get_history`, never stored the history of an address with a confirmed transaction and disconnected after its timeout. A same-height replace now keeps the status; `chain_tip` still marks it (#1028).


- **An empty `getblocktxn` disconnects the peer before the block is read.**
  A request with no transaction indexes asks for nothing, but it read the
  whole block and, more than 10 blocks deep, sent it back. As in Core
  (bitcoin/bitcoin#35832), the peer is now disconnected first.


- Off mainnet, Esplora `GET /fee-estimates` is HTTP 200 `{}` when no target has a rate, so a fresh regtest client can apply its own fallback. Mainnet stays HTTP 503 `fee estimates unavailable`. The estimator does not invent a feerate.


- **The Esplora request limit bounds the listener, not each route.**
  axum's `Router::layer` wraps every route on its own, so
  `ConcurrencyLimitLayer` gave each of the listener's routes its own 256
  permits: in practice no limit. The limit is now one semaphore shared by
  every route and the fallback. Requests over it wait for a slot; they are
  not refused. The request timeout now covers that wait too, so a queue of
  slow requests ahead cannot hold a later one past one timeout (**408**).
  The `/blindbit/v1/` routes share this limit too. A BlindBit request waits
  for its own permit first, so one queued there holds no listener slot.

- **`--esplora-max-inflight N`** (conf `esplora_max_inflight=`, NixOS
  `services.rbitcoin.esplora.maxInflight`) sets that limit. The default stays
  256. A busy public listener may want more. Values above tokio's
  semaphore limit are refused at startup.


- **Fee estimates count the full arrival rate.** The flow meter behind
  `estimatesmartfee`, Electrum `blockchain.estimatefee` and Esplora
  `/fee-estimates` decayed the bucket it updated twice on each admit, so a
  steady stream counted near half its rate (10,000 WU/s read as 5,012) and
  near targets could quote low. A fee refresh between admits also changed
  the next sample: the admit's weight was divided by the time since the
  refresh instead of since the last admit.


- **`estimatesmartfee` and `estimaterawfee` read `conf_target` as Core's 32-bit integer.** `4294967297` used to be cut to 32 bits and answered as target 1. A value outside that range, or a fraction, is `-1` `JSON integer out of range`. `-1` is `-8`, the same as `0` and `1009`.
- **Near-term fee targets no longer fall back to the minimum relay rate when every priced rate is already full.** Live arrivals above 1000 sat/vB could overfill the next blocks at every rate the flow estimator prices. A pool holding less than those blocks then quoted 0.1 sat/vB for the 1- to 5-block targets and capped every longer target at that rate. Those targets now come from block history, and there is no estimate when history has none.
- **Electrum, Esplora, and `estimaterawfee` quotes are at least `mempoolminfee`.** `estimatesmartfee` already was. The others were floored at 0.1 sat/vB only, so a raised `-minrelaytxfee` or a full pool could make them quote a rate this node rejects. A raised floor applies on the next answer, including while the estimate table is being rebuilt.


- **IBD drops a competing fork that does not connect.** A batch of blocks
  whose parent is not this chain was requeued as a stale plan, and IBD could
  sit short of a valid tip with those heights still occupied. That block and
  every later block on the same download are freed and not fetched again. A
  block whose parent is the tip, or this chain's block still being written,
  is still retried.
- **`generate` removes the pool transactions it mined before it returns.**
  The set placed in the block was a separate step from the set deleted, and
  a strip while relay is off deletes nothing, so those transactions could
  still be listed afterward. They leave when the block that contains them
  is accepted, even if a later block in that call fails. A call that mines
  nothing leaves the pool as it was. A node still catching up mines only
  the coinbase.


- **`getblocktemplate` carries the BIP9 and BIP145 fields.** The template
  now has `vbavailable` and `vbrequired`, so typed clients such as Rust
  `bitcoincore-rpc` can parse it. `rules` is Core's list (`csv`, `!segwit`,
  `taproot`, `!signet` on signet), and `coinbaseaux` is `{}`. `version`
  follows Core's regtest `testdummy` deployment (bit 28 while it is started
  or locked in). Other networks get `0x20000000`, not `0x30000000`. Before
  segwit the template uses the legacy sigop and size limits and omits
  `weightlimit`. Signet requires the `signet` rule and returns
  `signet_challenge`. Request errors match Core: a proposal needs no rules,
  a missing `data` is `-3`, a non-string rule is `-3`, and a mode that is not
  `template` or `proposal` is `-8` `Invalid mode`. A malformed `longpollid` is
  `-8`, and a proposal of a block the node already has is `duplicate`,
  `duplicate-invalid`, or `duplicate-inconclusive`. On mainnet a template
  needs a peer and a node out of IBD. Esplora
  `GET /block-template` and the SV2 template version follow.


- **`getblocktemplate` `mintime` is one past the tip's median time.** It was
  the median itself, which a block cannot use (`time-too-old`). The Esplora
  `GET /block-template` JSON follows.


- **`getblock` reads the tip once and reports read errors.**
  `confirmations` and `nextblockhash` now come from one sample of the tip,
  so a block that connects during the call cannot pair one tip's
  `nextblockhash` with another tip's `confirmations`. If the read that
  checks the block is still active fails, the call returns Core's `-32603`
  instead of the disconnected-block answer.
- **`getblock` verbosity 2 reads less.** The `fee` now reads only each
  parent output. It no longer reads each parent's own inputs to build a
  `prevout` that verbosity 2 does not return.
- **The stale-branch `prevout` walk reaches its cap.** A stale branch
  exactly 10,000 blocks deep now places its parents. A deeper branch fails
  as documented in `docs/rpc.md`.


- **`getblock` verbosity 3 returns `vin[].prevout`.** Verbosity 3 and above
  returned the verbosity 2 output, so Silent Payments (BIP 352) scanners and
  prevout-based indexers found no eligible inputs. Each non-coinbase input
  now carries `prevout` (`generated`, `height`, `value`, `scriptPubKey`) as
  in Core, also for a block disconnected by a reorg. Every verbosity >= 1
  now carries Core's `coinbase_tx` object. Verbosity 2 `fee` comes from the
  same stored prevouts, so a held never-connected body omits it, as Core
  does without undo data. Stored prevouts that do not read are Core's
  `-32603` undo error in `getblock` and `getrawtransaction` verbosity 2,
  not a row without `fee` and `prevout`.


- **A block still inside the download window is not forgotten at 10 seconds.**
  The getdata stall no longer drops a hash that window still lists, so the
  ping suspend holds and the peer stays until the block-interval timeout.
  A request the window has already given up still expires at 10 seconds.


- **`getnetworkinfo` lists its networks.** `networks` was always empty.
  It now has a row for ipv4, ipv6, onion, i2p, and cjdns, with whether
  the node can reach it and which proxy it uses, like Core.


- **`getpeerinfo` rows carry `version`, `conntime`, `lastsend` and
  `lastrecv`.** NBXplorer (under BTCPay Server) reads them through
  NBitcoin's `GetPeersInfoAsync`, which threw on rows without them (#1248).
  `version` is the peer's VERSION protocol version (`0` before VERSION).
  `conntime` is set once when the connection is created and is kept when
  the handshake completes. `lastrecv` and `lastsend` are when a byte was
  last read or written on the socket, BIP324 handshake bytes included,
  and stay `0` until then, as in Core. An outbound row still in its
  handshake now counts those bytes in `bytesrecv` / `bytessent`, as an
  inbound row already did.


- **`getrawtransaction` honors `blockhash` and verbosity 2.** The tx is
  returned only when that block contains it, with `in_active_chain`.
  Verbosity 2 on a confirmed non-coinbase adds a BTC `fee` and
  `vin[].prevout`. An unknown txid uses Core's
  `Use gettransaction for wallet transactions.` suffix. A pruned block
  that does not contain the tx is still that `-5`, not the pruned `-8`.
  An inactive block reports `confirmations` `0` and omits `time` and
  `blocktime`.


- **`getrawtransaction` for an unknown txid is error `-5`.** It was `-1`.
  Core answers `-5` (`RPC_INVALID_ADDRESS_OR_KEY`), and clients match that
  code to tell a missing transaction from a node failure.


- **`gettxout` reports the script `type` and `address`.** Its
  `scriptPubKey` carried only `hex` and `asm`. It is now the same object
  `getrawtransaction` and `getblock` return, with Core's `type` and, for a
  standard script, `address`, for a mempool or a confirmed coin.


- **`gettxout` returns null for a confirmed unspendable output.** An
  `OP_RETURN` output (including the witness commitment) or a script over
  10,000 bytes was reported as an unspent coin. Core never adds these to
  the UTXO set, and rbitcoin already refuses to spend them. An unspent
  mempool output is still listed. One spent by another mempool tx is null.


- **A new peer is not offered a tip that did not move during the handshake.**
  The peer asks for that header itself. A block mined while the handshake
  was in progress is still announced once, as an inv. That inv does not
  count as a header the peer already has, so the next block after a long
  reorg stays an inv until the peer catches up.


- **A peer that is still delivering blocks is not dropped for a late header reply.** After repeated late header replies, initial download prefers another header peer. It keeps the connection when that peer delivered a requested block within the last 30 seconds and still has requests on the wire. Recent block traffic allows two extra header misses. Four unanswered header asks in a row still disconnect that peer, even if it is the only one. A header reply clears the miss count. The first miss does not move which peer owns the download frontier.
- **Keeping that peer does not block the next block.** If later bodies are queued and another peer is connected, the kept peer's request for the next block no longer counts as covering that height. The request stays out, and a reply can still be used. Another eligible peer can be asked without waiting for the usual racing limit. Other downloads, header checks, body budgets, and block stalls are unchanged.


- **A side branch is accepted without copying every held body.** The node
  walks the bodies it already holds, starting from the branch tips, and
  skips a branch it has already ranked. Restoring the old path reconnects
  it without another copy. Copying on every read had grown with the square
  of the branch.


- **HTTP `generateblock` uses the Core reject reason.** A missing input is `bad-txns-inputs-missingorspent`, not the internal missing-prevout text.


- **After a crash, initial download puts archived bodies above the tip back on the download queue.** A crash between writing the block and advancing the tip leaves those bodies. Restart used to mark them archived and skip them, and only a quarter-full queue raced that hole, so download could sit at the old tip.


- **Initial download no longer scans the whole header chain every second.**
  That scan ran on the main loop and held its lock. At a mainnet tip it
  took most of the second, so block requests went out in one burst per
  second. The once-a-second pass now only compacts the live download.


- **A peer dropped for missed header asks, off-path headers, or a bad block hands back its block requests.** These disconnects marked the peer dead without releasing its block getdata, and the main loop dropped the slot before the peer's dead event arrived, so nothing ever released them. Those heights stayed requested from no peer. A tip hole behind them waited for a racer, and with no racer IBD stopped.


- IBD retires peers that repeat full header batches without advancing the candidate, download path, or a competing chain. An unsubstantiated advertised height no longer keeps a caught-up node waiting on those replies; full batches that advance a competing chain remain eligible.


- **Header height during catch-up is the headers this node accepted.** Health metrics and `getblockchaininfo` count that walk, including headers ahead of the validated tip and checkpoints restored at startup. They no longer report the validated block tip as if verification were finished. A height a peer only advertised does not count. Invalidating or reconsidering a block rechecks that chain and does not silence a different valid walk.


- **The header-chain walk runs only when it has rows to drop.** It is no
  longer on the once-a-second path. At most once a minute, it walks the
  header set when that set is more than 4,096 rows past the live queue,
  the in-flight blocks, and the height index, and it walks the work-path
  maps when those are more than 4,096 rows past the header set. A header
  sync does not trip it just because the chain is long. Rows a retired
  fork leaves behind are in the second check. A height that is still
  occupied keeps its row.


- **Catch-up dials the next wave when the first reaches no one.** One
  initial batch that failed ended catch-up with `no peers connected` while
  the book still held untried addresses. IBD now dials up to
  `initial_dial_waves` (8) waves of untried addresses before giving up.
  The stale-tip retry keeps a single wave.


- **IBD leaves a header chain whose block fails consensus.** When the most
  work header chain held a consensus-invalid block, IBD rejected the block
  but kept that chain as its candidate. It never downloaded a lighter valid
  chain another peer served, and stayed below the invalid block. The
  candidate now falls back to the invalid block's parent. Headers that build
  on the invalid block are refused, and a heavier valid chain from any peer
  takes over, rewinding confirmed blocks of the dead chain when it forks
  below them.
- **IBD asks the header peer for a block no other peer has.** The peer that
  served the headers was never asked for blocks while another peer was
  connected, and a peer that answered `notfound` was asked again for the
  same block. A heavier chain only the header peer had stalled IBD. A peer
  is not asked again for a block it answered `notfound` for 30 seconds or
  until it announces more, or for a block above where its announced headers
  left the download path or ended.
- **IBD asks a block peer only for blocks its chain showed.** A peer that
  had announced nothing, or whose announced headers ended below a block,
  was asked for blocks of any chain, so a Core peer serving a lighter chain
  stayed silent on blocks it did not have and was dropped for a 10 minute
  cooldown. Each block peer is asked for headers after the download path's
  top, and from the confirmed tip when it does not have that top, and again
  when its record no longer covers the next blocks. It is asked only for
  blocks that record shows. With no peer that shows a block, a peer whose
  chain has not left the path is asked first.
- **A block that failed connect stays invalid after restart.** The mark was
  in memory only, so a restart adopted the stored header chain through that
  block again and rewound a valid tip to chase it. Connect failures are
  kept in `store/block.invalid`; `reconsiderblock` clears one. The startup
  header scan and the IBD resume seed do not walk through them.
- **IBD does not blacklist a block whose timestamp is too far in the
  future.** A block that a clock stepped back left more than 2 hours ahead
  waits until the clock catches up, instead of being rejected until IBD
  halts.


- **IBD connects the valid blocks below a bad block.** When load rejected a
  block while earlier batches were still in scripts or write, those batches
  were dropped. With one peer their bodies were never asked for again, so the
  tip stopped below its valid prefix and stayed there. Load now lets those
  batches finish before it judges the block, so IBD ends on the bad block's
  parent, as Core does, and fetches nothing again
  ([#1336](https://github.com/rbitcoin-org/rbitcoin/issues/1336)).


- **IBD finds a heavier fork of the confirmed chain.** The `getheaders`
  locator named the header walk's checkpoints before the confirmed tip. Core
  answers after the first hash on its chain, so with a candidate whose bodies
  nobody serves, a peer on a heavier fork sent 2,000 headers from a checkpoint
  the node already had, and the node stayed on that candidate
  ([#1337](https://github.com/rbitcoin-org/rbitcoin/issues/1337)). While the
  queue has room the locator starts at the stored tip, then a lighter fork
  still being weighed when it is taller than the confirmed tip, then the
  proved points under an unproved queue. After that prefix it descends by
  height, as in Core, so the next ask continues that fork instead of
  resending the window that did not beat the candidate.


- **Initial download can refill its queue from headers it already stored.** Cleanup keeps the height and parent of those headers.
- **A new batch of headers ahead of the tip does not skip stored headers waiting for queue space.** Those slots stay for the next headers in order.
- **Only a reconnect round with no live download peer spends the reconnect budget.** A replacement connection that already started is allowed to finish. A spent budget still stops initial download without entering tip mode.
- **A tip-follow peer that goes over the message or byte rate is disconnected on that message.** Its unanswered block requests are released however the session ends, including `disconnectnode` and eviction, so another peer can be asked right away. A second rate-limit disconnect from the same address within an hour refuses that address for a day. Noban, manual, and local peers leave no strike.


- **`invalidateblock` succeeds when a block of the next fork fails.** It
  returned that block's error (`bad-cb-amount`) after the tip had already
  moved. As in Core, the block is marked invalid, the next fork is tried,
  and the call returns null. A store fault is still an error.
  In `getchaintips` a tip at or above an invalidated or failed block is
  `invalid`, and that block is not listed when a tip builds on it (#1258).


- **A transaction id repeated in one INV is handled once, as in Core.**
  A peer could list the same txid or wtxid many times in one INV. Each
  repeat of a hash already in the mempool took the mempool write lock
  again to record the announcer, and each repeat of an orphan's wtxid
  scheduled its parents again. A connection without a peer session also
  put every repeat of an unknown hash into its `getdata` reply and the
  `inv_tx` meter. `tx` and `witness-tx` now share one txid set per
  message, and `wtx` has its own (Core #35878). A wtxid with the same
  bytes as a txid is still a different id. The same id in a later INV is
  handled again.


- **A store read no longer completes into memory that was already freed.** Leaving a batch, growing it, or dropping the session aborts if a read is still in flight. Only the code that still owns the buffers waits for those reads.


- **A failed store-read drain no longer returns while reads are still in flight.** The process aborts instead of freeing buffers the kernel or a pool worker still owns.


- **A panic during a store read no longer leaves the next read writing into freed memory.** Dropping the session while reads are in flight aborts. An index build finishes or aborts those reads before it returns its error, and the buffers are still live. The original build error is kept.


- **Isolated broadcast no longer drops local transactions in a burst.**
  With `--proxy` or `--onion`, local transactions wait for the one-shot
  sender in a 32-slot queue. Each send can wait up to 60 seconds for each
  peer's handshake. Past 32 waiting, the oldest were dropped without a log
  line. Standing peers are never told about them, so they never left the
  node. Now every local transaction still in the mempool is sent once, in
  submit order. A transaction that leaves the mempool first is not sent,
  and one that leaves while its first peer is being reached is not sent
  to the second.
  A transaction whose turn came while the mempool was busy, such as during
  a block connect, was also skipped for good. The sender now waits for the
  mempool instead.
  The sender logs a warning when 32 or more wait, and an info line for
  each peer that took a transaction.


- **Isolated broadcast never connects directly.** With `--onion` set and
  no `--proxy`, the one-shot broadcast of your own transaction could pick
  a clearnet peer and connect to it straight from your IP. It now only
  reaches IPv4/IPv6 peers through `--proxy`, and never uses CJDNS peers.


- HTTP JSON-RPC bodies end with a newline, and object keys follow Bitcoin
  Core (`result`, `error`, `id`, with `jsonrpc` first on 2.0). A line
  reader such as ckpool can finish the response.


- **Catch-up exits at the tip when several peers advertise a far-ahead start height.** A block announcement put the announcing peer back on the header walk even when it named a block the node already held. Peers whose `version` start height no chain reaches kept re-arming the lookahead with every announcement, so catch-up never exited and Electrum and Esplora never bound. Only an announced block the node has not seen now puts a peer back on the walk (#1157).


- **Isolated broadcast no longer races a standing peer.** With `--proxy` or
  `--onion` and no `--trust-peer`, a tx submitted through
  `sendrawtransaction`, `submitpackage`, Esplora `POST /tx` and
  `/txs/package`, BlindBit `forward-tx`, or Electrum `broadcast` /
  `broadcast_package` was marked local only after accept had published
  its announce. A standing peer session that read the announce first sent
  an INV for our own tx to that peer, which ties the tx to our IP. Accept
  now takes the origin and marks a local tx under the write lock that
  admits it, so no session sees the tx before it is known to be local. The
  isolated broadcast loop gets each local tx once, after the submit's last
  mempool trim, and only if the tx is still in the pool: a package member
  the trim drops is reported `mempool full` and is never sent.


- **IBD teardown no longer waits out a whole confirm lookup wave.** A wave
  resolves up to 64k parent txids in one TipOnly batch. On a busy HDD
  datadir that batch took most of an hour, and stop, SIGTERM and a catch-up
  give-up all waited for it (`still waiting for confirm engine` for 58
  minutes in the field). The batch still runs once (one open probe, one
  sealed walk, one `create.loc` batch) and checks the confirm cancel before
  each sealed segment and each identity shot. A live sync never sets that
  flag. A cancelled wave ends the lookup thread instead of counting as a
  lookup fault.


- **A header batch below the minimum chain work is ignored without reading parent headers.** Peers without the noban permission no longer walk the header store on the way to that ignore. Noban peers still store the headers. A full batch of that kind does not ask for the next headers. The headers are stored once the pending path has enough work, and that batch does not move the peer's best-known tip.
- **A gap in front of later queued blocks is still requested.** The next height to assign moves back to the first height that is not ready. A request whose peer is gone does not count as covering that height. A full request window still moves that cursor back. Heights already ready are not walked again until the tip moves back or a request is freed.
- **A block with no stored header is not kept.** A confirm failure whose parent header is missing is an internal fault. It does not ban the peer.
- **The height index does not publish a height the store has already left.** Catch-up reads the headers it is missing before it takes the index lock. A header read that loses a race with a disconnect is not published. Disconnect still drops heights above the new tip.


- **Mempool entries keep their accept time across a restart.** The mempool sidecar is schema 4: each record stores its accept time, so `getmempoolentry.time` is no longer 0 after a restart and `-mempoolexpiry` still removes old entries. A schema 1–3 sidecar converts on the next open, and its entries count their accept time from that open (#1029).
- **Peer addresses are rate limited before they reach the address book.** Each peer starts with one address token and earns one per 10 s (up to 1000), as in Core. A peer can no longer replace the address book with a few 1000-entry `addrv2` messages. The IBD path uses the same bucket. `getpeerinfo` reports `addr_processed` and `addr_rate_limited`. Peers with the `addr` whitelist permission are not limited (#1030).


- **Block accept no longer fdatasyncs the mempool once per removed tx.**
  A strip `pwrite`s each durable DEAD slot, then syncs `slots` once and
  `meta` once for the confirmed txs and the conflict spends together.
  Open still reloads from slot status, and the strip still does not
  rewrite `tx.body` or the full slot table.


- **`getrawmempool` and `getblocktemplate` answer while catch-up's pool is empty.** A catch-up pool that still holds transactions returns `-10` for both. `generate` during catch-up mines the coinbase only. `-blocksonly` still serves the raw mempool and `generate`, and it returns a permanent error for `getblocktemplate` so a miner does not retry.


- **IBD restart keeps script checks off on the stored header path.** After the anchor is restored, headers the resume seed queues from the store are noted on the milestone path again, so blocks under that anchor are not script-checked a second time.


- **An output above the money limit is a block error, `bad-txns-vout-toolarge`, even when that transaction has no precomputed value row.** That path used to report a transaction error.


- **A deprioritised child no longer keeps its parent out of the block.**
  Block templates, `fees.chunk`, `getmempoolcluster`, and the feerate
  diagram chunk on modified fees. A negative `prioritisetransaction` on a
  child splits that child off, so the parent is still mined and its chunk
  fee is only its own. A child boosted the other way shares one chunk with
  its parent.


- **An Esplora address page no longer joins the whole history.**
  `/address/:addr/txs` and `/txs/summary` take the newest page from the
  posting tail. A full page walks those blocks when its oldest create is
  at most 8,064 blocks below the scan height (the tip, or the cursor on a
  later page), so a spend of an older coin is included. A wider gap reads
  the spend slots of that page and of creates below it, and keeps a spender
  only inside the page. A shorter page reads the spend
  slots of the creates it kept. The page is still served when the address has
  more creates than `--max-sh-creates`. Chain stats, balance, and the full
  history still refuse above that cap.
- **An unpaged scripthash join reads spend slots in one batch.**
  Chain stats, balance, listunspent, and Electrum history coalesce
  `spent.body` the way pin reads do. A height-ascending page flushes when
  the next create has no spend slots or those slots leave that group.


- **New block times respect the difficulty-period floors.** As in Core's
  `GetMinimumTime` (bitcoin/bitcoin#35949), a period's last block is not
  earlier than the period's first block, and a period's first block is at
  most 600 seconds before its parent. Both floors apply on every network.
  `getblocktemplate` `mintime`, the SV2 template time, and regtest
  `generate` follow them, so a node whose clock is behind still builds a
  valid block. `curtime` is now Core's: the later of the clock and
  `mintime`, not the tip's time plus one. The Esplora `GET /block-template`
  JSON follows.


- **Peer connections keep reading while a block, a header batch, or a compact block is rebuilt.** That work runs on the blocking pool, under the same limit as block decode. Encoding eight headers or fewer stays on the writer. A block and a 2,000-header reply still move off it.
- **A full tip-accept queue waits for a slot.** It does not spin a network thread. Each connection that found the queue full gets a turn when a slot opens.
- **A script batch wakes one worker per chunk.** Idle script workers stay parked once those chunks are taken. A larger batch still uses the whole pool.
- **A failure reading an announced tip transaction answers `notfound` and keeps the peer.** A failed join of that work still ends the session.
- **High-bandwidth relay builds the compact block off the network thread, and only when a peer would be offered the block.** A missing body still goes out as headers. A failed build is logged and that announcement is skipped. A failed compact tip announcement still ends that session. An unsolicited compact block stores its header on that same pool.
- **Header reads for initial download no longer stall the header thread.** Choosing which peer downloads blocks, and checking a candidate fork, read the confirmed header without holding the coordinator lock. A straight extension is not rewound. The commit is skipped when the header thread has already moved the tip to a different block.
- **A headers batch that was already read is stored even when the send budget is spent.** The node can ask again on a later poll. Follow-up block and header requests wait until the writer drains. New `getheaders` and `getblocks` requests still stop at that budget.
- **A block is marked in flight only when its request is queued.** Two peers can still look at the same announcement. If the queue fails, the mark is released. A header job that does not finish on the session does not leave the hash stuck.


- **Initial-download eviction strikes follow the peer, not the TCP port.** Onion peers that share a port no longer share a strike count, and a cooldown no longer hides other onion addresses. A strike is dropped after the address leaves the address book and the cooldown has ended.


- **Onion seed nodes use the configured SOCKS proxy.** `--seed-node` and `seed_node=` onion addresses no longer fail at runtime with `bad seednode address: invalid IP address syntax`. Both the empty-address-book dial and delayed fallback use overlay-aware dialing. Seed nodes remain disabled under `connect=`.


- **After catch-up, outbound full-relay peers fill up to `--max-outbound`.**
  The first tip-follow dial is no longer a one-shot of at most 3, and a
  shortfall is refilled on the connect-redial interval, including when
  `--seed-node` learns addresses into an empty book. `--trusted` still
  fills that quota. A full quota still rotates one outbound full-relay
  peer when the tip is stale and seeds are enabled. `--connect` and
  `--trust-peer` stay pinned to those addresses.


- **A missed overflow-header write does not seal the tip.**
  Open keeps the creates the durable locator and checkpoint headers still
  name. A withheld overflow row cuts only the create it belongs to. A
  failed read of that row's locator slot stops open. A
  disconnect that dies while shortening those files reopens at that prefix
  instead of refusing the datadir. Input edges for the kept creates stay
  put when that shorten is replayed. A body shorter than the prefix still
  does not open, including when the locator and the checkpoint already
  agree. A body longer than it is cut back to the prefix.


- **An API log line is cut on a character boundary.** A cut through the middle of a character no longer spins.


- **The address book stores only nets this process can dial.** Onion requires `--proxy` or `--onion`, I2P requires `--i2p-sam`, and CJDNS requires `--cjdns-reachable`. `--only-net` drops the other rows, including ones loaded from the peers file. If that leaves nothing to dial, catch-up stays open instead of treating the stored tip as current. An empty book whose seed addresses are still arriving through a proxy stays open the same way.


- **A spend reads the output it spends, not every output of its parent.**
  Resolving a prevout decoded the whole funding transaction and kept one
  output, so validation cost grew with the parent's output count: a block
  of 2,000 spends of one 20,000-output transaction took seconds. The store
  now reads one body span per parent and decodes only the spent outputs,
  on mempool accept, block proposals, the `submitblock` pre-check, and the
  fee stamp at connect, each reading a parent once per block. (#1349)


- **`getblocktemplate` proposal mode applies BIP113, BIP68, and the
  version floors.** Once BIP113 is active and the height is not 0, a time
  lock is final only below the parent's median time, the same cutoff connect
  uses. Before that, the cutoff is the proposal's own timestamp. A spend
  whose relative lock is not met is `bad-txns-nonfinal`. A block below the
  BIP34/66/65 `nVersion` floor is `bad-version(0x…)`. Each of these blocks
  used to pass as a proposal, while Core and `submitblock` rejected it.


- **A fresh `--proxy` datadir waits for its seeds.** Catch-up read the dial
  targets before any SOCKS seed addr-fetch had answered, so a node with an
  empty book shut down about 60 ms after start. It now waits up to 180 s
  for a seed's `getaddr` reply to be learned (a self-announce does not
  count) and re-queues the seeds every 60 s while no addr-fetch session is
  live. With no reply, the empty book takes the incomplete path as before.


- **`--proxy` no longer panics on the DNS seed addr-fetch dials.**
  With a proxy, each DNS seed is dialed by name through SOCKS. The
  outbound session parsed that name as an overlay address and panicked
  the dial task. The seed is now dialed by name, with the `0.0.0.0:port`
  peer identity it had before the overlay `NetAddr` tracking.

- **IBD orchestration does not read the header store for the tip.** Confirm publishes the tip hash when the tip moves, and header intake remembers each block's parent, so the main loop can offer blocks and judge forks without waiting on disk. A leftover body that does not extend the tip is not offered. A rewind waits out an open tip flush instead of disconnecting during it. Open refuses a confirmed tip that has no header.


- **An empty header queue during IBD asks from the stored tip.** A reply that continues that tip is written onto the queue even when it stops short of the next checkpoint, so block download can resume when a restart kept the walk checkpoint and not the headers in between. A reply that misses the checkpoint does not occupy the gap, and a later reply that meets it replaces the short guess. A `headers_done` latch that never proved a walk opens again when a peer is ahead. A proved walk already at the confirmed tip reopens only for a one- or two-block hole. A connecting peer still gets the one initial headers sync.


- **`reconsiderblock` activates the most-work chain, as Core does.** Each
  restored path used to be re-applied on its own, so a chain that only
  outweighed the tip as a whole stayed inactive. A branch that fails to
  connect no longer stops the next one. A restored leaf that loses, and
  was connected before, now stays a valid fork, so a later
  `invalidateblock` can return to it. That later walk keeps the usual
  10,000-block side-branch limit; only the reconsider itself walks
  restored blocks past it.


- **`reconsiderblock` clears `invalidateblock` on a side block.** The body
  stays parked. A resubmit of that block is `duplicate`, and a heavier
  child of it becomes the tip.


- **The mempool is brought up to the new tip before peer relay starts.** A block that ends initial download removes the pool transactions it confirmed. Later blocks do that too, including blocks catch-up is still writing. `getblocktemplate` no longer sees that leftover pool and returns `-10` while startup is still packing the scripthash index.
- **Transaction relay and the fee filter turn on when initial download ends,** including while startup is still waiting out the follow-up headers round. A node that is already past initial download when indexing finishes sends the fee filter as relay turns on. High-bandwidth peers and compact-block requests start when transaction relay does. A block accepted after the scripthash pack turns relay on and sends the fee filter before that selection. A tip announcement is still a compact block while relay is off. The pack itself does not relay transactions.
- **A store fault leaves the pool unmaintained and does not advertise relay.** The next wake tries the removal again. Stratum v2 templates follow the same signal, so a relay pause does not stop them. A session that is still holding a template tries again on the template interval, so the tip that ends catch-up is not missed when relay turns on after that event. `-blocksonly` stays quiet. A block after initial download has already ended does not start this maintenance.
- **Outputs created while the scripthash index is catching up are scanned.** A create that lands after the index has already sampled a tip-ready state is scanned again, so that gap does not keep the node out of tip follow.


- **A reorg puts its disconnected transactions back on the new tip.** A
  reorg that replaced two or more blocks re-added their transactions on the
  fork point, before the new branch connected. A Core wallet sets a
  transaction's lock time to the height it last saw, so a transaction
  confirmed in the second disconnected block was not final there and was
  lost from the mempool and the orphanage. As in Core, the transactions go
  back once the new branch is connected, oldest block first. A transaction
  whose parent does not come back is dropped and does not wait in the
  orphanage (#1236).


- **A txid that repeats inside one confirm batch is handled like Core.**
  A coinbase can repeat once its first copy is spent: below BIP34, or after
  BIP34 when an old coinbase already pushed the later height. A spend now uses
  the copy that exists at its height, the outputs of a recreated transaction
  can be spent again, and BIP30 counts spends made earlier in the same batch.
  A retry after those bodies were already archived uses the same order.
  Before, IBD could halt on such a chain that Core accepts.


- **Shutdown waits for request-task mining and submit commands.** HTTP `generate`, `generatetoaddress`, `generateblock`, and `submitblock` stay in the active-command list until they return.


- **A failed read at open no longer rolls the tip back.** Tip-window revalidation treated an OS read error the same as a corrupt block, so one transient error on a recent record dropped the tip below that block and cleared its body association, again on every start. Open now stops with the read error and leaves the chain as it was, as Core does. A corrupt or missing record, or a stored length past the body read cap, still shrinks the tip.


- JSON-RPC accepts a request body up to 32 MiB, so `submitblock` and a
  `getblocktemplate` proposal can carry a block larger than 1 MB. REST
  stays at 2 MiB. A missing or wrong RPC credential is still rejected
  before the body is read.


- **Mempool entries carry `bip125-replaceable`.** `getmempoolentry`,
  verbose `getrawmempool`, and verbose `getmempoolancestors` /
  `getmempooldescendants` now return Core's field: `true` when the
  transaction or an in-mempool ancestor has an input sequence at or below
  `0xfffffffd`. Full RBF still replaces an opt-out transaction. Typed
  clients such as `bitcoincore-rpc` require the field and failed to decode
  the entry without it.
- **`getblockstats` returns `utxo_size_inc` and `utxo_size_inc_actual`.**
  As in Core, each output adds its serialized size plus 40 bytes, each
  spent prevout subtracts the same, and `utxo_size_inc_actual` counts only
  outputs that enter the UTXO set. `bitcoincore-rpc` requires both fields.
  A `stats` list that names neither skips the prevout reads. The Core
  functional harness no longer computes them in its proxy.


- **`gettxout` hides an output of a mempool transaction that another mempool
  transaction spends.** The confirmed branch already did. A wallet that
  picked coins with `gettxout` (default `include_mempool`) saw its own
  unconfirmed change as still spendable.


- **`getblockheader` and `getblock` on a held side block report its height
  and chain work, as Core does.** Both left out `height`. `getblockheader`
  reported only that block's own work as `chainwork`, and so did
  `getblock` when the parent was not on the active chain. Both still need
  the block's ancestors to be held or stored. Once a held ancestor is
  evicted from the held-body cache, `height` is left out and `chainwork`
  is that block's own work, as before.


- A too-long RPC unix socket path no longer drops the TCP listener. `stop`
  still shuts the node down.


- RPC connections now expire stalled headers, request bodies, and idle
  keep-alive sockets after 30 seconds, freeing capacity for TCP and Unix-socket
  clients. Complete long-poll RPC requests keep their existing deadlines.


- **`scriptPubKey` `type` spots bare multisig the way Core does.** Every
  key must now be a 33- or 65-byte public key, and the script needs a
  key count. Up to 20 keys are allowed, and a count of 17 to 20 is a
  one-byte push. `5101ab51ae` and a script with no key count are now
  `nonstandard`. A 17-key multisig is now `multisig`. `multi(…)` in
  `desc` uses the same check and also turns away hybrid keys, so a
  hybrid-key multisig stays `multisig` while its `desc` is `raw(…)`, as
  in Core.


- **`scriptPubKey` `type` is `nulldata` only when Core says so.** Core
  needs the bytes after the leading `OP_RETURN` to be push-only: each one
  is a complete data push or an opcode up to `OP_16`, with `OP_RESERVED`
  and `OP_1NEGATE` allowed. Any other opcode after `OP_RETURN`, or a
  truncated push, now gives `nonstandard`. Examples are `6aac`, `6a6a`, and
  `6a4c`. A bare `6a` and a push of any size stay `nulldata`.


- **`scriptPubKey` `type` spots pay-to-pubkey the way Core does.** The
  key's first byte must now match its size: 02 or 03 for a 33-byte key,
  and 04, 06, or 07 for a 65-byte key. `2105…ac` and a 65-byte key that
  starts with 02 are now `nonstandard`. `pk(…)` in `desc` uses the same
  check and also turns away hybrid keys (06 or 07), so a hybrid-key
  script stays `pubkey` while its `desc` is `raw(…)`, as in Core.


- **`scriptPubKey` `type` is `nonstandard` for a version 0 witness
  program that is neither 20 nor 32 bytes, as in Core.** A version 0
  program is a key hash at 20 bytes and a script hash at 32. Any other
  length, such as `0003abcdef`, was `witness_unknown`. It is now
  `nonstandard`. Versions 1 to 16 that are not taproot or an anchor stay
  `witness_unknown`.


- **When the address book is not empty, a seednode is added 10s after RPC is up once an outbound dial has been tried, unless two outbound full-relay peers are already up.** `setmocktime` counts in that window. An empty book adds the seednode as soon as tip-follow is ready. The dial itself is often during catch-up, before the port accepts.


- **A reorg longer than eight blocks is announced with one inv.** Reorg
  announcements wait out a short burst so the peer sees the final tip.


- **LND and other btcd `rpcclient` users can broadcast.** That client reads
  `/rbitcoin:` as Core before 0.19 and sends `sendrawtransaction` a boolean
  `allowhighfees`, which was `-3 maxfeerate is not a number or string`.
  `true` now lifts the fee cap and `false` keeps the default 10000 sat/vB.


- **`sendrawtransaction` of a confirmed transaction with an unspent output is `-27`.**
  The message is `Transaction outputs already in utxo set`. It was `-26`
  `missing-inputs`, which wallets treat as a double spend. The check is
  after `maxburnamount` and before the version and `maxfeerate` rejects.
  A confirmed transaction whose outputs are all spent stays `missing-inputs`,
  including when its historical fee is over `maxfeerate`. An input that is
  not a coin (genesis, unspendable, or archive-only) stays `missing-inputs`
  for the same reason.
  The genesis coinbase stays `bad-txns-is-coinbase`.


- **`sendrawtransaction` of a missing or spent input is `-25`.**
  The message is `bad-txns-inputs-missingorspent`. It was `-26`
  `missing-inputs`. `testmempoolaccept` still reports `missing-inputs`.
  A spend of an unspendable output that is still in the mempool stays a
  script reject. A confirmed input that is not a coin stays the `-25`.


- **`setmocktime` wakes live sessions.** Ping and timeout checks on those
  sessions run on that call, instead of waiting for the next 50 ms tick.
- **`waitforblock` and `waitforblockheight` return a tip-read error on the
  poll that sees it.** A missing tip or a failed header read no longer
  holds the call until the timeout.
- **`invalidateblock` wakes `waitforblock`, `waitforblockheight`,
  `waitfornewblock`, and a `getblocktemplate` longpoll.** The tip that call
  leaves, including a replacement fork, is what those waits see. A mempool
  eviction or admit while that call is still choosing the tip does not
  publish the stump. A pool that is still catching up publishes that same
  fork tip.
- **A failed block connect still wakes a `getblocktemplate` longpoll.** An
  admit or `prioritisetransaction` during that connect used to leave the
  longpoll parked until the next tip or the two-minute timeout. Dropping
  the template hold publishes the generation when it moved.
- **Invalidating the tip does not inv a stump the peer already walked
  past.** Electrum still full-rescans. A reorg onto a block the peer does
  not have still announces.


- **Electrum rejects a parameter that is not a string.** The error is `param {idx} expected string`.


- **The `--max-sh-creates` refusal names the real numbers.** It read
  `(default 10000)` whatever the configured cap was. It now reports the
  scripthash's create count and the cap in force, for example
  `scripthash join exceeds --max-sh-creates (14437 creates, cap 10000)`.
  Esplora still answers 503.


- **Scripthash history follows `--sh-index`.** After the index has been
  built, a start without the flag kept answering `get_history`,
  `get_balance`, and `listunspent` from the frozen index. Those methods
  now fail with `scripthash index disabled`, including a call that
  names `asof:`. Turning the flag back on still serves the index that
  is already on disk.


- **A one-block reorg no longer rewrites a large scripthash once per output.**
  Disconnect drops that block's creates from the tail of the key. The previous
  pages stay readable until the new tail is the head. A failed undo clear puts
  that tail back, and a full disk cannot tear the index.


- **Address views list coins only.** Electrum `listunspent` and Esplora
  `/utxo` listed `OP_RETURN` outputs (witness commitments included) and
  scripts over 10,000 bytes as unspent. Balance, `chain_stats`, and the
  `/txs/summary` value counted them. Those outputs are now skipped, and the
  paying transaction stays in history. The genesis coinbase no longer
  appears in any address view: Electrum showed it as a height-0 (mempool)
  row and as spendable. This is a read-time filter. An existing scripthash
  index does not need `RBITCOIN_SH_FORCE_REBUILD`.


- **Silent Payments remote scanning:** recognize BIP-352 labeled payments by
  deriving the labeled spend key, including change label 0. Previously, label
  numbers were used as output counters and labeled payments were missed.
  The scan shares the transaction secret and counter tweaks across labels
  and outputs instead of repeating their scalar multiplications.
  Official receiving vectors cover even/odd parity, large labels, mixed and
  multiple outputs, and change with no explicit label list.


- **Open does not publish the spend marker ahead of the files it covers.**
  Replay flushes those stems and the spender index before the marker file
  is written, even when the replay files were already clean. If that flush
  fails, the previous marker stays.


- **IBD disconnects a peer for its own silence.** Getdata must already be on the wire, and that peer must have sent no bytes for 30 seconds. A peer with nothing assigned is left alone. One quiet peer is disconnected even if other peers are still delivering blocks. Pings do not count as block progress. When every assigned peer is still sending but none has delivered a block, one of them is disconnected. Tip motion and a later getdata write do not refresh either clock.


- **An IBD stall window starts when its first getdata is written and ends when that peer owes nothing.** Time spent idle between batches no longer counts against the next ask. A later getdata while a hash from that window is still outstanding does not move the deadline.


- **A lone stamp reject no longer asks for its body again while the verdict is still in flight.**


- **A scripthash or index write-behind IO error exits non-zero.** It used
  the same shutdown as SIGTERM, so `Restart=on-failure` left the unit down.
  SIGTERM, Ctrl+C, and RPC `stop` still exit 0. A tip-connect store fault
  still keeps the session and does not exit; it releases the body ask so
  the block can be fetched again, including after a reconstructed compact
  block.


- **Opening an existing store without `store.secret` fails closed.** The open
  path used the create-time loader, so a missing secret file was replaced with
  a fresh random key. Every stored script/witness would then decode as garbage
  and the keyed `tx.head` probes would miss, with no error at startup. Open now
  refuses a missing secret as corruption; only datadir create generates one.


- **`submitblock` accepts a side-branch block that spends its side parent's
  outputs.** It used to answer `bad-txns-inputs-missingorspent` and remember
  the block as invalid, so the node then refused that chain from peers too
  and stayed on the old tip. For a block whose parent is off the best chain,
  input checks now wait for the branch connect, as in Core. A heavier branch
  that fails there returns Core's reason: `in < out` and `double spend in
  block` map to `bad-txns-in-belowout` and `bad-txns-inputs-missingorspent`,
  and no reason carries a doubled `consensus: ` prefix.


- **`submitblock` accepts a block again once the clock catches up to it.**
  A block more than two hours ahead of the node clock is rejected as
  `time-too-new`. The node used to remember that block as invalid, so a
  later submit of the same block answered `duplicate-invalid` and its
  children were refused until restart. As in Core, `time-too-new` is no
  longer remembered, and the same block is accepted once its time is
  within two hours of the clock. A block on a side branch is answered
  `time-too-new` too, and it is judged on that same node clock, including
  under `setmocktime`. A side block uses the same BIP22 reason as a tip
  block. `time-too-old` is not remembered, so a second submit still answers
  `time-too-old`. `bad-diffbits` is remembered.


- **`submitblock` adds the coinbase witness reserved value like Core.**
  A block with a witness commitment and no coinbase witness was rejected
  as `bad-witness-nonce-size`. Core fills in 32 zero bytes once segwit is
  active, and mining software may leave it out.


- **The SV2 Template Provider no longer drops a client that is quiet after setup.** A session that sent nothing for 10 s after its first `CoinbaseOutputConstraints` was closed, but Stratum v2 reference pools and job declarators send nothing between shares, so a pool connected, got its first template and was disconnected 10 s later (and shut down). There is now no idle deadline by default. `--sv2-tp-idle-timeout SECS` (conf `sv2_tp_idle_timeout`, 0 to 86400, `0` = off) restores one for operators who want it. The setup deadline is unchanged.


- **A taproot script-path tweak at or above the curve order fails the commitment check.** `TapTweakHash::to_scalar` panics on those 32 bytes. The check now returns the same witness-program mismatch Core returns from `CheckTapTweak`.


- **SIGHUP, SIGUSR1, and SIGUSR2 shut the node down.** They take the same
  path as SIGTERM and SIGINT, including the spend-durable flush. Closing a
  terminal, a logrotate `postrotate`, or `systemctl reload` no longer skips
  that flush.


- **A store write that fails while connecting a block does not leave body bytes ahead of the output index.** `gettxout` does not return another output's value or script. The block is not marked invalid, and a later connect of that block succeeds once writes work.
- **Open repairs a torn tip instead of sealing it.** A short checkpoint, an output index ahead of the witness index, or an overflow row past its header reopens at the last output those files still name. A missed overflow header is retried before a later block is published. A withheld index header does not seal the new tip and does not publish the spend-durability mark there. `--prune-seqsigwit` stays on the last sealed tip when a later index header is withheld, in tip mode and on the next initial-download batch. Disconnecting a block that was never sealed does not move that tip.
- **Open truncates a body header that ran ahead of the output count.** A body header short of the index count is corrupt. A real consensus failure is still recorded in `store/block.invalid`.


- **A block that every peer was asked for, and none delivered, is asked for again.** Those finished requests used to count toward the cap, so once each peer had been asked and then dropped, nothing requested the block again. Download sat at that height with idle peers and an empty queue until restart. A hole with finished requests and no live request is raced again, up to the cap. When every connected peer has already been asked, the one that has waited longest is asked again after that wait expires. Finished requests still count toward the cap while a live request exists.


- `--trust-peer` rejects an extra P2P listen address the same way it rejects
  `--listen`. A config that names a trust peer and then adds one no longer
  passes startup, and `addnode` of an address fails when no dialer is
  attached instead of remembering that address.


- **OP_TUCK obeys the shared 1,000-item stack limit again, and RIPEMD160 /
  HASH256 reject an over-limit witness v0 stack instead of panicking.**
  Both regressed on master after v0.8.0, when the per-opcode stack check
  was folded into pushes.


- **Electrum balance and Esplora mempool totals keep a just-confirmed spend until the scripthash view includes its block.** Those reads used to drop the spend as soon as the chain knew the transaction id, one moment before confirmed history could see it.
- **Electrum balance subtracts a spend of a confirmed parent that is still in the mempool.** With relay off, that parent stays pooled after its block is in the scripthash view. The unconfirmed total used to add the new outputs on top of the confirmed parent.


- **Spending an unspendable output fails even when scripts are skipped.** An output whose script starts with `OP_RETURN`, or is longer than 10,000 bytes, is not a coin. The spend is a missing prevout on connect and `bad-txns-inputs-missingorspent` on a block proposal, with scripts on and under a height-only milestone. A 10,000-byte script that does not start with `OP_RETURN` is still a coin. The output stays in the archive.


- **A legacy `addr` in `fc00::/8` is CJDNS, and self-announce drops bogons.** The address book stores that prefix as CJDNS when CJDNS is reachable, and leaves it out when CJDNS is off. `--external-ip` no longer announces CGNAT, documentation, benchmarking, class E, Teredo, or `fd00::/8` while discover is on.
- **Initial download stops when the block after the tip keeps the wrong previous hash.** The third fetch stops initial download instead of downloading that block again. The process stays up. Without tip indexes it does not enter tip mode. Restart to resume.
- **An orphan that still needs another parent keeps the peer that announced it.** Disconnecting that peer drops the orphan.
- **A reorg that removes every create for a scripthash waits to publish the empty head until the shorter tip is durable.** A crash before that still has the creates.
- **A package that fails puts a lifted orphan back without peers that disconnected while it was out.** If that was the only peer, the orphan is dropped. A package that admits the orphan drops that in-flight record.


- **A datadir for another chain is refused.** `store/meta` still records
  magic and schema, not the network. When block 0 is already on disk, a
  start whose genesis hash does not match that block stops before peers,
  the peers file, and RPC. The error names the stored genesis and the
  started genesis. An empty datadir, and a datadir for the same chain,
  still open.


- **A scripthash index with no progress mark is rebuilt.** Restart used to
  treat a head with no include mark and no SEAL as caught up, so confirmed
  transactions in the gap never entered the index and later blocks were
  applied above it. Startup deletes that head and builds the index from
  the archive. A mark, or a SEAL when the mark file is missing, still
  resumes at the height it covers.


- **A header with an all-zero parent is stored only for genesis.** Any
  other such header was written to the header store with no proof-of-work
  or context check, from an unrequested block, a `headers` message, or
  `submitheader`. New rows are now refused, as in Core. An unrequested
  `block` with such a header gets the usual misbehavior penalty, and
  `submitheader` returns `Must submit previous header`.


### Security


- **Log lines escape control characters.** Text from a peer or a caller cannot forge a second log line or send terminal control sequences.


- **Self-announce stays on the link's network.** The daily `addrv2`
  self-announce put the onion, the I2P destination and `--external-ip` in
  one message to every peer, so a clearnet peer could tie the onion to the
  node's IP and an onion peer learned that IP. Each link now carries only
  the address of its own network: the onion over Tor (`.onion` peers,
  dials through `--proxy`, the onion listener), the I2P destination over
  I2P, a public `--external-ip` to direct clearnet peers, and an
  `fc00::/8` address only to CJDNS peers. Neither a `getaddr` reply nor
  `addrv2` relay passes on the node's own addresses after a peer gossips
  them back.

## [0.8.0] — 2026-10-09

Named published **0.8** line. **Not 1.0.** Patch branch is `v0.8.x`. Schema 26
opens a schema 24 or 25 datadir in place (`header.body` 96 B → 88 B, `meta`
rewritten to 26). A store older than schema 22 refuses (wipe + IBD), including
occupied **0.6.x**. Default mainnet `--milestone` still names height 840000
and skips scripts only on that header path once chain work meets the minimum.
Signet’s default milestone is 0. `--sh-index` default off. BIP324 v2-only.
GitHub Release: Linux musl (operator) + Windows CRT-static PE + Darwin aarch64.

### Highlights

- **Schema 26 opens a 0.7 datadir in place.** Schema 24 and 25 rewrite
  `header.body` from 96 B to 88 B and `meta` to 26. A store older than schema
  22, including occupied 0.6.x, refuses with one wipe-and-IBD line.
- **Mainnet script skip is path-anchored.** The default milestone still names
  height 840000 and block
  `0000000000000000000320283a032748cef8227873ff4872689bf23f1cda83a5`. Scripts
  skip only on that header path once chain work meets Core
  `nMinimumChainWork`. Signet’s default milestone is 0 (every script). An
  explicit `--milestone HEIGHT` stays height-only.
- **Initial sync keeps moving on ordinary connections.** One peer serves
  headers. The others download blocks, at most 64 blocks or 16 MiB in
  flight, sized from recent bodies. A peer holding the tip block is
  replaced only after 5 seconds, and only when a free peer would finish
  it in half the time. A full serve queue waits out the rest of a
  `getdata` instead of dropping it.
- **Consensus checks match Bitcoin Core where they used to disagree.**
  BIP30 is off only when the header at BIP34 height is that network’s
  BIP34 block, and it is always on from height 1,983,702. A confirm batch
  cannot spend an output created by a later block in that batch. The
  genesis coinbase is not a spendable coin. An empty signature in legacy
  `CHECKMULTISIG` deletes `OP_0` from scriptCode. A bad copy of a valid
  block is requested again and is not cached as invalid.
- **Peers and RPC fail closed under load.** Counts above 50,000 in `inv`,
  `getdata`, and `notfound` fail decode. Compact-block and block
  transaction counts are rejected before allocation. The RPC body cap is
  2 MiB, and a full work queue is HTTP 503 before the handler. A session
  pauses once its outbound queue passes 4 MiB. An unpaged scripthash join
  above `--max-sh-creates` (default 10000) is refused.
- **Wallets, Lightning nodes, and explorers have a setup guide.**
  `docs/wallets.md` and `docs/lightning.md`. Electrum and Esplora serve
  Electrum, Sparrow, Liana, Specter, Cake Wallet, BlueWallet, BitBox App,
  Envoy, and BDK (including Alby Hub). Wasabi’s full-node path uses
  `getblockfilter` and `--rpc-cookie-file` (HTTP Basic on TCP).
  `getnetworkinfo.version` stays 190000 (Core 0.19’s client integer); the
  semver stays in `subversion`. CLN (`bcli` and `sauron`), ldk-node
  (Esplora, Electrum, or REST), and LND with `bitcoind.rpcpolling` use
  this node as the chain source. Esplora `/internal/*` on the unix socket
  is the mempool.space electrs drop-in. `/fee-estimates` keeps the
  estimator’s precision. `/fees/recommended` and `/ws` are 404.
- **Feerate uses sigop-adjusted size.** Admission, RBF, eviction, estimates,
  and `-blockmintxfee` use `max(weight, sigop_cost × bytes_per_sigop)`
  (default 20, `--bytes-per-sigop`, `0` disables). A transaction whose sigop
  cost reaches the template budget is rejected. Template selection applies
  the mintxfee floor per chunk and keeps the block sigop cap.
- **Fee quotes follow a log grid and a fullness blend.** About 100 steps per
  decade from min relay (0.1 sat/vB) through 1000 sat/vB, plus one open
  bucket above that. The published rate is `(1−α)·history + α·live flow`.
  α is decayed admitted weight over about 1.44M WU (150s half-life). History
  is filled from `txstat` (at most 1 GiB; each block’s vsize-weighted p10
  of individual rates). `estimatesmartfee` returns `{feerate, blocks}`, or
  `{errors, blocks}` with no `feerate` when it has no estimate, and
  `feerate` is at least `mempoolminfee`.
- **Block filters and silent-payment tweaks build during IBD, and after
  it when they are behind.** With the index on from the start, each
  confirmed block is built on the script pool and appended on the confirm
  write. A restart gap of at most 2,016 blocks is sealed before confirm.
  A larger gap, including an index enabled on an already synced datadir,
  is built afterward by `rbtc-idx-wb` (`index: build`) and does not hold
  the node in initial download. `NODE_COMPACT_FILTERS` is advertised once
  filters reach the tip. With `--datadir-cold`, `blockfilter` and
  `sp_tweaks` must sit on the cold store.
- **Spend annotations recover after a crash past the tip seal.** A missing
  spent slot stays unspent until open replays above the `spend_durable`
  marker. `rbtc-spend-sync` checkpoints about every ten minutes, and once
  more on shutdown.

Thanks to @otaliptus for the security review, and to @dergoegge, @rob1ham, and @1440000bytes for earlier findings.

Thanks to @benthecarman, @average-gary, @bobberb, @Hero-Gamer, @bkeroack, @xstoicunicornx, and @RandyMcMillan for changes in this release.

### Fixed

- **`-blockmintxfee` floors whole chunks:** `getblocktemplate` / `generate`
  apply the floor to each chunk's modified feerate (Core `BlockAssembler`)
  instead of filtering txs one by one after selection, which could drop a
  low-fee CPFP parent and keep its child (`bad-txns-inputs-missingorspent`).

- **Sigop-adjusted policy size:** feerate, RBF, min relay, package min
  relay, chunk ranking, eviction, fee estimation and `-blockmintxfee` use
  Core's `max(weight, sigop_cost × bytes_per_sigop)` (default 20, new
  `--bytes-per-sigop`, `0` disables). `getmempoolentry` /
  `testmempoolaccept` `vsize` and `getmempoolcluster` weights report it;
  `weight` and the block weight budget stay raw. Cluster and package limits
  also stay raw, unlike Core, so a sigop-dense tx is priced higher but not
  capped below the block sigop limit. A sigop-dense tx no longer looks
  cheaper than it is.

- **Mempool sigop cost:** admission rejects a tx whose BIP16+BIP141 sigop
  cost reaches the template budget (80,000 minus `--block-reserved-sigops`,
  default 400), using the same strict limit as template selection. The reserve
  is configurable from 0 to 80,000. Every live entry records its full cost.
  The sidecar is schema 3; schema 2 pools soft-migrate on open and the hub
  recomputes the cost, dropping entries whose inputs no longer resolve.
- **An invalid script from a peer adds 10 to that peer's ban score.**
  Consensus block flags are unchanged. There is no 16_000 standard sigop
  cap (Libre policy); the only sigop reject is the whole-block limit above,
  checked before the interpreter.
- **Full-mempool fee floor follows evicted feerate.** While the mempool is
  at the weight cap the static bump remains, and an evicted chunk raises
  the floor one sat/kvB above that chunk so the same-rate transaction cannot
  re-enter. Below the cap the bump decays by half every 12 hours.
- **Cluster limits are one walk per insert.** A transaction that spends
  several mempool parents no longer rebuilds the cluster once per input.
- **Orphan admission when every parked tx is inside a per-peer reserve.**
  Eviction still prefers orphans outside that reserve, then drops the
  oldest reserved one so a newer orphan is not refused. Peer weight is
  kept per announcer. An orphan older than 20 minutes is dropped on the
  next insert. Non-standard shape (weight, dust, scriptPubKey, annex) is
  rejected before the tx is parked.
- **Spend annotations survive a crash after the tip seal.** A missing
  spent slot is unspent, so open replays annotations above the
  `spend_durable` marker (a missing file replays from genesis) and only
  then advances the marker. `rbtc-spend-sync` `sync_data`s those stems
  about every ten minutes, and once more on shutdown, not on every Class C
  barrier. The tip
  window stays at least 6 blocks and reaches back to the durable-through
  height. `tip_seal`, `tx.head` meta, and the marker `fsync` their parent
  directory after rename.
- **Addr relay no longer goes to every peer.** Each address is sent to
  one or two neighbors. A peer can relay 1000 addresses, then the bucket
  refills at a tenth of an address per second.

- **Tor cookie auth is SAFECOOKIE only.** A control port that does not
  advertise it, or a cookie that is not 32 bytes, does not send the raw
  cookie. A new datadir is mode `0700` and is not chmodded if it already
  exists. `rpc.sock` and the Esplora unix socket take their mode at bind.
  A loopback `--net-permission` does not cover an onion or I2P address.

- **Per-peer send buffer:** each session stops serving the next request
  once its outbound queue is past 4 MiB (headers, inv, notfound, tx, addr,
  and block bodies all count). The reader waits until the writer drains.
  One block reply may still land past the cap. `getaddr` is answered once
  per connection.
- **Milestone anchor:** signet’s default milestone is 0, so signet IBD runs
  every script (slower on purpose). The mainnet default still names height
  840000, and it skips scripts only when the header path contains block
  `0000000000000000000320283a032748cef8227873ff4872689bf23f1cda83a5` at that
  height, this block is the path hash at its own height, and header-chain
  work meets Core `nMinimumChainWork`. A low-work fork that only shares a
  height does not skip. Explicit `--milestone HEIGHT` stays height-only.
  Omitted mainnet `--min-chain-work` is that same floor.
- **P2PKH policy flags, RPC token, and inv cap:** `LOW_S`, `STRICTENC`,
  and `NULLFAIL` on a P2PKH input use the generic interpreter. The RPC
  token compare does not stop at the first differing byte, and a new
  token file is created mode 0600. `inv` / `getdata` / `notfound` counts
  above 50,000 fail decode. Peer command text in a log line cannot
  insert a raw newline.
- **Tip-accept lifetime:** the async accept job is `'static` and holds an
  `Arc` of the hub. Dropping a peer session does not free that hub under
  the job. Shutdown waits for the lane to go idle before the store flush.
  Dropping the node still aborts connect-retry.
- **RPC and Esplora limits:** bearer auth runs before the body is read
  (401 with no body bytes). The HTTP body cap is `RPC_MAX_HTTP_BODY`
  (2 MiB, 413 above it). `--rpc-work-queue` defaults to 16 (HTTP 503 when
  full). `0` and an omitted value are that same queue of 16. `waitforblock`,
  `waitforblockheight`,
  `waitfornewblock`, and `getblocktemplate` longpoll wait off the blocking
  pool. Esplora `X-Rbitcoin-Client` is a join key only for a unix socket
  or with join-header trust; loopback alone is not.
- **Scripthash join:** the default `--max-sh-creates` is 10000. An unpaged
  join above that is refused (`scripthash join exceeds --max-sh-creates
  (default 10000)`). **0** stays unlimited. A history request that names a
  page is still served and stops expanding creates once the page is full.
- **Electrum public surface:** silent-payment subscribe logs do not include
  the scan secret. The API log file is mode 0600. A missing or zero scan
  start is the last 256 blocks. The historical scan runs off the connection
  task, a few hundred heights at a time, behind 3 process-wide permits, and
  only one scan per connection. Outpoint subscriptions use the scripthash
  subscription cap. Tip restatus of those outpoints runs off the connection
  task.
- **BIP30:** enforced unless the header at BIP34 height is that network's
  BIP34 hash, and always from height 1_983_702. Signet and regtest have no
  BIP34 hash, so every block is checked. The two mainnet repeats stay
  exceptions. The txid batch is inside the structural `spent=` timer.
- **Witness padding:** witness commitment and unexpected-witness checks run
  before the block weight check. Those two failures are mutations, so the
  block hash is not cached invalid. A weight failure after a matching
  commitment may still be cached. One mutation classifier serves connect
  and both IBD reject paths.
- **IBD header and body intake:** a headers batch that fails validation
  does not grow the work path or explore lists (each list is capped at
  64). An unsolicited or already-queued body is dropped before the
  payload copy. Assign prices a new getdata hash at the largest received
  wire length among the most recent 32 bodies, never above 4 MiB. Until
  eight bodies have been recorded the charge stays 4 MiB. A hash already
  in flight on another peer is still issued and does not add another
  charge. A body that was requested is still queued.
- **Header accept:** a failed `ensure_header` does not hold the body or
  enter tip accept. A non-genesis block whose previous hash is all zeros
  is rejected while a tip exists. Work sums report overflow instead of
  wrapping, and a zero target is not turned into work.
- **Compact blocks:** a transaction count above the block weight limit
  divided by the minimum transaction weight is rejected before the slot
  vector is built. A peer keeps one partial. Another hash from that peer
  is a full `getdata`, not a second vector and not a ban.
- **Block decode tx count:** `decode_block_precomputes` rejects a count
  larger than the remaining payload divided by 10 before it allocates.
  A one-transaction block still decodes.
- **Signet solution:** a non-minimal CompactSize is a bad block. A witness
  count larger than the remaining bytes fails before allocation.
  PUSHDATA4 is parsed, and non-minimal pushes are re-encoded the way
  Core writes the modified coinbase.
- **Tapleaf `0x50` and a false witness program:** a future leaf whose
  version byte is the annex prefix commits and is not executed. An
  all-zero or negative-zero witness program fails before anyone-can-spend
  success, including inside P2SH. Tapscript still runs.
- **Corrupt store lengths:** a uleb128 payload wider than one bit at
  shift 63 is overflow. A seqsigwit script or witness length that does
  not fit the buffer is `Corrupt`, not a capacity panic. A BDZ file with
  a zero modulus or zero vertex count is `Corrupt` instead of a divide
  by zero. Truncating a sealed mmap after it is mapped is fatal external
  corruption.
- **CI quick checks share one runner.** Job `qc` runs fmt, ast-grep,
  deny, the script self-tests, clippy, then nixos-module-eval. `test`,
  `windows`, and `macos` stay on their own runners. Coverage waits for
  `qc` and `test`. Mutants are a nightly run, not a pull-request check.

- **Input backfill reads `seqsigwit.body` in 16 MiB spans.** Open used
  to `pread` the locator window and the body once per create. A chunk
  of 16384 creates now shares one locator read, and contiguous bodies
  share one pread. A partial `input.loc` resumes that walk when the
  next record still has an inline prevout.

- **Failed connects enter the stall cooldown.** An EOF or timeout takes
  the same strike ban as a relative-slow kick, so dead seeds stop
  occupying the only dial slots. Relative-slow does not disconnect
  while every address outside cooldown failed its last connect.

- **IBD redial breaks an all-cooldown book:** when more peers are
  needed and every candidate is cooling, dial the one tried least
  recently anyway. A successful connect clears that cooldown. Never
  tried sorts ahead of any attempt.

- **IBD eviction ages a peer's saved speed:** a quiet in-flight gap no
  longer rewrites the transfer EWMA. Relative-slow and tip-hole eviction
  score `ewma * 15s / (15s + age)` from the last qualifying rx, so a
  frozen high rate cannot hold the median up while peers that are still
  delivering get disconnected.

- **Store I/O lifetimes:** `push_pread` / `push_pwrite` are `unsafe` and
  require the buffer to stay live until the completion is harvested.
  `HeadDrainHandle` borrows the store until join. An `io_uring` enter
  failure with completions still in flight aborts, matching the drain
  hard cap, instead of returning into a buffer free.

- **Mempool script skip requires the wtxid:** a block transaction is not
  treated as already checked just because its txid is in the mempool.
  A script job whose prevout count does not match its inputs fails closed.

- **Block template sigop budget:** `getblocktemplate` / `generate` selection
  starts at the 400 coinbase sigop reserve and skips a chunk that would reach
  80,000 (Core `TestChunkBlockLimits`). Weight overflow also skips and keeps
  trying later chunks instead of stopping, so a sigop-heavy pool no longer
  yields a `bad-blk-sigops` template.

- **`getblocktemplate` `sigops`:** each row reports the entry's full
  BIP16+BIP141 sigop cost recorded at admission (Core
  `GetTransactionSigOpCost`), not legacy sigops × 4. P2SH and P2WSH spends
  were under-reported.

- **Weekday script-verify fuzz skip floor is 0.3%:** the 600s job lands
  near 0.43% real comparisons (2026-09-21..23). The 0.5% bar was the
  Sunday hour, which just clears it. A mute run still fails.

- **`cmpct_differential` extra `getblocktxn`:** agree whenever Core's
  indexes are a subset of ours, not only recipe `[1, 4]` vs `[1]`.
  Nightly `[0, 251, 229, 55, 51, 13, 10]` is ours `[2, 4]` vs Core `[2]`.
  Omitting an index Core requested still panics.

- **Unreachable I2P stays out of addrman:** without `--i2p-sam`, an addrv2
  I2P row is relayed and not stored. `getnodeaddresses` `network=i2p` is
  empty. Core `p2p_addrv2_relay`.

- **Orphan parent GETDATA flush cap is 100:** Core
  `MAX_PEER_TX_REQUEST_IN_FLIGHT`. A 25-tx ancestor package's missing
  parents fit one GetData (was 16).

- **create.loc SIMD is SSE2-only:** inclusive `u8 << 3` extracts the low
  prefix carry with `_mm_cvtsi128_si32(_mm_srli_si128(_, 12))`.
  `_mm_extract_epi32` is SSE4.1; nightly Miri rejected it (`unavailable
  target features: sse4.1`). Hosts with SSE4.1 already matched the scalar
  oracle.

- **sendraw / testmempoolaccept / submitpackage junk hex is `-22`:**
  those three share `decode_tx_hex` (`TX decode failed:`).
  `decoderawtransaction` is `TX decode failed` with no colon.
  Core `testmempoolaccept(['ff00baar'])`. String `rawtxs='ff00baar'` stays
  `-32602 rawtxs array required` (inventory skip).

- **`testmempoolaccept` confirmed spend is `txn-already-known`:**
  Active-chain lookup (`tx_fk_by_txid_tip` + `is_confirmed_strong`) before
  `test_accept`. Live mempool dups stay `txn-already-in-mempool`;
  archive-only after `invalidateblock` is not already-known.


- Mainnet BIP30 turns off above height 227931 only when the confirmed header
  there is Bitcoin Core's BIP34 block. The previous constant was a different
  hash, so every later block kept scanning txids for an unspent overwrite.


- **Compact fuzz shares Core's mock clock.** Header stamps stay within
  two hours of regtest genesis, and the follow accept uses that same
  clock. A split panic includes Core's `submitblock` reason.


- **Compact fuzz oracle clears a sticky invalidate.** After a compared
  accept, Core `invalidateblock` keeps the header invalid. The next
  `submitblock` of that body is `duplicate-invalid`. The harness
  `reconsiderblock`s once and scores the second reply. A reason that
  remains is still a disagreement.


- **BIP30 ignores unspendable outputs.** A repeated txid whose earlier
  instance has every spendable output spent is accepted even when that
  instance also carries an `OP_RETURN` or over-10,000-byte output.
  Bitcoin Core never adds those outputs to the coin view, so they could
  not be overwritten; rbitcoin rejected the block as `bad-txns-BIP30`.
- **The genesis coinbase is not spendable.** Bitcoin Core never adds the
  genesis block's coinbase to the coin view. A block that spends it is now
  rejected as a missing prevout on every connect path, with or without
  script checks. The transaction stays indexed for RPC and Electrum.


- **`--connect` peers are `manual`, as in Core.** `getpeerinfo` reported a
  `--connect` peer as `outbound-full-relay`. Core counts `manual` peers as
  preferred download peers, and so does this node now: one whose outbound
  peers all come from `--connect` or `addnode` replaces a stalling
  headers-sync peer instead of waiting on it. As in Core, a `--connect` peer
  is no longer dropped for missing `NODE_NETWORK`, and `--seednode` is not
  dialled under `--connect`.


- **A `--connect` address is redialled when its session drops.** Only
  `--connect` hostnames were retried. An IP, onion, I2P or CJDNS target got
  one dial at startup, so a node whose `--connect` peer restarted or was
  disconnected stayed without peers until it was restarted. As in Core,
  once the node follows the tip, every `--connect` target without a live
  session is redialled every 2 s, including any that the startup dial
  skipped (it dials at most three).
- **A redial does not stack while a dial is still connecting.** The 2 s
  redial of `--connect` and `addnode add` targets skips a target whose
  previous dial has not finished connecting. Before, a target behind a slow
  SOCKS circuit or a host that drops SYNs got a new dial every pass, and
  each one that connected became its own session. An outbound connect now
  gives up after 8 s (90 s for I2P), as IBD and tip-follow dials already
  did, so a proxy that never answers cannot hold a target forever.


- **Signet `OP_TRUE` can be mined on demand.** `generatetoaddress` /
  `generate` / `generateblock` work on regtest and on a signet whose
  challenge is exactly `OP_TRUE` (signet bits, empty BIP325 solution).
  `getblockchaininfo.signet_challenge` is present on signet. A signet
  solution failure is reported as `bad-signet-blksig`.
- **`getblockfilter` serves a sealed row, or one block past a sealed
  parent.** A best-chain height already in the index uses that row. A
  block whose parent filter header is sealed, including a stale branch
  walked back to that fork point, is rebuilt from the body. An unsealed
  best-chain gap is “Filter not found. Block filters are still in the
  process of being indexed.” An unknown `filtertype` is `-5`. REST
  `/rest/blockfilter/` stays watermark-only.
- **`submitpackage` package-evaluates a child-with-parents remainder.**
  Members that failed static min relay, the dynamic mempool floor, or
  missing inputs are retried together, including when the child spends a
  parent already in the mempool. The dynamic floor is waived when the
  remainder meets static min relay. Effective feerate for that remainder
  is the summed modified fees over the summed vsizes. Trim runs once
  after the package; a tx that was admitted and then dropped is
  `mempool full`. Package-admitted txs use the same relay-age clock as
  an individual admit, and `prioritisetransaction` deltas count in the
  feerate announced to peers. A member whose own feerate is above
  `maxfeerate` is rejected and does not rescue the rest of the package.
  An individual admit still reports the transactions it replaced.
- **`getmempoolinfo.maxmempool` is the virtual-size byte cap.** The hub
  budget stays weight (`--mempool-size-mb` × 1_000_000). The Core field is
  that budget divided by 4, the same unit as `bytes`.
  `rbitcoin_mempool_max_weight` still reports weight.
- **An unspendable output is still a coin.** A script that starts with
  `OP_RETURN`, or is longer than 10_000 bytes, resolves and fails in the
  script. Core functional `generateblock` text for that spend is shim-only.


- **Misbehavior no longer disconnects `noban` peers.** A peer with the
  `noban` permission (`--trusted`, or `noban` in `--net-permission` /
  `--net-permission-bind`) that sends an invalid block or header is
  logged and kept, as in Core.
- **Rejected block headers log Core's reason.** A block whose header fails
  contextual checks logs `bad-version(0x…)` or `time-too-new` again.
- **Relayed addresses go out in one `addrv2` per peer.** Previously each
  address was sent as its own message.
- **Parked RPC waits show in `getrpcinfo`.** `waitfor*` and a
  `getblocktemplate` longpoll are listed in `active_commands` while they
  wait, and a longpoll logs its request when it arrives.
- **A compact-block peer is not stuck on an old partial.** A peer's pending
  partial for a block that connected through another peer is dropped, so
  the peer's next compact block still gets `getblocktxn`.
- **Header sync on a fork no longer slows down with its length.** Each
  `headers` message stores only headers not already stored.
- **Ping timeouts wait for `--peer-timeout`, as in Core.** A mock-clock
  jump inside the peer timeout no longer drops a peer.


- **A same-slot store probe and a full RPC work queue no longer fail when the schedule is unlucky.** The probe keeps drawing until the mixed key shares the page, and a full work queue answers HTTP 503. A live follow session counts an unknown BIP324 short id as `*other*` and stays connected.


- **A taken Esplora port no longer fails the cross-surface journey.** The journey binds `127.0.0.1:0` and reads the address the node publishes under `{datadir}/run/*.addr`. A failed Electrum or Esplora bind is not retried on the tip loop.


- **Operator and schema docs match the node.** Blocks in transit per peer
  are 64. `--mempool-size-mb` is N × 1_000_000 weight units. Scripthash
  extract workers are one per 1.5 GiB. Confirm commits the height fence
  and `confirmed[]` before scripthash write-behind. Schema file headers
  are version 26, including block-filter kind 24 and `input.*`.
- **IBD and mempool operator notes match the code.** Densify is 32
  hashes per peer (64 for a fast outlier). Cluster caps are 64 txs and
  101 kvB. The mempool sidecar is schema 3. `tip: accept` is DEBUG.
  Linux falls back to pread when io_uring cannot open.
- **CLI names in the product docs are `--sh-index` and `--sp-tweaks`.**
  Electrum and Esplora start with the scripthash index off. `generate*`
  also runs on an `OP_TRUE` signet. Electrum `protocol_max` is 1.6.
  SV2 template-provider plans A–C are landed. CLN and ldk-node chain
  backends are the contract in `lightning.md` (Q-69 closed).


- **Operator schema upgrade matches schema 26.** Opening a schema 24 or 25
  datadir shrinks `header.body` from 96 B to 88 B and rewrites `meta` to 26.
  The operator table no longer describes a rewrite that stops at 25 or grows
  headers from 88 B to 96 B.
- **Finding 085 is closed on IBD.** A coinbase-less 64-byte body is a bad
  copy: IBD drops it and asks again, and does not cache the hash as invalid.


- **Electrum: an unused scripthash has status `null`, not `""`.**
  `blockchain.scripthash.subscribe` answered `""` for a script with no
  history, and a push for a script whose history emptied (an RBF victim)
  sent `""` too. The protocol says `null`, and wallets read any non-null
  status as a used address: Sparrow kept deriving past its gap limit
  (`../0/2542` on a wallet whose last used index is far lower) and filled
  the per-connection subscription cap. The subscribe reply and both
  notification paths now send `null`, and a subscribe that answered `null`
  still deduplicates a later push that is still empty.


- **Esplora paged address history is served above `--max-sh-creates`.**
  `/txs`, `/txs/chain`, and `/txs/summary` return their page when a script
  has more creates than the cap. Unpaged stats and `/utxo` still return 503.
- **`/txs/summary` rows include `tx_position`**, and `?asof=` is accepted on
  that route. The page stays 25 rows.
- **Esplora tx JSON omits an empty `witness`.** `inner_redeemscript_asm` is
  only the P2SH redeem script, and `inner_witnessscript_asm` is only a
  P2WSH witness script or a Taproot script-path leaf.
- **`/block/:hash/txs/:start` at or past the last tx is 404**
  `start index out of range`.


- **Fee estimates answer confirm targets between the computed depths.**
  The estimator still prices 1, 2, 3, 4, 5, 6, 10, 20, 144, 504, and 1008
  blocks. Any other target from 1 to 1008 is the straight line between the
  computed rates on either side, in whole sat/kvB, or the last defined rate
  past the far end. `estimatesmartfee`, `estimaterawfee`, and Electrum
  `blockchain.estimatefee` use that curve. Esplora `/fee-estimates` includes
  each integer from 1 through 25, plus 144, 504, and 1008, when that target
  has a rate.


- **Consensus: an empty signature in legacy `CHECKMULTISIG` deletes `OP_0`
  from scriptCode.** Core's FindAndDelete of an empty signature removes
  every `OP_0` opcode before the other signatures are hashed. We left
  scriptCode unchanged, so a spend that mixed an empty signature with
  signed and malformed ones could get the opposite result from Core,
  in either direction.


- **Consensus: a block that spends an output created by a later block is
  rejected in IBD and catch-up.** When several blocks were confirmed in
  one batch, an input could bind to a transaction in a later block of
  that batch. Bitcoin Core connects one block at a time and rejects the
  block with `bad-txns-inputs-missingorspent`; rbitcoin accepted it, and
  a later block could then spend the same output again. The batch is now
  rejected, and the retry names the spending block. A spend slot that
  names a confirmed spender below the output's own height is now a store
  invariant error, not an unspent output.


- **`getblocktemplate` fees come from the selection.** Each
  transaction's `fee` and `sigops`, and the `coinbasevalue`, are read
  under the same mempool lock that selected it. A transaction evicted
  while the template was built no longer reports `fee: 0` and
  understates `coinbasevalue`.


- **`gettxout` and `scantxoutset` no longer report the genesis coinbase.**
  Bitcoin Core never adds the genesis block's coinbase output to the UTXO
  set. `gettxout` for that outpoint now returns `null`, REST `getutxos`
  reports it as missing, and `scantxoutset` leaves it out of `unspents`
  and `total_amount`. Electrum and Esplora are unchanged; Esplora matches
  Blockstream/mempool electrs, which index genesis.
- **`getrawtransaction` refuses the genesis coinbase txid.** It returns
  Core's `-5` "The genesis block coinbase is not considered an ordinary
  transaction and cannot be retrieved". REST `/rest/tx/` answers `404`
  `<txid> not found` for that txid, as Core does.


- **`getblockfilter` does not rebuild an unsealed index gap.** A best-chain
  block whose parent filter header is not sealed returns “Filter not found.
  Block filters are still in the process of being indexed.” A block whose
  parent header is already sealed is still built, and a stale branch is
  rebuilt only back to that sealed fork point.


- **`getblock` verbosity 1 carries `size`, `strippedsize`, and `weight`**,
  as Bitcoin Core does. They come from `txstat` (no block reconstruct) and are
  left out only when the body is unavailable. Stock mempool's block indexer
  stores `size` NOT NULL, so without them every block failed to save
  (`Column 'size' cannot be null`) and its tip, fees, and block list stalled.


- **A `getdata` past the serve queue waits; it is not dropped.** When 16
  served blocks or 4 MiB were already queued to a peer, the rest of its
  `getdata` was dropped without a `block` or `notfound`. The peer waited
  until its stall timer, and an rbitcoin IBD peer then disconnected an
  honest node. As in Core, the session now keeps the rest of the request,
  sends the `notfound` it has, and serves every hash in order once the
  writer drains. No new message from that peer is read until then, but
  pings and the ping timeout still run. At most 16 served blocks sit in
  one peer's queue. A compact tip announce does not take a serve slot.
  A `getblocktxn` reply (`blocktxn` or the full block) does, until the
  writer drains.


- **A side branch with a bad header no longer rewinds the tip.** Headers on a
  held branch are checked before any disconnect. A later block that claims
  enormous work without a valid proof of work is remembered invalid, and a
  heavier valid held branch can still become the tip. A store fault during
  that check is not cached as an invalid block.


- **A header peer that does not answer is not asked forever.** One header
  request is in flight. The same peer serves the walk and the queue refill:
  refill while the download queue is under 16,000 headers, walk while it is
  above that and still under the 64,000 soft cap. When the ask expires, the
  reservation moves; a second miss disconnects that peer. A late reply from
  the peer that was asked still extends the header walk when it builds on
  the tip, and that accept is logged. A confirmed reorg below the milestone
  drops the latched block 840,000 hash and logs that script checks stay on;
  the old hash is not put back. A restart whose `header.adopt` is missing
  or does not parse does not restore checkpoints, and still notes queued
  headers that link from the confirmed tip, which can turn script skip back
  on. Checkpoints from a file that does not parse are not used.


- **A headers batch whose first header does not connect skips the longer
  prefix search.** After the full batch failed, IBD tried about ten longer
  prefixes even when the first header could not be stored. The search now
  stops after that first header fails. A connected first header still
  binary-searches the rest of the batch.


- **Header download refills while the walk runs ahead.** One peer does
  both lanes, and only one of them is in flight. Below 16,000 queued
  headers that peer refills from the stored tail; above that it walks.
  An empty queue is rebuilt from headers still on the work path before
  that refill. A reply is classified by the hash it builds on: a walk
  continuation is a checkpoint while the walk is ahead, and a stored
  header once the walk has caught that top.


- Header look-ahead stops asking a peer after one short reply that does not
  extend the candidate, once checkpoint work meets the floor. A full
  2,000-header window can still build a lighter fork, and a later block
  `inv` puts the peer back on the walk. The download queue still stops
  at 64,000 headers, and only one header request is in flight.


- Header look-ahead starts at the stored tip on the first ask. A solicited
  continuation of that tip is a checkpoint, so the walk runs ahead of the
  download queue and the `ibd: headers` line is logged.


- **IBD retries a wave after a local store fault in load, scripts, or
  write.** Load offered the wave's bodies back but left lookup's consume
  mark past them. Scripts and write, and an io_uring session recover in any
  of the three, did not offer them back at all. Lookup never took those
  heights again unless a later wave, a disconnect, or a reorg re-armed it,
  so near the tip IBD stalled. Each stage now re-arms lookup at the tip and
  then offers the bodies back. The retry keeps the whole wave, except a
  pin-stage fault in a multi-block wave, which retries one block at a time.


- **A peer can no longer make IBD give up on a valid block by sending a
  bad body for it.** A body with no transactions, garbage transactions,
  a repeated tail (CVE-2012-2459), a first transaction that is not a
  coinbase plus any 64-byte transaction, or witness data the coinbase
  does not commit to marked the block hash invalid, and IBD never asked
  for it again. Block checks now test the merkle root before the other
  body rules, as Bitcoin Core does. IBD treats these failures as a bad
  copy of the block: it drops the body and requests the block again.
  That request is no longer skipped: before, near the end of IBD, a
  block whose bad body was dropped could wait forever.
  When the bad body is checked in a batch with other blocks, IBD retries
  the batch one block at a time, so only the bad body is dropped.
- **IBD no longer stalls after a confirm reject.** A reject puts the
  bodies of the retried blocks back on the body queue and restarts the
  confirm lookup at the tip. A lookup pass that started before the reject
  could then move the restart point past those bodies, so they were never
  confirmed and IBD waited on blocks it already had.
- **IBD retries a rejected batch from the bodies it already has.** When
  a batch fails in the script or write stage and is retried one block
  at a time, its bodies go back on the body queue. Before, IBD
  downloaded them again.
- **IBD disconnects a peer that sends a mutated block.** The peer's
  address also cools down, so the block is requested from another peer
  when one is available. A `noban` peer stays connected, as in Bitcoin
  Core. Unlike Core, and unlike tip-follow, a manual (`--connect`) peer
  is also disconnected. Tip-follow `misbehaving` leaves a manual peer
  connected.
- **A block with a second coinbase or a repeated transaction is now
  remembered as invalid.** These blocks reported `bad-txns-duplicate`,
  the reason Bitcoin Core keeps for a mutated body, so the node did not
  remember them and asked for them again. They now report Core's
  `bad-cb-multiple` and `bad-txns-inputs-missingorspent`.


- **IBD no longer stalls when a peer re-sends stored headers.** Headers
  the IBD already stored keep the store row they were accepted with.
  Checking them again walked each one back to the connected tip, and a
  fresh mainnet sync from one peer stopped after 16 blocks.


- A restart at the validated tip leaves IBD once no connected peer can
  extend that tip. An advertised `version.start_height` on a chain nobody
  serves no longer keeps the node out of tip mode.
- A header the walk already holds is fetched even when every peer's
  connect-time `version.start_height` is still the previous tip. A block
  announced after restart is downloaded instead of leaving the walk one
  above the confirmed tip.


- **A re-sent header run past the height walk cap is one walk.** When the
  first stored header cannot resolve a height within 10,000 ancestor steps,
  that miss is kept on the batch. Later headers in the same run do not each
  walk to the cap again.


- IBD treats a tip gap as a hole once the body queue meets any of: a quarter
  of the confirm-time block window, a quarter of the configured assign-stop
  (default 1 GiB), or 1000 blocks. Below all three the gap is the frontier:
  tip+1 gets one peer and densify keeps filling ahead. Gaps in the queue
  count. The 100 MiB free floor remains the densify horizon only.


- **IBD no longer re-requests a tip-hole block from a peer that still owes
  it.** Dropping a tip-hole owner forgot the getdata it was sent, so the
  next assign pass asked the same peer again. Peers answer every getdata,
  so on signet with 30 peers they spent 77–85% of upload re-sending blocks
  already stored, and tip+1 waited behind those copies for up to 55s. A
  dropped owner now keeps the request and is not asked for that hash again.
  Peers who still owe the block count toward its race cap, so dropping one
  does not free a slot for a peer that was never asked.
- **A tip-hole owner with other getdata queued is dropped only when it
  is actually slow.** Every peer has several blocks in flight during IBD,
  so the owner was dropped and replaced on every 50ms assign pass. It is
  now dropped only after holding the hash for 5s, and only when a free
  peer's expected drain time is at most half the owner's.
- **Blocks held by a dropped peer are requested again right away.** A
  peer disconnected as stalled or relative-slow, or a notfound, freed its
  blocks, but densify had already moved its scan cursor past them, so they
  were requested again only once they held up the tip.   The cursor now moves
  back to the lowest freed height.
- **A hung densify block keeps its getdata when no faster peer has a free
  slot.** Erasing that record let a later pass ask the same peer again. The
  owner stays retired, and another peer is asked once a slot is free, even
  when the getdata window is already full.
- **An extra racer on a later gap waits on the current owner's ask.** The
  30s age was the time since the hash was first requested, so a peer asked
  just now could look 30s old after an earlier owner was dropped.


- **IBD no longer stalls on an undecodable block body.** A peer that
  answered `getdata` with the real header and transactions that do not
  parse left the body queued forever, so the honest copy was dropped and
  confirm stopped at that height until restart. Intake now refuses such a
  body and disconnects the sender, and lookup drops any queued row that
  does not decode. The hash is requested again and is never marked
  invalid.
- **A block with Core's 10-byte empty transaction is invalid, not
  undecodable.** Core reads an empty input list followed by segwit flag 0
  as a transaction with no inputs and no outputs and rejects the block.
  rbitcoin now decodes that encoding the same way and marks the block
  invalid, instead of refetching it and dropping every peer that serves
  it.


- **A peer that asks for a block this node cannot serve gets `notfound`.**
  Silence held that getdata until the 30s stall floor, so a lighter fork
  peer could pin a heavier tip for two stall waits. An unknown hash, a
  header-only row, and a pruned body are `notfound`. The peer is asked
  again later: a `notfound` before they have the block is not a ban.


- IBD enters tip mode once the proven header walk is at the confirmed tip
  and every peer that advertised a taller `version.start_height` has failed
  to extend it. One peer advertising a height no chain has no longer keeps
  the node in IBD after the last block confirms.
- A block announcement during IBD asks that peer for headers even when
  its connect-time `version.start_height` is below the header walk. New
  blocks found during a long catch-up are no longer ignored until tip
  mode.
- The `ibd: progress` percent, ETA, and `horizon=` count toward the header
  walk tip or the tallest connected peer still on the walk. A disconnected
  peer, or one that could not extend the walk, no longer sets the horizon.


- **Coinbase maturity holds inside one confirm batch.** When a coinbase and
  a transaction that spends it were in different blocks of the same write
  batch (IBD, catch-up, or reorg connect), the 100-block maturity check
  did not run, so a block that Bitcoin Core rejects with
  `bad-txns-premature-spend-of-coinbase` was accepted. The batch now marks
  each block's coinbase itself instead of reading `confirmed`, which is
  not yet written for those heights.


- **Index build refuses a parent or witness span past the published body.**
  The block's own txout span was checked against the file end. A parent
  txout, or a seqsigwit span for a P2TR output, was still read from the
  slab after that end had moved backward.


- **Scripthash index survives power loss.** Write-behind now syncs the
  scripthash tables before advancing the durable inclusion watermark.
  Before, an OS crash or power cut could leave the watermark claiming
  outputs whose index bytes were lost, so those addresses' histories
  stayed incomplete. DEBUG `tip: accept` is one JSON object; the sync
  time is `sh.sync_ns`.
- **Silent-payment tweak index survives crashes.** Each write is synced,
  and on start the index is trimmed to the chain tip and its last record
  checked. Before, a crash during a reorg could keep serving tweaks for
  blocks no longer on the chain, and a power cut could turn tweaks into
  "none" or make a height unreadable.


- **`invalidateblock` activates the most-work remaining fork.** Candidates
  were ranked by the work of their side branch alone, so an older, longer
  fork could outrank an equal-work sibling of the new tip and leave the
  node on the parent.


- **`invalidateblock` of the tip honors `preciousblock` on an equal-work fork.**
  The same tie rule as an ordinary reorg applies: more total work still wins,
  then the precious branch, then the earlier held tip.


- **Electrum and Esplora listen when `--sh-index` is off.** Address and
  scripthash methods still fail closed. With the index on, the listeners
  still wait until scripthash is caught up.


- **Tip-follow does not punish a manual peer for misbehavior, as in Core.**
  A `--connect` or `addnode` peer that sends an invalid block, an oversized
  `inv`, `getdata` or `addrv2`, or a bad compact block stays connected and
  its address is not refused. A mutated body during IBD still drops that
  peer unless it is `noban`. Protocol violations that Core answers with a
  plain disconnect, such as `sendaddrv2` after `verack` or a `tx` to a
  `--blocks-only` node, still drop a manual peer.
- **`addnode` opens no second session to a connected address.** `addnode
  onetry` or `add` of an address with a live session, or one still being
  dialled, dialled it again, and each dial that connected became its own
  session. As in Core, the RPC now succeeds without dialling. A dial now
  counts from the moment it is queued, so an `addnode` or `--connect`
  redial right behind another dial to the same address adds nothing.


- **A torn mempool sidecar no longer stops the node from starting.**
  The 5-second admit persist and shutdown flush sync `tx.body` before
  publishing `LIVE` slots, then sync slots before `meta`. Open keeps
  transactions still inside the logical body and drops the tail. An
  unreadable `meta` / `slots` / `tx.body` (bad magic, unknown schema, or a
  payload that does not decode or whose txid does not match the slot) is
  moved under `mempool/torn-<unix>/` and the node starts with an empty
  mempool. `fee_history` stays in place.


- **A replacement that pays the incremental minimum is no longer rejected for sharing a truncated sat/kvB bucket.** RBF requires a strictly higher true feerate, including when `fee × vsize` exceeds 2^64.
- **Advertised minimums match the fee the mempool enforces.** `getmempoolinfo.minrelaytxfee` and Electrum `minrelaytxfee` follow `--min-relay-tx-fee`. `mempoolminfee`, Electrum `blockchain.relayfee`, and the BIP133 feefilter follow the live floor, including the near-full bump and its decay.
- **An admission that evicts other transactions and then fails still publishes that higher floor.** `mempoolminfee`, Electrum `blockchain.relayfee`, and the feefilter update immediately, including when the failed transaction was the first member of a package.


- **A lower `--min-relay-tx-fee` is the fee peers are told.** The rolling floor starts at the configured minimum. It no longer stays at the default 100 sat/kvB, so the BIP133 feefilter drops with `-minrelaytxfee` once the node leaves IBD. An eviction that already raised the floor still holds.


- **Consensus: IBD marks a block that spends an unknown txid invalid.**
  A block on the best header chain that spends a transaction the
  connected chain does not have halted IBD as an engine fault, and the
  hash was never marked invalid. Bitcoin Core rejects it with
  `bad-txns-inputs-missingorspent` and follows another valid chain.
  IBD now re-reads the block's parents once the block extends the tip
  and the transaction index covers the chain, and marks the block
  invalid when a parent is still missing. A parent the index lost after
  a power loss is a store fault, not a verdict. A block whose parent
  miss is a store fault goes back for one retry instead of stalling
  IBD, and the check works right after a restart.


- The nightly mutants job no longer stops when a batch catches every mutant, and it no longer fails by copying the cursor file onto itself.


- A reconstructed tip block is announced as `cmpctblock` before connect to
  peers who sent `sendcmpct` announce=1 and already have the parent. Peers
  we only selected as compact sources no longer receive that announce.


- **NixOS index options no longer crash-loop the node.** `scripthashIndex`,
  Electrum, and Esplora pass `--sh-index`. `silentPaymentIndex` passes
  `--sp-tweaks`. The old spellings were rejected at startup, and systemd
  restarted the unit every 10 seconds.


- **Consensus: a P2SH spend whose scriptSig leaves 1000 stack items is
  invalid.** Core runs the P2SH scriptPubKey `HASH160 <20> EQUAL` on the
  scriptSig stack, and its 20-byte push goes past the 1000-item stack
  limit. We only compared the hash, so we accepted a spend that Core
  rejects.


- **A package is trimmed once, after every member is in.** A parent that is
  under the fee floor alone is not evicted before its paying child commits,
  so `submitpackage` does not answer `mempool full` for a package that fits.
  A package that does not survive that trim is rolled back, so the conflicts
  it replaced stay.


- **A txid parent is requested after the same peer's wtxid window ends.**
  Expiry matched the first announcement for that peer. When that row was
  the waiting txid parent, the in-flight wtxid window stayed indexed and
  no getdata followed.


- **Esplora `after_txid` is 422 when that tx is not in the script's history.**
  A cursor that exists somewhere else on the chain used to restart page 1.
  `/txs`, `/txs/chain`, `/txs/summary`, the address routes, and a multi
  POST now return `after_txid not found` and no rows.
- **`estimatesmartfee`, `estimaterawfee`, and Electrum `blockchain.estimatefee`
  use the 2-block rate for target 2.** Target 0 is still the next-block
  horizon. Target 1 stays the 1-block rate.
- **A shared orphan survives the other announcer's reserve.** Evicting
  peer B drops only B. Peer A's copy is still delivered when the parent
  arrives.
- **A tip shrink clamps the spend-durable marker.** Open revalidation and
  spend replay lower a marker that sits above the surviving tip, so a
  later confirm still annotates spends. A checkpoint cannot publish the
  pre-disconnect height over that clamp.
- **A newest-first scripthash page stops at the page edge.** An unspent
  tail no longer re-reads every older create.
- **A tip or compact block with a repeated transaction pair is not a
  block.** The merkle root can still match (CVE-2012-2459). Tip follow
  disconnects that peer. Compact reconstruction returns the hash to
  `getdata`.
- **`submitblock` of a sibling that spends a coin the tip also spent is
  inconclusive.** That header is not cached as `duplicate-invalid`.
- **A refused local I2P SAM port does not rotate the session.** The dial
  error is no longer classified as a dead `STREAM CONNECT`. A SAM reply
  of `INVALID_ID` still is.
- **Outbound dial keeps one onion or I2P seat when clearnet fills the
  batch.** A dead overlay peer is recorded on its real address. An
  unspecified version socket is not inserted into addrman.
- **An Esplora singleflight join does not put an older scripthash back
  over a newer last-1** for the same client. That includes a leader that
  is still inside its handler when the newer script finishes, and a waiter
  that resumes after it.


- A store whose `meta` is older than schema 22, empty or occupied, refuses
  with one wipe-and-IBD line before any table parser runs. Schema 22 and
  later still open, including the `create.loc.ovf` widen, the header
  size/weight rewrite, the inwit rename, and the `txstat` zero-extend.


- **A block proposal whose fees do not fit in `u64` is rejected.** Output
  totals, input totals, and the fee sum use checked addition. An overflowing
  sum is `bad-txns-txouttotal-toolarge`, `bad-txns-inputvalues-outofrange`,
  or `bad-txns-fee-outofrange` instead of a successful template check.


- **`getblocktemplate` proposal mode rejects an immature coinbase spend.**
  Spending this block's coinbase, or a coinbase still inside the maturity
  window, is `bad-txns-premature-spend-of-coinbase` before fees are summed.
  That spend no longer inflates the fee total returned to a template
  provider, and it no longer hides `bad-cb-amount`. An output whose
  creating transaction is no longer on the best chain is
  `bad-txns-inputs-missingorspent` rather than a mature input. Structure
  checks still run first.


- **A block proposal with a failing script is rejected.** After the coinbase
  amount check, proposal mode runs the block's script flags on the prevouts
  it already resolved. No second parent decode and no UTXO write. P2SH and
  witness sigops count toward the 80_000 block limit.


- **Spentness is probed on the connected create.** `gettxout`, mempool accept,
  the proposal check, and the Electrum and Esplora spent checks read the
  spender slots of the row on the best chain; a newer never-connected row for
  the same txid no longer hides a confirmed spend.


- **Pure replace-by-fee-rate compares the full product.** A replacement whose
  `new_fee * 4 * old_vsize` or `direct_fee * 5 * new_vsize` exceeds `u64`
  is held to 1.25× in `u128`, instead of a saturating multiply that can
  accept a rate below the rule.


- **Regtest enforces BIP34 from height 1, like Bitcoin Core.** Regtest kept
  rust-bitcoin's BIP34 height of 100000000, so a coinbase without the block
  height push was accepted where Core rejects it.
  `-testactivationheight=bip34@N` still moves the height. BIP30 stays
  enforced on regtest, because regtest has no BIP34 hash.


- **A spend of an output index past the parent's output count is a
  block reject.** A block that spends `(txid, vout)` where `txid` is
  confirmed, or created earlier in the same batch, but has no output at
  `vout` is rejected with `bad-txns-inputs-missingorspent`, as in Core.
  Before, load reported store corruption, IBD retried the block without
  end, and the tip path cached a store error string as the reject reason.
- **A store fault during tip connect or `submitblock` does not mark the
  block invalid.** A store IO error or a store invariant failure is no
  longer cached as an invalid block, and neither is a connect cancelled
  by shutdown. Before, the valid block was refused for the rest of the
  process. Consensus rejects are still cached. `submitblock` answers a
  store fault, including one reading the parent or tip header or a
  spent output, with RPC error `-25` (`RPC_VERIFY_ERROR`), as Core does
  for `state.IsError()`.
  A cancelled connect answers `inconclusive`, as Core does when
  shutdown interrupts the block check. Consensus rejects still return
  their BIP22 reason string.


- **A failed replacement keeps the transactions it conflicted with.** If the new transaction does not stay in the mempool, one-transaction submit and package submit put those conflicts back, including a conflict under the fee floor and a parent that only paid its fee together with its child.


- **Block header and block RPC match Bitcoin Core's JSON for inactive
  headers, genesis, and difficulty text.** `getblockheader` and `getblock`
  return a stored header that is no longer on the active chain
  (`confirmations: -1`, its own `previousblockhash`, and a Class A body when
  one exists). Genesis omits `previousblockhash`. `getblockheader` includes
  `nextblockhash` and `target`. `getblockchaininfo` includes `bits` and
  `target`. Difficulty uses 16 significant digits. `validateaddress` reports
  `isscript` for P2TR and P2A and omits witness fields on pay-to-anchor.
  `getmempoolinfo` includes `fullrbf`, `maxdatacarriersize` (null), and the
  cluster limits. BTC amounts print as 8-decimal numbers.


Script engine behaviour under policy flags now matches Core. Mempool
admission does not change: it still runs with consensus flags only.

- **NULLFAIL in witness v0 `CHECKMULTISIG` applies after the key walk.**
  A P2WSH multisig signature that matches a later key is no longer
  rejected when NULLFAIL is set.
- **STRICTENC and WITNESS_PUBKEYTYPE check the pubkey for an empty
  signature**, in `CHECKSIG` and in each `CHECKMULTISIG` pair checked.
- **DISCOURAGE_UPGRADABLE_WITNESS_PROGRAM matches Core.** Pay-to-anchor
  and a v1 32-byte program before Taproot are exempt. P2SH-wrapped
  v1+ programs are discouraged.
- **P2WPKH applies LOW_S and the STRICTENC hashtype check** when those
  flags are set, native and P2SH-wrapped.


- **WITNESS and TAPROOT script flags apply on every block, as in Core.**
  They no longer wait for the segwit or taproot height. Core's two
  mainnet exception blocks keep their replacement sets: the BIP16
  exception (170060) runs with no P2SH, WITNESS, or TAPROOT, and block
  692261 runs without TAPROOT.
  Witness sigops count on every block with the WITNESS flag. On a regtest
  chain with a later `-testactivationheight=segwit@N`, a v0 witness
  program spend below `N` is now held to the witness rules.
- **P2PKH spends enforce the 520-byte push limit.** The P2PKH fast path
  accepted a scriptSig push over 520 bytes (for example a pre-BIP66
  signature with junk before the hashtype). It now falls back to the
  interpreter, which rejects it as Core does.
- **P2WPKH signatures follow the DERSIG flag.** The P2WPKH fast path
  (native and P2SH-nested) required strict DER on every block. Core
  applies strict DER to v0 witness signatures only when BIP66 is active,
  and caps each witness element at 520 bytes. Both now match Core; this
  shows on a regtest chain with dersig activated after segwit.


- **`--sh-index` on an empty chain seals scripthash shards without reading
  the empty ingest table.** That walk is 2^25 slots per shard and was
  holding tip entry past the RPC cookie window.


- A scripthash pass-1 MPHF without `scripthash.head/NN.packed` is not a durable head. Restart after `DONE.keys` resumes pass 2 and pack instead of reporting Electrum-ready on an index that has no multi-script history. A finished unmarked head is soft-migrated.
- Electrum stays down when a durable scripthash head's inclusion floor is behind the tip, and the same process binds it once write-behind catches up. A cancelled extract names `scripthash.cold_progress` or `scripthash.unsorted` only when that path is on disk.
- A tip append onto an unsealed pass-1 head no longer hides the packed multi-script chain. Packing the shard drops that ingest row once main owns the key.


- **A signet block with no solution is checked against any challenge.** As
  in Bitcoin Core, a coinbase commitment without the signet section spends
  the challenge with an empty scriptSig and witness, and the challenge
  script decides. Before, such a block was rejected unless the challenge was
  exactly `OP_TRUE`.
- **The signet commitment rewrite matches Bitcoin Core byte for byte.** A
  zero-length `OP_PUSHDATA1/2/4` in the witness commitment is kept as its
  bare opcode, and a push longer than 65535 bytes is re-encoded with
  `OP_PUSHDATA4`. Before, the empty push became `OP_0` and the long push got
  a truncated `OP_PUSHDATA2` length, so the modified merkle root and the
  signet signature hash differed from Core.


- **Block sigop cap includes 80,000.** Admission and template selection
  allow a running cost of exactly 80,000, with `--block-reserved-sigops`
  counted in that total. A cost that would pass 80,000 is still
  `bad-txns-too-many-sigops`.


- **A re-connected block records its spends of earlier-archived outputs.**
  Confirm skipped the spent-slot read and annotation when a spend's parent
  was created in the same run, trusting a Class A pre-fill. A parent stored
  by an earlier batch (for example one rejected after its bodies were
  stored, then re-driven after a reorg) never got that pre-fill, so the
  slot stayed empty and a later block could spend the same output again.
  Only outputs this batch's Class A append wrote now skip the read.
- **A failed write after the tip commit no longer lets the next block
  validate without its spends.** If a confirm write failed after the tip
  advanced (for example in the spend annotate or the live index seal), the
  next batch read spent slots that were never written and could accept a
  double spend. The next write now replays the missing annotations first
  and logs `confirm: replay spend annotations`. If that replay fails, the
  batch is not validated.
- **A reorg no longer lets the spend checkpoint claim heights it did not
  annotate.** After a disconnect, `rbtc-spend-sync` could still publish the
  snapshot height from before the reorg. If the reconnect had not finished
  its spend annotate, a crash then reopened above those heights and did not
  replay their spends. A disconnect now lowers the snapshot to the new tip,
  a confirm write cannot raise it back over the tip, and the checkpoint
  stays below any height whose spend annotate is still pending.


- **A restart totals header work with two sequential reads of `header.body`.** One read ranks a stored side chain against the tip. The next fills chain work through the tip, from `nBits` alone. Catch-up finishes without a separate read of every header row. A header that arrives while that read is starting does not abort the search. A failed chain-work total does not keep a partial sum.


- **`submitblock` runs CheckBlock before inputs when the parent is known.**
  An equal-work sibling that fails CheckBlock is rejected and remembered.
  A second submit is `duplicate-invalid`. A block that will not connect
  used to be held as `inconclusive` when the failure was not in the cheap
  input checks. A valid sibling stays `inconclusive`. Merkle and witness
  mismatches are still not remembered.


- **`submitblock` reports `bad-cb-height` for a wrong BIP34 coinbase
  height.** It returned `bip34 height encoding`, which is not a Bitcoin
  Core reason. The block is still remembered as invalid.
- **A coinbase scriptSig shorter than two bytes is `bad-cb-length` once
  BIP34 is active.** The height check ran first and reported the BIP34
  failure. Bitcoin Core checks the length first.
- **`submitblock` checks the merkle root before the transactions.** A
  body the header does not commit to reported a transaction reason such
  as `bad-cb-missing` or `bad-txns-duplicate`. It now reports
  `bad-txnmrklroot`, as Bitcoin Core does.
- **`submitblock` reports Bitcoin Core's reason for a repeated
  transaction.** Every repeated txid was `bad-txns-duplicate`. Core keeps
  that reason for a repeat that leaves the merkle root unchanged. A second
  coinbase is now `bad-cb-multiple`, and any other repeat is
  `bad-txns-inputs-missingorspent`.
- **A transaction with no outputs or no inputs gets Bitcoin Core's reason.**
  `submitblock` and the block reject log said `no outputs` and `no inputs`.
  They now say `bad-txns-vout-empty` and `bad-txns-vin-empty`. The pre-check
  applies that before comparing input and output values, so an empty input
  list with an output is not `bad-txns-in-belowout`.
- **A block that spends an immature coinbase reports
  `bad-txns-premature-spend-of-coinbase`.** It said `coinbase immature`.
  The pre-check reports the same reason before `bad-txns-in-belowout`, for
  a same-block coinbase and for a confirmed coinbase inside the maturity
  window.
- **A cheap `submitblock` consensus reject is remembered.** A second submit
  of that header is `duplicate-invalid`. A merkle mismatch and a mutated
  duplicate are not remembered.
- **A block over the weight limit reports `bad-blk-weight`.** It said
  `block weight too large`.


- **Tapscript validation is linear in script, witness, and input count.**
  A leaf with deeply nested `OP_IF`s, many signature checks over a large
  leaf script, annex, or SIGHASH_SINGLE output, or many script-path inputs
  in a tx with large spent scriptPubKeys, cost quadratic CPU to validate,
  so one relayed transaction or block could stall script checks. The IF
  condition stack, the per-input sighash hashes, and the per-tx spent-output
  hashes now follow Bitcoin Core. Accept and reject results are unchanged.


- **Testnet3 BIP16 exception.** The testnet3 block Bitcoin Core exempts
  from script checks (`00000000dd30457c…a432b105`) no longer enforces
  P2SH, so full script validation accepts that historical block.
- **Testnet3 default milestone is anchored.** The omitted `--milestone` on
  testnet3 now requires Bitcoin Core's assumeutxo block at height 2500000
  and Core's testnet3 minimum chain work before it skips scripts, like
  mainnet. An omitted milestone previously checked every testnet script
  and testnet had no default minimum chain work. A chain that does not
  contain the anchor still checks every script. Testnet3 now uses Core's
  default minimum chain work, which also gates IBD state, relay, and
  low-work header handling until the chain reaches it.
- **Testnet3 header batches after a min-difficulty block.** A header
  within 20 minutes of a min-difficulty parent now takes the last
  non-min-difficulty `nBits` even when that header sits earlier in the
  same `headers` reply, as Bitcoin Core does. Before, the walk expected
  the min-difficulty limit, rejected the batch, and dropped the peer.


- **A miner can no longer get a valid block refused at the tip by first
  sending a fake body for its header.** A body with no coinbase that holds
  a 64-byte transaction can be the block's inner merkle nodes read as a
  transaction, so it matches the header's merkle root. The tip path cached
  that hash as invalid and then refused the real block. As in Bitcoin
  Core, such a body is now a mutated block on the tip, P2P `block`,
  compact block, and `submitblock` paths: a `block` message is dropped
  and its peer punished, a compact block falls back to a full download,
  and the hash is not marked invalid. `submitblock` also no longer caches
  a mutated body (for example padded witness bytes) as an invalid block.
  The IBD body path is covered by a separate change.


- **Tip-follow picks the held branch with the most total chain work.**
  Held side branches were ranked by work from their own fork point. A
  later branch with more total work could lose a tie to an earlier
  branch and never be tried. A branch that fails connect no longer
  hides a lighter valid branch that still beats the tip.
- **A failed block keeps the heavier valid part of its branch.** When a
  block in a side branch fails connect, the node stays on the blocks
  before it if they have more work than the old tip, as Core does. The
  failure is no longer reported for the valid block that triggered the
  reorg, so `submitblock` accepts it. The failed block itself is still
  rejected.
- **A side block's header is checked before the tip moves.** A sibling
  of the tip that claimed more work with wrong `nBits` disconnected the
  tip before it was validated and was not restored. `submitblock` and
  compact blocks could rewind the tip this way, one block per sibling.


- **`tx.head` no longer drops entries after a gap in Class A:** a confirm
  write that appends its bodies and then rejects on the planned-fk check
  leaves bodies the head never indexes. Segments rolled on entry count while
  the seal re-reads an fk range, so such a gap made the next seal cover the
  wrong range and lose that many real entries. IBD then halted on
  `missing prevout (leftover … leftover_n=0)` at every restart. Segments now
  own an fk span. Heads that already lost entries need `store/tx.head` moved
  aside once, so open rebuilds it from Class A (#843).


- **One peer is asked for an announced transaction.** A second
  announcement of the same wtxid or txid waits. Disconnect or `notfound`
  from the peer that was asked makes the waiting peer due. An inbound
  announcement is still requested immediately.


- **Mainnet no longer warns `Unknown new rules activated (versionbit 0)`,
  `(versionbit 1)` and `(versionbit 2)`.** The unknown-bit check counted
  blocks from genesis, so the CSV, SegWit and Taproot signalling periods
  looked like unknown rules. As in Core, blocks below `MinBIP9WarningHeight`
  (711,648 on mainnet, 2,013,984 on testnet3) no longer count, and mainnet
  needs 1815 of 2016 blocks (90%) instead of 1512.


- The Warnet kind image tag is the release `28.0.0` (not an rbitcoin
  version). Helm `semverCompare ">=0.17.0"` is true for that tag, so the
  chart writes `[regtest]` before the tank's RPC and `addnode` lines.
  `0.7.99` and any prerelease of it compare below `0.17.0` and omit the
  section. The compose example stays `rbitcoin-warnet:local`.
- Lab tanks copy node log lines to stdout when `RBITCOIN_LOG_STDOUT=1`,
  and the RPC proxy accepts Warnet's fork-observer `rpcauth` login for
  its whitelisted chain methods while the tank `rpcpassword` user stays
  unrestricted. A tank whose conf omits `head_scale` uses tiny heads
  inside the lab image; `head_scale=mainnet` still selects mainnet heads.


- **`getnetworkinfo`, `getblockchaininfo`, and `getmininginfo` answer
  quickly again.** Their `warnings` check read every header since genesis
  once per version bit on each call (about 4.7 s at mainnet tip). It now
  keeps its place and reads each completed 2016-block period once.

### Changed

- **Hostname `--connect` / `addnode`:** clearnet names resolve at each dial
  (`localhost` and a missing port use the network P2P default) on a blocking
  thread, and retry until a live session exists. `--connect` does not enable
  seed redial. If the first catch-up accepts nothing and the tip is still 0,
  the node enters tip-follow (16 blocks in flight, no return to the IBD
  window) so a late short-chain peer can attach. A non-zero tip stays in IBD.
  Relay stays gated below `--min-chain-work`.
  Label `warnet` runs a two-tank Docker example that starts the connecting
  tank first and waits until its height matches the miner and `getpeerinfo`
  shows the resolved address
  ([`docs/core-functional.md`](docs/core-functional.md)).

- **Tor SAFECOOKIE HMAC is `bitcoin_hashes`.** There is no `hmac` or
  `sha2` crate, and no `tokio-tungstenite` (Esplora has no WebSocket).
  `bitcoin` is 0.32.102. `getrandom` 0.4 is the direct dependency;
  `rand_core` still pulls `getrandom` 0.2.

- **Pruned SH materialize is two-pass extract:** each collect worker owns a
  contiguous create-fk span and unsized maps capped at 1.5 GiB
  (`SH_EXTRACT_WORKER_RAM_BYTES`; 64 B/key pass 1, `80n+8f` pass 2). After
  each 64 k-fk loc/body batch, spill the largest shard map while over
  budget (`SHKSP01` under `keys/NN/`, first-fk delta singles). Collect spills
  are tmp+rename without `sync_all` (no `DONE.keys` still wipes unsorted).
  Merge folds those spills into one map, one walk to pack8
  `scripthash.head/NN` (singles `inline_one`, multis Empty; file exists is
  not pack-done) and fuse8 of dupes to `multi/NN.fuse8` (on disk so other
  shards do not keep it resident), then unlinks `keys/NN/`. The folded
  map is consumed into the pack8 records and dropped before fuse8 and BDZ.
  Pass 2 keeps fuse8 only (no BDZ): same static spans; fuse-hit creates
  fold into per-worker `key16 → Vec<fk>` maps and spill-largest as
  `SHPST01` under `post/NN/`. A `post/NN` file, or a spill whose magic is
  not `SHPST01`, is Corrupt. Pack folds those spills into one map
  (~0.3–0.5 GiB/shard; a few GiB for 8 workers), then `slot_for_key16` +
  2+ bodies (grouped by MPHF slot); `len == 1` after fold is `fp_singles`. `DONE.post` is
  `SHPOST02` last_fk. Keys already unlinked when Class A grows before
  pack: full recollect (MPHF tags are not key16). All extract phases
  share `sh_extract_workers()` = min(CPUs, max(1, free RAM / 1.5 GiB));
  `RBITCOIN_SH_MERGE_WORKERS` still overrides. Collect maps are the
  1.5 GiB worker cap (spilled and dropped before merge BDZ). Progress is
  `scanned=` finished fks. Output and hit counters flush once per 64 k-fk
  batch. Spills share one writer (1-slot queue). One
  `keys merge start`; live `keys merge shard=` with `fold=` `bdz=`; pack
  shard lines when each worker finishes. Previous `DONE` / 24 B `NN`
  unsorted is deleted and pass 1 restarts.

- **Electrum/Esplora no longer require `--sh-index` to bind.** Address and
  scripthash methods return `scripthash index disabled` (Electrum JSON-RPC
  error; Esplora HTTP 503). Txid/outpoint/block/fees work. Channel watches
  do not need Class B.

- **Schema 26 keeps the schema 25 econ stems.** `txstat.body` stays
  8 B/create: three ULEBs (`fee_sat`/`base`/`wit_extra`) plus per-header
  remaining-byte overflow. `n_in` is `input.loc` (u16). `input.body` is
  the parent edge (create fk and vout) per input. `seqsigwit` is the old
  `inwit` stem (sequence, scriptSig, witness); open renames those files.
  `txstat.*` and `input.*` sit next to `seqsigwit` (cold when split).
  Open with no `input.loc` backfills the edges from `seqsigwit` prevouts.
  A four-ULEB cell that started with `n_in` is not rewritten; resync that
  datadir. Opening schema 24 or 25 also shrinks `header.body` from 96 B
  to 88 B and rewrites `meta` to 26. Leftover `txfixed.body` is unlinked.
  A 25 binary refuses 26 `meta`.

- **Core functional `mempool_packages.py`:** inventory `run`. Verbose mempool
  `vsize` / ancestor-descendant size use Core ceil-vsize; `wtxid` is on both
  `getmempoolentry` and verbose `getrawmempool`; non-verbose txid list is
  display-hex sorted.

- **Core functional `p2p_invalid_block.py`:** inventory `run` (v2 twin only).
  Coinbase excess is `bad-cb-amount`. Mutated / time-too-new rejects forget
  `asked_blocks` and do not cache `BLOCK_FAILED`.

- **Core functional `mempool_package_limits.py`:** inventory `run`.
  `testmempoolaccept` of a multi-tx package reports `package-error:
  too-large-cluster` when the package plus in-mempool parents would exceed
  cluster limits, and otherwise evaluates later package txs against earlier
  ones.

- **Core functional `p2p_orphan_handling.py`:** inventory `run`. Orphan
  parent GETDATA follows inbound NONPREF+TXID delay, skips parents that
  arrived or are known-invalid, prefers outbound announcers, and maps
  `missingorspent`. `testmempoolaccept` missing prevouts are `missing-inputs`.

- **Core functional `rpc_packages.py`:** inventory `run`. `submitpackage`
  accepts each transaction on its own, then package-evaluates a min-relay
  or orphan remainder of at least two (Core `AcceptPackage`). `conflict-in-package`
  and related package-error shapes match the official script. Non-OP_RETURN
  scripts over 10 000 bytes are `scriptpubkey`. `mempoolminfee` rises when live
  weight plus `MAX_STANDARD_TX_WEIGHT` exceeds the cap. The harness maps
  Core `-maxmempool=N` onto a 4× weight budget so `fill_mempool` evicts like
  Core 5 MB RAM. Abort-class `testmempoolaccept` blanking is proxy JSON;
  child-with-parents topology and in-package maxfeerate overlay are
  `RBITCOIN_RPC_PACKAGE_DIALECT` (shim). RPC-submit still rejects `"version"`;
  P2P Libre does not.

- **Libre P2P admits any nVersion:** `check_libre_admission` no longer maps
  nVersion outside 1/2 to policy `"version"`. `sendrawtransaction` /
  `testmempoolaccept` / `submitpackage` still reject those txs as RPC-submit
  only (same layer as `maxfeerate` / `maxburnamount`). Production
  `testmempoolaccept` package rows stay sequential. Production `submitpackage`
  admits a 3-gen chain when fees/policy allow. A missing-inputs child that
  package-evaluation can pair with its parents is admitted with that
  remainder; a child that stays a lone orphan is still
  `bad-txns-inputs-missingorspent`.

- **Q-68:** create.loc window SIMD (`deinterleave_pairs_u8x8`,
  `inclusive_u8x8_times_8`) lives in `rbitcoin-primitives` with a scalar
  oracle. Store calls those fns directly. Nightly `miri.yml` stays
  primitives-only (**Q-53**).

- **Q-56:** shipped scriptnum (encode/decode/is_minimal, width 4 and 5) and
  pack-ints (CompactSize + ULEB128) live in `rbitcoin-primitives`. Interpreter,
  store, and mempool call those fns directly (`From` maps crate errors). Signet
  walks CompactSize with `read_compact_size_from` and decodes the default
  challenge with primitives hex. `cfg(miri)` extra loops on those fns. Nightly
  `miri.yml` stays primitives-only (**Q-53**).

- **Per-slice local CI:** each plan step runs the workspace suite after Green
  and the other required gates except coverage after Refactor, then commits
  before the next slice. Same *commands* as CI, not the GitHub Actions `env:`.
  Coverage and native `windows` / `macos` stay GitHub Actions. See
  [`docs/how-we-plan.md`](docs/how-we-plan.md).

- **Agent routing:** Core-facing work starts at [`COMPAT.md`](COMPAT.md).
  Extracts move (not copy): [`docs/code-shape.md`](docs/code-shape.md).
  Suite/clippy logs stay out of the session: [`docs/how-we-plan.md`](docs/how-we-plan.md).

- **0.8 electrs HTTP drop-in:** `/internal/*` is **unix listen only** (TCP
  GET/POST `/internal` → 404). `GET /mempool` count/vsize/total_fee come from
  the fee snapshot (no body clones). Unix `/internal` mempool-tx pages still
  lazy-build a published tx-body snapshot (≤ one extra live-pool of
  `Arc<Transaction>` + JSON `OnceLock`; dirty/singleflight; not FIFO/LRU).
  Core RPC for that stack is TCP plus `--rpc-cookie-file` (HTTP Basic,
  alongside Bearer). The unix `{datadir}/rpc.sock` `socketPath` patch stays
  optional. Address-prefix stays 404.
  Surface: [`COMPAT.md`](COMPAT.md).

- **`getnetworkhashps` matches Core:** chainwork delta over min/max header
  time in the lookup window; `nblocks<=0` uses the difficulty retarget
  length. Not dummy 2-work-per-block. [`docs/rpc.md`](docs/rpc.md).

- **Esplora `?after_txid=`:** GET `/address|scripthash/…/txs` and `/txs/summary`
  skip through a known txid (mempool then chain). Unknown or unparseable →
  **422** `after_txid not found`.

- **Esplora multi-script POST:** `POST /addresses|scripthashes/txs` and
  `/txs/summary` merge unique scripts (max 300; over → **422**).

- **Esplora broadcast test:** `GET /broadcast?tx=` admits like `POST /tx`.
  `POST /txs/test` is dry-run `test_accept` with electrs `maxfeerate` BTC/kvB.

- **Esplora tx JSON `sigops`:** BIP16+BIP141 cost via `tx_sigop_cost` (same as
  Core `GetTransactionSigOpCost`).

- **Esplora HTTP SH join:** last-1 GET + last-bulk POST share 16 MiB packed/client
  (oversize last-1 is used for that request and not retained). Keyed by
  `X-Rbitcoin-Client` only on a unix socket or when join-header trust is
  on (30s idle; 256 clients). Loopback alone is not trust. Public TCP
  ignores the header. Not an 8-script LRU and not a >5s process whale
  cache.

- **Esplora REST sends `X-Powered-By: rbitcoin-esplora/<version>-<hex>`.**
  There is no wallet WebSocket. `/ws` and `/v1/ws` are 404.



- **The API log truncates a large params body before copying it.** A
  secret that overlaps the logged prefix is still redacted. A `submitblock`
  body with no secret in that prefix is no longer copied in full on the
  work-queue thread.


- Connect names the sigop-cost cap and subtracts fees with checked
  arithmetic. An output sum above `MAX_MONEY` is still rejected in
  structure validation (`bad-txns-txouttotal-toolarge`) before that sum
  is cast. Thanks to @Hero-Gamer.


- **Block filters and silent-payment tweaks build as blocks confirm, or after a large gap.** With the index already at the tip, including a fresh sync, each block is built on the script pool after script verification and appended on the confirm write. At startup a gap through the tip of at most 2,016 heights (one IBD write drain: queue 14 × confirm cap 144) is sealed before confirm and live append turns on. A larger gap stays off the confirm path and is built after catch-up by `rbtc-idx-wb`, which logs `index: build` and reads stored chain data. Follow, relay, and Electrum do not wait for that build. Shutdown during it is prompt; the next start resumes. Enabling the index on an existing datadir does not stall IBD exit.
- **Filters build on `--prune-seqsigwit` nodes.** They read output and
  spent-prevout scripts from stored chain data, not reconstructed blocks.
- **Filter storage is indexed.** Any height's filter is two reads; filter
  hashes and headers are one. Writes are crash-consistent, and on open
  slots for blocks no longer on the best chain are dropped.
- **BIP157 serving matches Core on bad ranges.** `getcfilters` /
  `getcfheaders` with start past stop, or more than 1000 / 2000 heights,
  disconnect the peer instead of returning a clamped batch.
- **`tip: accept`** is one JSON object. Filter time and lag are `bf_ns`
  and `bf_lag`. There is no `tweaks=` field.


- **Unreleased notes live in `changelog.d/`.** Feature pulls add one
  fragment there and leave `CHANGELOG.md` alone. `release-cut.sh`
  folds the fragments into `## [Unreleased]` and deletes them before
  cutting the version section.


- `--datadir-cold` is the append-only volume: `seqsigwit`, `txstat`,
  `input`, and, once enabled, `blockfilter` and `sp_tweaks`.
  `--prune-seqsigwit` still only drops historical seqsigwit and keeps
  its 288-height window on the hot store. A split datadir that still
  has `blockfilter.*` or `sp_tweaks.*` on the hot store refuses to open
  until those directories are moved next to seqsigwit.


- **`NODE_COMPACT_FILTERS` waits for the filters.** With
  `--block-filter-index`, the node advertises compact filters only once
  its filters first reach the tip, logging `blockfilter: caught up …`.
  Before, it advertised from startup and answered filter requests past
  its progress with silence while the first build ran. `getnetworkinfo`
  now names `COMPACT_FILTERS` in `localservicesnames`.


- **Master coverage JSON lists each production crate.** The Shields badge
  stays the workspace total. `badges/coverage.json` also records per-crate
  lines hit and found from that same run.


- **Coverage LCOV floor 93%:** production `LH*100 >= LF*93` (was 92%). Green
  master has stayed above that gate since 2026-10-06; `e3a8eb25` is 93.32%
  (150469/161235). Still no never-falls ratchet.


- **Workspace tests no longer sleep the two-minute `waitforblock` cap.**
  The journey uses a short deadline and still returns the tip. The numeric
  cap stays a unit test. Live P2P journeys in one process may overlap;
  each script stage registers its thread and wakes with the others.


- **Electrum subscription cap is 10000 per connection and configurable**
  (`--electrum-max-subs N`, conf `electrum_max_subs=`, NixOS
  `services.rbitcoin.electrum.maxSubs`). The old fixed 1000 refused an
  ordinary Sparrow wallet mid-sync (`too many scripthash subscriptions`),
  because a wallet subscribes every receive and change address up to its gap
  limit. Per-event costs that grew with the subscription count are gone: a
  mempool accept probes the subscription set with the tx's scripthashes; a new
  block builds its touch set once (`Query::block_touch`) instead of reloading
  the block and its prevouts per subscribed hash; requests move the sub sets
  instead of cloning them; and unsubscribe drops its last-sent status exactly.
  A reorg (or a tick gap > 32) still restatuses every subscription in full.


- **A full RPC work queue answers HTTP 503 before the handler runs.**
  The body is `Work queue depth exceeded`. The call is not paused.


- **`estimatesmartfee` returns Core's result shape.** With an estimate:
  `{feerate, blocks}`. Without one: `{errors: ["Insufficient data or no
  feerate found"], blocks}` and no `feerate`, instead of `feerate: -1`.
  The extra `errors: null` and `rbitcoin_model` keys are gone.
  Like Core, `feerate` is at least `mempoolminfee`, so a full mempool
  never gets a rate it would evict.


- **Fee history survives restarts and is blended with live flow by
  fullness.** The quote is `(1−α)·cold + α·warm`. α is decayed admitted
  weight divided by about 1.44M WU (one block every 10 minutes, held in
  a 150s half-life), clamped to 1. A quiet stretch decays α back toward
  history. A missing warm side stays on history. Flow with no history
  answers only at α = 1. The 1-block confirm-memory floor applies only
  on the warm side. Historical windows still have to look like the
  recent blocks, so an old fee spike does not hold estimates up for
  months. Far history uses the 95% quantile, interpolated in log-rate
  between hurdles. Flow confidence stays 99.9% at one block and 99%
  farther out. A target without an answer is insufficient data. The
  history is a snapshot plus a per-block journal in the mempool directory.

- **Block fee history is read from `txstat`, not from this pool's own
  transactions.** When relay turns on, the node walks back from the tip
  through at most 1 GiB of `txstat` rows (fee and weight only; no spent
  data and no tx bodies). Each block's sample is the vsize-weighted p10
  of individual transaction rates at or above min relay. A block counts
  even if this node never saw its transactions.


- **Esplora fee answers keep the estimator's precision.** `/fee-estimates`
  serves sat/vB to 0.001 (whole sat/kvB) instead of rounding to 0.1.
- **Esplora no longer serves `/fees/recommended` or
  `/v1/fees/recommended` (404).** Those are mempool.space's backend API
  (`/api/v1/`), not Esplora's. Use `/fee-estimates`, or mempool's backend
  in front of rbitcoin.
- **Esplora no longer invents a 1 sat/vB fee.** `/fee-estimates` leaves
  out targets the estimator cannot answer and returns **503** `fee
  estimates unavailable` when none has an answer. Electrum `blockchain.estimatefee` keeps the protocol's `-1`.


- Header look-ahead and the download-queue refill use one peer, the
  lowest time to a first block byte among peers that have not failed the
  walk. Other peers download blocks. A short reply that does not extend
  the candidate moves that reservation. A block announcement from another
  peer is one challenge: the reservation moves only when the reply beats
  the candidate. One missed header ask moves the reservation; a second
  miss disconnects. Less work does not disconnect.


- Header look-ahead keeps one tip, one hash lookup, and one rewind.
  `header.adopt` is the same file as before.
- Writing a header batch does not spend the ask window of a lane that is
  still waiting on its peer.


- During IBD a peer may have 64 blocks in flight, or 16 MiB of estimated
  block payload, whichever is reached first. The estimate is the median
  size of recent bodies, and 1 KiB until eight bodies have arrived, so
  early small blocks fill the count. The 1,024-block download window is
  unchanged.


- IBD makes a block eligible for another request when its last in-flight
  peer disconnects, reports `notfound`, or loses ownership to a faster peer.


- **Satisfied-block pruning judges each in-flight hash once.** The reader
  set is then replaced with that decision, so a confirm between two passes
  cannot leave the initial-block-download reader and the assign loop
  disagreeing about the next body.


- **Filters and tweaks share one builder while they are behind.**
  `rbtc-idx-wb` reads each window once (io_uring, IOCP, or the macOS
  pool) and builds both `--block-filter-index` and `--sp-tweaks` from
  it. Progress logs as `index: build`. Once the index is live, each new
  block is built on the script pool after script verification (one
  filter job; tweak ranges of at most 32 transactions) and appended on
  the confirm write. `NODE_COMPACT_FILTERS` is advertised when the
  filter watermark passes the tip (`blockfilter: caught up`, or
  `blockfilter: already at tip` when it already does).
- **A missing spent output is an error, not an ineligible tx.** Tweak
  computation used to skip a transaction whose spent output could not be
  found; it now reports store corruption.


- **Fee-flow buckets are a log grid from min relay through 1000 sat/vB.**
  About 100 steps per decade. A 0.26 sat/vB inflow quotes its own step
  instead of 0.2. Rates above 1000 sat/vB share one open bucket. The
  inclusion search reads one suffix sum of those buckets.


- Confirm lookup retires a fence-connected txid after each sealed head
  segment. An unconnected identity still searches later segments.
- Witness txid and sighash midstates are hashed from the block payload.
  BIP143 double-SHA is filled on first use. BIP341 keeps the single SHA-256.
- Lookup decodes the queued block frame in place. Load queue-depth bytes
  are the header, the transaction count, and each transaction's wire length.


- **Mempool expiry scans the oldest accepts first.** Each pass still visits
  at most 256 live transactions. The headers poll skips the pass when that
  index is busy, and still runs off the async worker.


- **Mempool accept decodes a confirmed parent once per coin lookup.** Resolving
  a spent coin reads the parent's packed outputs once; the fk resolve verifies
  `txid.body` only and coinbase-ness comes from the block's first tx, not a
  second decode of the parent's inputs. The `getblocktemplate` proposal check
  shares that lookup and re-reads the create's fence height before spending
  the cached output, so a disconnect during the check cannot price a coin
  that has left the best chain. A failed coinbase-table read leaves the
  mempool coin unavailable instead of treating it as a non-coinbase.


- Linux CI test binaries are capped at 6 GiB of address space (`RBTC_TEST_AS_MB`). A mutant that allocates without bound dies in that process instead of shutting down the hosted runner.
- The nightly mutants run is two 4 hour jobs again (8 hours total), starting at 00:47 UTC (17:47 Pacific during PDT). Each job still stops itself with 30 minutes of slack under the 6 hour hosted-job cap. The second job does not open another new-mutant window.


- Mutants are a nightly workspace run, not a pull-request check. New
  code is first in the queue, then a cursor walks older mutants. A
  `MISSED` line is an artifact. It does not fail the night or the PR.


- The nightly mutants job examines one source file per invocation, so
  struct-field deletes are not retested across the whole workspace.
  The checked-in mutants snapshot is gone; the night's artifact is the
  miss list.


- Nightly mutants skip `rbitcoin-bench`. It is an optional host client, not a test gate. `#[mutants::skip]` marks an expression that cargo-mutants will not report as missed.



- The nightly mutants run starts at 00:47 UTC (17:47 Pacific during PDT) and keeps going for 8 hours, as two jobs so a hosted runner stays under its 6 hour cap. While new mutants and backlog mutants both remain, new batches stop once half of that job's budget has elapsed and the rest of the job walks the backlog. The second job does not open another new window after that half is used. Time the new queue does not use goes to the backlog.
- The backlog cursor and `MISSED` lines are stored on the `mutants-state` branch, so they outlive the 14-day artifact. A failed push of that branch fails the run. `MISSED` does not.


- Tests pin the index write-behind caught-up height, a resumed build
  span, a short one-window tail, and that a pass held across the progress
  interval logs the later window, and the header checkpoint an empty
  rewind returns to.


- **Contributor docs keep one owner per fact.** `AGENTS.md` points at the owner. Structure witnesses stay in `docs/consensus-tests.md`. The Hornet checklist cites those rows.


- **A rejected peer transaction is one info line.** The line keeps the
  Core `was not accepted` sentence and the `txrelay: reject` tag. The
  extra debug line is gone.


- **IBD and tip perf lines are one JSON object.** DEBUG `ibd: perf`,
  `tip: perf`, and `tip: accept` each print a timestamped JSON object
  (`ts` is unix milliseconds, zeros included) instead of hand-written
  tokens. `ibd: sizes` and `ibd: perf_dbg` are gone; those counters are
  fields on the `ibd: perf` object. `ibd: progress` and `tip: best` are
  unchanged. A full IBD is every `ibd: perf` line in a debug log.


- IBD parent pin no longer reads `input.loc` once per parent.
  `txstat` fees are the ones assemble already checked, so connect
  does not walk prevouts again to stamp them.


- A held or pending block of exactly 4,000,000 bytes is parked; one byte
  over is refused. The cap is the block count. Mempool meta is fsynced on
  the meta file.


- **`getblocktemplate` proposal mode prices the coinbase.** A proposal whose
  coinbase pays more than the block subsidy plus fees is rejected as
  `bad-cb-amount`, after the structure checks, as Bitcoin Core's
  `TestBlockValidity` does. The check now lives on `ChainHub`
  (`check_block_proposal`, returning the fee total) so other front ends
  such as the SV2 template provider run the same code as the RPC.


- **Packed body decodes are counted at the decode site.** The counter the
  mempool and block-proposal pins read sits on the tx table's outs decoder, so
  every per-fk decode is seen; the confirm write stage's full decoder is not
  counted.
- **Txid and spender resolution no longer decode the body.** Resolving a txid
  to its row, probing whether an output is spent, and recording a spend read
  the `txid.body` identity only; the packed decode runs only for a reader that
  needs the record.
- **A block proposal keeps only the parent outputs it spends.** The check
  resolves each confirmed parent on the connected chain, decodes it once, and
  holds only the spent outputs until it returns; a row that exists only in a
  reorged-out block is not an input.


- **A block proposal decodes each confirmed parent once.** `getblocktemplate`
  proposal mode resolves a fan-out parent's fk once and decodes its packed
  outputs once per check, not once per spending input.


- Ship-version PRs now run overlay functional and the Warnet example
  alongside Core functional, and `release-extra` fails unless all three
  succeed.


- **`getnetworkinfo.version` is `190000`.** That is Bitcoin Core 0.19.0's
  client integer, so typed RPC clients take the modern response path.
  `bitcoincore-rpc` `get_blockchain_info` otherwise requires the
  pre-0.19 `bip9_softforks` map and fails on our object. The rbitcoin
  semver stays in `subversion`. `protocolversion` stays `70016`.


- **rust-bitcoin gaps are grouped as an upstream queue.** `docs/rust-bitcoin-limitations.md` lists the bitcoin 0.32.102 workarounds by who they hit. Three false-reject bugs are filed (RB-004, RB-015, RB-019). The rest of that queue is not.


- `getblocktemplate` and the SV2 Template Provider select transactions as
  the mempool's own shared bodies instead of copying every selected
  transaction on each call.


- **Store open unlinks `scripthash.runs` leftovers except `SEAL`.** The
  sorted-run writer and header parser are gone. Tip materialize does not
  write those files. A missing runs directory still opens. Open fails if a
  leftover cannot be read or removed. Resume a cancelled scripthash
  materialize from `scripthash.unsorted` or `scripthash.cold_progress`.


- During IBD, confirm does not flush spend annotations or the Class A
  bodies replay reads. `rbtc-spend-sync` syncs those files about every
  10 minutes and records that pre-sync snapshot in `spend_durable`.
  Shutdown does one sync at the latest snapshot before the tip flush.
- Opening a store with no `spend_durable` file revalidates and replays
  spends from genesis. A present file is the cursor open rechecks above.
  A cookie inside a data file, or a clean page cache, is not that cursor.


- Spend annotation replay logs height progress every 10 seconds.


- **`--sp-tweaks` and `--prune-seqsigwit` are refused together.** Tweaks
  read input public keys from scriptSig and witness data, which pruning
  drops. The node now refuses the pair at startup, refuses to enable
  pruning while tweaks are on (and tweaks on a datadir that was pruned),
  and a pruned node answers tweak requests with an error instead of
  computing them from data it claims not to keep.


- Confirm write reuses the spentness scratch across blocks in a batch
  and passes those annotate slots through without copying them into a
  second edge list.


- Linux CI and nightly mutants run test binaries with a private `TMPDIR`
  on `/dev/shm` (`scripts/tmpfs-test-runner.sh`). Store fsyncs no longer
  dominate suite wall time. The two `sp_tweaks` u32-roll tests no longer
  allocate 4–5 GB of disk each.


- Confirm stamps txstat size from the lookup precompute instead of walking
  each transaction again on the write thread.
- New `header.body` rows are 88 bytes. Opening a schema 24 or 25 store strips
  the old size/weight tail. Block size and weight are summed from txstat.


- **Wire confirm encodes scriptSig and witness once.** The write plan no
  longer keeps a second copy. Commit writes those bytes from the wire
  transaction and the spend edges. A records row that arrives with no inputs
  is still corrupt.
- **Script checks borrow spent scriptPubKey bytes.** Same-block spends read
  the wire block on the job. Historical spends read the parent pin. Taproot
  sighash hashes those borrows and does not build a second output.
- **Pruned nodes keep confirmed inputs from the wire transaction.** Connect
  serves the seqsigwit RAM window from that commit cache instead of reading
  each transaction back.


- Confirm write collects each block's spend absolute offsets once, reuses
  the structural scratch and the in-batch double-spend set, and looks up
  create heights by foreign-key span when every block in the batch is
  contiguous. The tip event carries the wire header already validated on
  the write path.

### Added


- Nightly fuzz compares script verification and chain-review shapes with
  Bitcoin Core: policy and pre-activation flag words in-process, and hub
  submits for milestone, genesis, BIP30, maturity, BIP68, mutation, and
  reorg respend.


- Nightly fuzz executes a structured script grammar. Our verifier has a
  100 ms thread-CPU budget, confirmed by a second sample. Seeds come from
  Core `script_tests.json` or the committed fixture when that file is
  absent. A same-hash mutant is replayed as the honest block only after
  both sides reject it. A full compact reconstruct follows the honest body
  through `drain_pending_now` and scores that body against Core without
  invalidating the hash first. P2P sequences are tagged steps. Tx compares
  on the hub mempool. Empty getheaders, feefilter, and inv are not Core
  comparisons; a local drop on feefilter or inv fails the input. Sunday
  runs block-spend under ASan with a 90 s input timeout. `store_reorg`
  drops its hub and reopens the same datadir once per input. The tip hash
  must match. It does not ask Core.


- **Health probes.** `--health-listen [ADDR]` (default `127.0.0.1:9332`)
  binds before the store opens and serves `GET /healthz` (200 in every
  phase) and `GET /readyz` (200 once the node follows the tip with every
  configured listener up, the tip within 6 blocks of the best header, the
  tip fresher than `--max-tip-age`, and the scripthash index within 6
  blocks of the tip; otherwise 503 with the reason). The stale-tip check
  does not latch like `initialblockdownload`, so a node that loses every
  peer after IBD goes unready. RPC, Electrum, and Esplora bind only after
  catch-up, so a probe on those would restart a node in the middle of a
  migration or IBD.
- **Prometheus metrics.** `--metrics` adds `GET /metrics` on the health
  listener. Gauges equal their RPC fields (`blocks`, `headers`,
  `initialblockdownload`, connections, mempool size). Counters are the
  `tip: perf` meters (Esplora and Electrum requests, historical block
  serves, mempool accepts and rejects), which now count up for the life
  of the process; the 5 s DEBUG line still prints the change since the
  previous line.


- **More Prometheus gauges.** `/metrics` also exposes verification progress,
  tip age, difficulty, peer counts by network, outbound time offset, P2P
  byte totals, and mempool min fee (sat/vB), weight cap, orphans, and
  unbroadcast count. Fee rates on this scrape are sat/vB. The Core RPC
  fields stay BTC/kvB.
- **NixOS health and metrics.** `services.rbitcoin.health.enable` passes
  `--health-listen` (default `127.0.0.1:9332`). `services.rbitcoin.metrics`
  passes `--metrics` and adds a Prometheus scrape job when
  `services.prometheus.enable` is set.


- **`GET /progress` on the health listener.** JSON for the long stage
  running now (`tx.head` rebuild and tail backfill and input backfill
  while the store opens; the scripthash index build passes while
  indexing; the block filter and silent payment tweak index builds,
  each counted in heights): `phase`, `stage`, `done`, `total`, `percent`,
  `elapsed_secs`, and a linear `eta_secs`, plus `finished` for the stage
  that ended last, at any `--log-level`. `--metrics` exports
  `rbitcoin_progress_done` / `_target` / `_start_time_seconds` with a
  `stage` label. `/readyz` is unchanged. The `tx.head` rebuild now counts
  each sealed range as it lands; its INFO line still prints only at the
  end.


- **Initial block download can see the header chain before those blocks are downloaded.** The 64,000-block download queue stays full. Headers past it are checkpoints in `header.adopt` (hash, height, total work, the last header of each reply, and the difficulty period at that hash), not rows in `header.body`. One competing chain is kept the same way until its work passes the candidate, including when that takes more than one reply. An explicit `--milestone HEIGHT` skips scripts by height. The default mainnet milestone skips only when the header path has block 840,000's hash at that height, this block is the path hash at its own height, and chain work meets the minimum. A short refill that continues the queue is stored. A short reply on a proven walk already above the work floor is not. A chain that dies before the floor is abandoned. A heavier chain replaces the checkpoints, including one that forks from a header already stored between checkpoints, and one that forks from a confirmed ancestor while that ancestor is still below `-minimumchainwork`. Script skip follows the chain that wins. A peer that delivers more than 4,000 stored headers off the download path, below the work floor, is disconnected. A look-ahead that breaks the proof-of-work rules disconnects that peer. `header.adopt` records the block the checkpoints were built on; a restart ignores the file when that height has a different hash, and a reorg below it deletes the file. An older `header.adopt` does not parse, so its checkpoints are not restored. Queued headers that link from the confirmed tip are still noted, and that can turn script skip back on.


- **Core cookie auth on TCP RPC:** `--rpc-cookie-file PATH` (conf
  `rpc_cookie_file=`, NixOS `services.rbitcoin.rpc.cookieFile`) accepts an
  existing Core-format `username:password` file as HTTP Basic on the TCP
  listener, alongside the Bearer token, so stock mempool `CORE_RPC.COOKIE`
  authenticates without a patch; the unix-socket `socketPath` patch is now
  optional. The node never creates the file. It must have no trailing
  newline (mempool sends the raw bytes, so one would 401 forever) and needs
  `--rpc-listen`; either mistake fails the launch. The TCP 401 challenge is
  `Basic` when a cookie is configured, `Bearer` otherwise.
- **Core-shaped confirmed transaction JSON:** confirmed verbose
  `getrawtransaction` adds `confirmations`, `blockhash`, `blocktime`, and
  `time`. This also fixes the coinbase input in `getrawtransaction` /
  `decoderawtransaction` / `getblock` verbosity 2: it is now
  `{"coinbase": <hex>, "sequence": n}` (plus `n`) instead of a
  `txid`/`vout` pair that never existed. mempool needs both to index
  blocks.
- **No panic reading a table during disconnect:** `ArrayTable::get`
  checked the length before taking its read lock, so a concurrent
  truncate (block disconnect) could panic a reader such as an RPC
  `header_at_height` lookup. It now re-checks under the lock and reads
  the shorter table.


- **`--rpc-socket PATH` (conf `rpc_socket=`).** Binds the unix JSON-RPC
  socket at PATH with mode 0660 instead of `{datadir}/rpc.sock` (0600).
  A client running as another user in rbitcoin's group, such as
  mempool's Node, can connect without reaching into the 0700 datadir.
  Implies `--rpc`. `rbitcoin-cli --rpc-socket PATH` talks to it.
  NixOS: `services.rbitcoin.rpc.socketPath` (directory created 0750).


- **Stratum v2 Template Provider.** `--sv2-tp-listen ADDR` serves the
  SV2 Template Distribution Protocol over Noise. A JDC or pool gets a
  template on every tip, can fetch its transactions, and can submit a
  solved block, which the node accepts like any other block.
  `--sv2-tp-authority-sec-file` (or `--sv2-tp-authority-sec`) sets the
  signing key. `--sv2-tp-cert-validity` and `--sv2-tp-stale-grace` tune
  the certificates and old-tip templates. NixOS:
  `services.rbitcoin.sv2.tp.*`. Default off.


- **SV2 TP build counters.** With `--sv2-tp-listen`, `/metrics` exports
  `rbitcoin_sv2_fee_checks_total`, `rbitcoin_sv2_template_builds_total`,
  and `rbitcoin_sv2_template_build_seconds_total`, and the DEBUG
  `tip: perf` JSON gains `sv2_checks`, `sv2_builds`, `sv2_build_avg_us`,
  and `sv2_build_max_us`.


- **SV2 TP fee-gain templates.** With the tip unchanged, a session gets a
  new template once its fees gain `--sv2-tp-fee-delta` sats (default
  1000) over the last one sent, checked every
  `--sv2-tp-template-interval` seconds (default 5). NixOS:
  `services.rbitcoin.sv2.tp.{feeDelta,templateInterval}`.


- **Wallet and Lightning backend guide.** `docs/wallets.md` lists which
  wallets speak Electrum, Esplora, or the RPC cookie, including Wasabi's
  full-node path. `docs/lightning.md` covers CLN, ldk-node, and LND
  `rpcpolling` versus Neutrino and ZMQ.


### Removed


- **Esplora WebSocket (`/ws`, `/v1/ws`).** It copied mempool.space's
  `/api/v1/ws`, which is mempool's backend surface; Esplora and electrs
  have no WebSocket. Both paths now 404. Watch wallets over Electrum
  subscriptions, or run mempool's backend in front of this Esplora.
  `EsploraConfig` drops the `max_ws_*` / `max_track_*` caps and
  `run_esplora` drops its tip-broadcast argument.


### Security


- **A lost spend-edge tail is no longer spendable after restart.** If the
  parent-edge bytes for confirmed outputs are short or zeroed, reopen does
  not publish those outputs as unspent. The tip moves back past the first
  such output, or the node refuses to start. A checkpoint that saw a
  disconnect does not publish through the replacement block at that height.
- **A peer that never reads cannot pin compact-block transaction serving.**
  `getblocktxn` waits on the same send budget as other served blocks, and
  `blocktxn` is charged by its real size. The reconstruct runs off the
  peer task.
- **Mempool eviction drops the relay indexes with the transaction.** Fee
  and slot-table eviction, expiry past a run of already-removed entries,
  and a rolled-back package or one-parent package clear the scripthash,
  expiry, and wtxid maps for every transaction that left, including one
  the rolled-back member had evicted. A prioritisation delta stays until
  the transaction is mined, including when it had already left the mempool
  and when relay is still off. A reorg removes a parent and its children
  before a template can select the child. A coin that is spent while its
  script is checked is not admitted. That recheck reads the coin before
  taking the mempool write lock, unless a block connect or disconnect is
  changing spentness.
- **Bad compact blocks and oversized transaction counts are refused before
  the expensive work.** Once the tip meets minimum chain work, a
  `cmpctblock` with bad proof of work is scored like a bad block. It does
  not scan the mempool or update that peer's header state. A `tx`,
  `block`, `cmpctblock`, or `blocktxn` whose witness count cannot fit in
  the payload is misbehavior. Those four relay messages are walked twice
  — inputs, outputs, and witnesses — before `consensus_decode`. IBD block
  frames skip that pre-walk. `merkleblock` is ignored.
- **Electrum mempool status no longer runs on the connection.** With
  Electrum enabled, a mempool payment or replacement of a subscribed
  scripthash still pushes the new status, and the history join is off the
  session task.


- A fuse8 segment length that is not a power of two is rejected as corrupt.
- A var-table or create.loc read past the published end is corrupt.
- Dropping an undrained io_uring session fails closed instead of freeing
  buffers a completion may still own. The drain hard cap is unchanged.
- A sorted-run manifest or txstat blob longer than the file is corrupt
  and is not allocated.
- The datadir `.lock` is created mode 0600 and is not followed if it is
  a symlink.
- Pool write jobs read the caller buffer through a shared slice.
- Findings write-ups: 067, 068, 069, 070, 071, 072.


- Omitted `--milestone` on testnet checks every script. An explicit
  `--milestone HEIGHT` stays height-only, and omitted mainnet stays
  anchored. NixOS `services.rbitcoin.milestone` passes the flag when set.
- An empty median-time window is an error. A height-0 BIP68 time lock
  uses the genesis median.
- The version nonce comes from the CSPRNG. The recent-reject set and the
  invalid-hash set stop at 4096 entries instead of clearing.
- Mempool expiry walks at most 256 entries per call and also runs on the
  headers poll, so a quiet pool still expires.
- A tip-follow pending block or held body larger than 4,000,000 bytes is
  not parked. One peer's orphans stay within that peer's reserve.
- `StoreSecret` and RPC auth debug output is redacted. `store.secret`
  and the API log are created mode 0600. A Tor control password that
  contains CR, LF, or NUL is refused, and passing it on the command
  line warns once. A conf error names the file and line and does not
  echo the raw line. A group- or world-readable RPC cookie warns once.
- Findings write-ups: 073, 074, 075, 076, 077, 078, 079, 080, 081, 082, 083.


- Thanks to Stephan Livera for the 2026-10-02 review of P2P resource
  accounting, inbound eviction, REST, and silent-payment logging.
  Status board: docs/external_findings/052-livera-review-index.md.


- Inbound eviction keeps a share of the longest-connected peers and
  disconnects the newest peer in the largest netgroup. The netgroup is
  fixed when the peer is accepted.
- A misbehavior disconnect refuses that address for one day, in memory
  only. Rate-limit, oversize, and score-threshold exits record the same
  refusal. A loopback peer is disconnected and is not recorded, so one
  local failure does not block every other local connection. During
  initial download, that death cools the dial even after a block body. A
  netgroup that just lost an inbound slot waits ten minutes. The set
  does not grow past its cap.
- During initial download, only a block this node requested moves the
  stall clock or is queued. Other frames are rate-limited. Light
  decodes do not wait on the reader.
- Findings write-ups: 060, 061, 062.


- Cap the parent-request tracker per peer and process-wide. A full
  process-wide table skips the new announcement and does not disconnect
  the peer. Only a peer at its own cap is disconnected. A wtxid
  announcement is re-requested as a wtxid and does not change another
  peer's txid parent. While that request is in flight, the same hash is
  not asked again as a txid.
- Charge outbound getdata and tx announcements against the per-peer send
  budget, and stop serving blocks once that budget is already over.
- The per-peer rate window keeps the previous second so a boundary does
  not grant a second full budget.
- Count v2 decoy packets and unknown message types in the per-peer rate
  window on tip-follow and IBD. One decoy that does not fit adds the
  rate-limit score. The peer is disconnected at the same threshold as
  other frames.
- Batch mempool transaction announcements into one inv per thousand,
  still charged against the per-peer send budget.
- Findings write-ups: 053, 054, 055, 056, 057, 058, 059.


- `/rest/` on the RPC listener is off unless `--rest` or `rest=` is set.
  It uses its own queue, and the body is read before that permit is taken.
- A silent-payment subscribe scans at most the recent 256-block window,
  including when the client passes a start height. The scan stops when
  the client hangs up.
- RPC waits are capped at two minutes inside the handler, so a long-poll
  that hits the cap still returns a JSON-RPC body. The listener drops a
  new connection once 256 are open. A long-poll does not hold a
  work-queue slot.
- API logs strip `xprv` / `tprv` material and silent-payment scan secrets.
- Findings write-ups: 063, 064, 065, 066.

## [0.7.0] — 2026-09-18

Named published **0.7** line. **Not 1.0.** Patch branch is `v0.7.x`. Schema 24
is still bumpable (named refuse/wipe, no silent wipe). Occupied **0.6.x**
(schema 20) stores **refuse** — wipe the datadir and redo IBD. Default mainnet
`--milestone 840000` skips historical script/sig checks (`--milestone 0` is
full scripts). `--sh-index` default off. BIP324 v2-only. GitHub Release: Linux
musl (operator) + Windows CRT-static PE + Darwin aarch64.

### Highlights

- **Wipe 0.6.x stores:** schema **24** refuses occupied schema-20 Class A
  (`wipe datadir and redo IBD`). Do not open a populated 0.6.x datadir in
  place. Empty 0.6 indexes rewrite `meta`.
- **Faster IBD:** loc rides the InFlight pin (load never loc-by-fk); body-queue
  `header_fk` skips header ensure; tip+1 hole racing by drain time; sequential
  `header.body` size/weight; BIP30 same-txid across a load wave.
- **Smaller store:** schema 22 `create.loc` + `seqsigwit.loc` (no three Class A
  `*.idx`); compact txout amounts; sealed fuse8 + SH occupancy mmap (heap
  `fuse8=` / `mphf_occ=` only).
- **Mempool persist:** packed schema 2 — 5 s dirty tail, one-record DEAD
  `pwrite`, no full `tx.body` rewrite on block strip. Leftover schema 1
  converts on open.
- **Frigate silent payments:** Electrum `blockchain.silentpayments.subscribe`
  (session scan key) plus `--sp-tweaks` / `silentpayments.unsubscribe`.
- **Wallet protocols:** Electrum **1.6** (`broadcast_package`, `mempool.get_info`,
  `outpoint.*`) and **1.7** leftovers; cheap Esplora `/blocks` from stored
  size/weight (schema 24).
- **Operator CLI / RPC:** kebab-only (`--sh-index`, `--sp-tweaks`,
  `--rpc-listen`); TCP auth is Bearer `{datadir}/rpc.token` (no `--rpcuser` /
  `.cookie`).
- **Testing:** catalog journeys absorb leftover twins; Core functional `run` is
  production-only; live P2P IBD in default CI; production LCOV floor **92%**.
- **CRAP:** required `coverage` runs `cargo crap --fail-above 30` with a chewed
  allowlist (P2P / IBD / RPC / store extracts).
- **Windows:** positional IO on IOCP handles no longer heap-corrupts on
  seal-roll / query smoke.

### Added

- **Wallet-protocol leftovers:** Electrum **1.6** `blockchain.transaction.broadcast_package`
  (local `accept_package`) and `mempool.get_info`; `protocol_max` **1.6** with
  1.6 `block.headers` as a list. Electrum **1.7** `blockchain.outpoint.*`.
  Frigate `blockchain.silentpayments.subscribe` (session scan key). Esplora
  `/fees/recommended` (sat/vB). Parked (not now): Electrum TLS/Tor in-binary
  (**Q-63**), GBT longpoll/Sv2 (**Q-64**), BIP157 filters (**Q-65**).

- **Esplora cross-surface leftover HTTP:** `esplora_broadcast_visible_in_rpc_and_electrum`
  pins `/blocks` start past tip (clamps), `/block/:hash/txs` one-past last page
  as `[]` (not 404), plus `/txids`, coinbase merkle-proof, and unspent
  `outspend/0` on the mined tip.

### Fixed

- **IBD loc-hole EngineFault:** load stamp no longer treats a live InFlight
  pin + `create.loc` miss as `invariant: create.loc hole after count`.
  Rereading loc count after the miss raced Class A append (mainnet 369k /
  407k). Miss stays same-wave (write fill / late `set_loc`).

### Changed

- **IBD tip-hole race at large blocks:** only **tip+1** gets the 4-peer race;
  later contiguous fetch holes get one racer until the prefix is in hand.
  Racers rank by expected drain time (`(queue+1)/EWMA`), not inflight count, so
  a fast peer with leftover densify beats an idle slow peer. An owner whose
  FIFO is still on other getdata is dropped from the hole hash (ticks are not
  progress on that hash) so an empty/faster peer can race. Mainnet ~912k sat
  `hole=1` with `conf blks=0` while BQ grew far bodies.

- **Q-54 Won't-fix:** ast-grep named-cap rules. Caps stay in
  [`docs/ibd-memory.md`](docs/ibd-memory.md) and production evict.
  Pinning `const = 128` is a second clippy. **Q-51** already owns
  shapes.

- **Coverage LCOV floor 92%:** production `LH*100 >= LF*92` (was 91%). Master
  has held ~92.0–92.2% since 2026-09-16. Still no never-falls ratchet.

- **Catalog journeys absorb leftover twins:** mature confirm pins Class A then
  accept and `confirm_wire_run` double-spend; unified wire pins empty
  `confirm_wire_run`; Electrum TCP pins `id_from_pos` pos OOB and mempool
  verbose `transaction.get`; cross-surface pins mempool-child `listunspent`
  `height=-1`; CLI smoke refuses dropped Core `--rpcuser`/`--rpcport` names.
  Dispatch/crate twins of those contracts are gone.

- **Catalog journeys absorb remine-pad confirm extras:** `three_stage` pins
  header-plan BIP68 MTP, same-run create then spend, and 546-shaped 2-vout
  merge; `confirm_load_ahead_of_write_does_not_badprev` pins tip-GC store MTP;
  one `wire_prep_parent_layout_and_load_ahead` pad covers load-ahead parent
  fill, already-archived plan=None annotate, and cold Class A denserels.

- **Catalog journeys absorb resume / hub-reorg / Esplora HTTP leftovers:**
  mature reconstruct pins `resume_work_path_after_tip` Class A after
  disconnect; `reorg_same_height_then_multi_block_branch` pins competing-spend
  multi-list (not `multi-spender`); live `esplora_broadcast` pins block
  JSON/raw/status/txid, outspends, merkleblock-proof, and scripthash
  info/summary/utxo/chain pages. Crate Esplora tests keep no-hub mempool/fees
  and reconstruct meters.

- **Catalog journeys absorb Electrum dispatch / Esplora tip-404 leftovers:**
  TCP `electrum_server_version_history_balance` pins `CARGO_PKG_VERSION`,
  `protocol_min` / `asof_protocol` / `server_version`; crate TCP no-hub
  covers Cake `tweaks.subscribe [0,1,false]`, `estimatefee` `-1.0`, and
  empty histogram. Live `esplora_broadcast` pins `/block-height`,
  `/block/:hash/header`, and `/tx` status/JSON (unknown OP_TRUE type).
  Dispatch twins of those contracts are gone.

- **Catalog journeys absorb RPC remine generate / gettxout twins:**
  live `esplora_broadcast` pins generate parent-before-child order and
  `scantxoutset` dropping a spent coinbase. Crate leftover `gettxout`
  covers include_mempool hide/show; `generate_selects_chained_mempool_parent_first`
  keeps the 3-tx index + immature + scan needles on `pad_empty_from`.
  `submitpackage_child_fail_keeps_parent` stays a crate unit (LCOV; the live
  pad has no spare mature coinbase after generate).

- **Crate connect spend rejects share one fixture:**
  `header_and_spending_boundaries` remains the catalog pin for same-block
  double spend, child-before-parent, `in < out`, subsidy+1, and immature
  coinbase. Four remine `accept_and_connect_block` twins collapse into
  `accept_rejects_connect_spend_rules` (one store; LCOV). The same-block
  double-spend arm uses distinct txids (the #593 twin was two copies of
  one tx and failed as `duplicate txid`). Store-less
  `rejects_coinbase_excess_value_fast` stays next to `p1_block_subsidy_halvings`.

- **IBD plan allows BIP30 same-txid across headers in one wave:**
  `archive_plan_batch_from_wire` rejects duplicate txid only inside one
  block. Cross-header repeats (mainnet 91842/91880 vs 91812/91722) keep
  both Class A rows; `batch_map` binds spends to the later fk. A 144-block
  load wave that used to `Corrupt("duplicate txid in block body")` at the
  first height of the batch (logged `@91699`) can IBD past that era.

- **IBD stamp skips header ensure when BQ carries `header_fk`:** header-sync
  already stored the row. Load stamp uses the BQ fk/hash (store row must
  match); hash mismatch is `BadBlock`. `ibd: perf` `header_skip=`. Wire
  planner fills packed ins from the stamp edge walk. Empty ins at Class A
  commit is `Corrupt` (write does not refill from wire).

- **Confirm size/weight is a sequential `header.body` rewrite:** contiguous
  header-fk runs are one 96-byte-record write (`put_size_weight_run`), no
  insert `put_lock`. Header-sync insert still stores zeros. `set_size_weight`
  remains for query lazy-fill of leftover zeros.

- **IBD load stamp never `create.loc`:** TipOnly miss of an InFlight parent
  leaves spent unset. Later-wave spent is `CreatePin::set_loc` or write TLS
  (mainnet 133433). plan=None leftover still `fill_missing_parent_ranges`.

- **Class A loc rides on the InFlight `CreatePin` Arc:** write `set_loc`
  after append; later-wave stamp binds spent/body from the pin. IBD load
  never loc-by-fk. EngineFault stamp fail reoffers the full batch and does
  not `request_single_block` or rewind `lookup_taken_hi` (the 352k Cascade
  isolate crawl).

- **RPC tip wait is one in-flight accept:** `getblockcount` /
  `getbestblockhash` / `wait_height` wait for the tip-accept job that was
  running when the call arrived (a queued follow-on connect may still be
  in flight). Unstable `RBITCOIN_RPC_WAIT_TIP_IDLE=1` restores lane-empty
  wait; the Core-functional bitcoind shim sets it. Not a production knob.

- **Stop paying Core harness in production:** P2P logs use a `p2p:` prefix;
  `debuglog_map.toml` is the Core debug.log dialect. TCP RPC is Bearer-only
  (the test proxy still accepts TestNode Basic and forwards Bearer). Named
  `args` peel is `echo` only on the node; the functional proxy expands
  AuthServiceProxy mixed `{args: […], maxfeerate: …}` into a positional list
  before forwarding. Hidden `getorphantxs` stays (operator dump of
  parked txs + announcer peer ids; `rpc_orphans.py` is `run`).
  `estimaterawfee` is the native 10-minute object (no fake Core
  `short`/`decay` tree). `NodeError::Init` carries exit 1 and the `Error:`
  prefix (**Q-66**). `getblockstats` reconstruct miss is
  `block body not in store` (shim still maps dummy `blk00000.dat` absence
  to Core's disk phrase). In-tree TCP tests send Bearer. Labeled
  `test_runner` prints **72** jobs (**66** inventory `run`; **201** skip).
  `echo` stays.

- **P2P shutdown waits a short grace** before aborting session tasks so a
  still-running P2P job cannot use the store after drop. Lingering tasks
  are still aborted (bounded). CI `rpc_invalidateblock` stop SIGSEGV.

- **Core functional `run` is production-only:** skip scripts whose asserts
  were only the bitcoind shim (`feature_help`, `feature_blocksdir`,
  `feature_dirsymlinks`, `feature_filelock`, `tool_rpcauth`) or Core
  decode/`validateaddress` dialect the node does not ship
  (`rpc_decodescript`, `rpc_invalid_address_message`). Live proxy no longer
  intercepts `decoderawtransaction` / `decodescript` / `validateaddress`.
  `feature_filelock.py` stays skip (`harness`). Labeled `test_runner` prints
  **72** jobs (**66** inventory `run`; Core expands transport twins and
  `wallet_txn_*` flags; **201** skip).

- **Sealed fuse8 mmap + no retained `open_keys`:** lookup maps every sealed
  `.fuse8` fingerprint array read-only (`fuse8=` heap **0** after
  `write_then_map` / `open_file`). Open OA is keyless; the seal sidecar
  collects keys from `txid.body` (crash-reopen still collects on open).
  Kernel reclaim of idle fuse is drop of file pages, not swap. Packed MPHF
  `g` stays FdOnly (mapped miss is one fault per lookup thread; `KIND_MPHF_G`
  keeps 128 pages in flight). `strong_tx` and mempool stay process `Vec`.
  `ibd: sizes` / `tip: perf` `fuse8=` is heap only; mapped fuse RSS is
  `file=`. After IBD, leftover `anon − accounted` can be mimalloc arenas
  (`free` ≠ `munmap`); optional operator `MIMALLOC_PURGE_DELAY=0`. Do not
  `malloc_trim` a mimalloc process. PR `windows` / `macos` smoke maps a
  sealed `.fuse8` and confirms a few blocks (`connect_chain_query_surface` /
  spend-edge).

- **SH BDZ3 occupancy mmap:** compact `read_compact_from` maps the
  `NN.mphf` prefix through occ (not tags). Rank popcounts mapped bytes
  (`HEADER+g` is not 8-aligned). Heap after open is the superblock table
  (`mphf_occ=`); packed `g` stays FdOnly. Windows/macOS smoke runs the
  compact packed-fd roundtrip.

- **Windows positional IO on IOCP handles:** `IoHandle` pread/pwrite sets the
  low bit of `OVERLAPPED.hEvent` so the packet is not queued to the completion
  port. A stack OVERLAPPED on a bound handle was harvested with `Box::from_raw`
  (`STATUS_HEAP_CORRUPTION` on seal-roll and query confirm smoke). A failed
  IOCP `push_*` (handle already bound to another thread's port) rolls back
  session pending so SH collect libc-completes instead of drain-hanging.
  A failed pending rollback poisons the session. The positional wait event
  is closed when the thread exits.
  Sealed `.mphf` is synced at write; `flush` only `sync_data`s the mutable
  `.val` (Windows `FlushFileBuffers` on a read-only handle is Access denied).

- **Mempool packed incremental persist (schema 2):** admits dirty RAM only;
  `persist_due` every 5 s writes the body tail then slots+meta (no fsync).
  Shutdown `flush` still fsyncs. DEAD of a durable slot is a one-record
  `pwrite`. Packed live records store fee/weight/txid/wtxid, a Class A–style
  packed tx, and per-vin `script_hash` / optional `create_fk`. Load uses stored
  hashes and one `Arc<Transaction>`. SH reindex and tip-entry purge batch
  Class A instead of per-vin `get_txout` / `chain_prevout`. Leftover schema 1
  converts to packed on open (vin aux empty; SH reindex batch-fills). Packed
  size is not promised smaller than bitcoin serialize (vin aux adds bytes).
  The 5 s path appends the body tail and `pwrite`s only new LIVE slot records
  (full slot table still on flush/grow/compact).

- **Same-peer compact retry:** a second `cmpctblock` for a hash already in
  `pending_cmpct` does not take another BIP152 fill slot or send a second
  `getblocktxn`. Two inbound peers can still fill the same hash.

- **Class A does not annotate spends:** Tip used to `put_spend_batch` (per-vin
  `tx.head` + spent RMW) and then confirm `post_commit` annotated the same
  slots. Direct already skipped that. Both modes now share the confirm abs-meta
  path only (`arch_write_spend_ns == 0`). `Query::confirm_block` (fixture
  `connect_block`) annotates after Class C the same way.

- **Wire plan trusts lookup parent loc:** `finish_archive_plan` no longer
  inserts `ParentIdent::new` / `fill_missing_parent_ranges` after
  `stamp_external_parents` already bound body+spent. `fill_missing_n` counts
  actual loc batches, not empty walks.

- **CRAP chew (P2P/IBD/scripts/tweaks):** drop allowlist entries for
  `on_block`, `on_blocktxn`, `on_tx_announce`, `need_any_valid_body_download`,
  `plant_valid_tip_child`, `rehydrate_class_a_into_body_queue`,
  `drive_script_waves_with`, and `serve_tweaks_subscribe` after extracts
  (block/cmpct accept, announce fee-gate, IBD need/plant/rehydrate, script
  wave start/drain, tweaks subscribe waves).

- **CRAP chew (confirm/chain/peer):** drop allowlist entries for
  `handle_peer_frame`, `ChainHub::accept_branch_inner`,
  `Query::resume_work_path_after_tip_excluding`, `assemble_block_prevouts`,
  `structural_validate_spends`, and `on_cmpctblock` after extracts (peer
  decode vs sync match, branch precheck/connect, resume index/walk,
  assemble non-cb inputs, structural meta/pending/BIP68, compact reconstruct).

- **CRAP chew (RPC/CLI/store/lookup):** drop allowlist entries for `method_help`,
  `operator_config_from_args`, `apply_peer_event`,
  `ScriptHashTable::apply_head_upserts`, `Store::open_layout`, and
  `wire_lookup_phase` after coverage pins and extracts (RPC help arms, conf/log
  argv, peer-event match, SH home upserts, open-layout migrate/leftovers,
  lookup contiguous/bind).

- **Tip-mode mempool purge after catch-up drops conflicts and persists DEAD:**
  leftover txs whose inputs were spent by a different confirmed txid are
  evicted at `set_relay_enabled(true)`, and slot deaths are written even when
  compact does not fire. Same-txid confirmed leftovers still drop; a child of
  a now-confirmed parent stays. `analog_milestone_and_mempool_persist` pins
  restart → catch-up → relay-on.

- **Mempool block strip no longer dumps `tx.body`:** DEAD marks persist
  slots+meta once (`persist_if_dirty`) instead of rewriting the whole sidecar
  every 32 deaths. That was `mp_strip=` 5–8s on a ~70k pool (thousands of
  full-file writes per block). Admits still coalesce body writes at 32.

- **Electrum verbose `transaction.get` matches electrs timestamps:** confirmed
  verbose objects include `time`/`blocktime`/`confirmations`/`blockhash` plus
  `vin`/`vout`/`size`/`version`/`locktime`/`hash`. Mempool verbose is
  `confirmations: 0` with no block stamp. `id_from_pos` third arg `merkle=true`
  returns `{tx_hash, merkle}`. Cake was dating confirmed txs as today because
  `{hex,txid}` is a non-empty map without `time`.

- **CRAP chew (getdata/store/asmap):** drop allowlist entries for
  `serve_getdata`, `Store::check_confirmed_height`, `assemble_run`,
  `Query::join_spends_wave`, `ScriptHashTable::unlink_create`,
  `SegmentedTxHead::probe_candidates_batch_wave`,
  `ChainHub::reconsider_block_inner`, and `sanity_check_bits` after coverage
  pins and extracts (getdata block/compact/wtx, header-tx range, assemble
  MTP/bits, spend-join fks, unlink home write, probe unsealed/sealed waves,
  asmap opcode helpers, invalidated-path take).

- **Rust-style CLI, default RPC ports, and token auth:** operator flags are
  two-dash kebab (`--rpc-listen`, `--rpc-url`); short flags are `-h`/`-V` only.
  `--shindex` / `--sptweaks` are `--sh-index` / `--sp-tweaks`. JSON-RPC is
  `--rpc` (`{datadir}/rpc.sock`) and optional `--rpc-listen` (default
  `127.0.0.1` and Core-matching 8332/18332/38332/18443). TCP auth is Bearer
  `{datadir}/rpc.token`; `--rpcuser` / `--rpcpassword` / `.cookie` are gone.
  `rbitcoin-cli` uses `--datadir` / `--network` / `--rpc-url` /
  `--rpc-token-file`. The functional shim still writes Core `.cookie` from
  the token. [`OPERATOR.md`](OPERATOR.md), [`docs/rpc.md`](docs/rpc.md).

- **No concatenated `rbitcoin-node` aliases:** kebab CLI / snake_case conf only
  (`--prefill-compact` / `prefill_compact=`). Concatenated Core spellings
  (`--prefillcompact`, `--minrelaytxfee`, `--rpcworkqueue`, …) are unknown.
  The functional shim still maps Core names.

- **Fee estimates hold the last defined rate into far depths:** when the
  pool is thinner than N blocks and block-p10 history is empty, 144/504/1008
  keep the faded mid rate instead of Esplora `1.0` (insufficient sentinel).
  Empty pool is still `-1` / `1.0`.

- **CRAP chew (WS/RPC/script):** drop allowlist entries for
  `cheap_submit_tx_reject`, `getnodeaddresses`, `handle_client_msg`,
  `parse_client_msg`, `backfill_sp_tweaks_cancellable`, `checksig_legacy`,
  `confirm_write_phase`, `BinaryFuse8::try_from_keys`, and `run_all_script_rows`
  (exclude `core_vectors.rs` — `#![cfg(test)]` fixture runner). Coverage pins
  plus extracts (`parse_*_track`, CHECKSIG encodings, already-committed write,
  archive-plan commit, fuse8 geometry/peel).

- **CRAP chew (next 8):** drop allowlist entries for `TxTable::backfill_head_from`,
  `scripthash_index_data_present`, `Store::revalidate_tip_window_n`,
  `Query::load_thin_tweaks_range`, `op_checkmultisig`,
  `validate_block_structure_with_pres`, `read_proc_rss`, and `getblock`
  after coverage pins and small extracts (`HeightPlan`, checkmultisig match
  loop, block tx layout, `/proc` RSS parsers, `getblock` unknown-hash).
  `StrongTxTable::count_ones_bits` stays allowlisted (file-backed walk is
  unused while the bit image stays L2).

- **CRAP chew (10 easiest):** drop allowlist entries for `stamp_external_parents`,
  `gbt_proposal_connect`, `gbt_chain_txout`, `header_head_occupied`,
  `ConfirmStats::miss_on_from_code`, `ConfirmRejectClass::from_net`,
  `prevout_from_block_or_query`, `force_announce_txid`,
  `ScriptHashTable::publish_sorted_shard`, and `bit_is_active` after coverage
  pins (and a stamp in-flight extract) put each ≤30.

- **Operator CLI kebab + conf snake_case:** leftover concatenated Core spellings
  (`--prefillcompact`, `--minrelaytxfee`, `--rpcworkqueue`, …) are advertised as
  kebab (`--prefill-compact`, `--min-relay-tx-fee`, `--rpc-work-queue`). Conf
  keys are snake_case with `=` (`max_inbound=`). Concatenated aliases still
  apply. Help notes end with
  a period; duration placeholders are `SECS`.

- **Fee estimates bias for inclusion confidence:** N=1 inverts at 99%
  (80% of the next block, 2× admit-EMA, confirm-memory p90 clip). Confidence
  fades linearly to 90% at N=6 and holds (95% fill, 1× EMA, p90 of per-block
  p10s). Same Electrum/Esplora numbers.
  [`docs/mempool-fee-estimation.md`](docs/mempool-fee-estimation.md).

- **Electrum `silentpayments.unsubscribe` drops the session scan:** a later
  tip no longer walks that scan key (mismatch address leaves it). Catalog
  journeys pin outpoint tip notify, confirmed vs mempool spent JSON, package
  success, SP start clamped to tip, live `startingheight` at the seeder tip
  with `synced_*` still `-1` until a header hash is known, and `/fee-estimates`
  depths.

- **Catalog journeys own yesterday's operator pins:** Electrum **1.6**
  outpoint / silent-payments TCP, `broadcast_package` success, live
  `getpeerinfo` clock/sync fields, and Esplora `/fees/recommended` sit on
  existing catalog pads. Dispatch/TCP twins of those contracts are gone.
  Mock-clock / connecting / header-only `getpeerinfo` guts stay.

- **Coverage 91% LCOV floor + CRAP fail-above 30:** drop the never-falls
  LCOV ratchet (llvm-cov hit counts jitter). Floor is unrounded
  `LH*100 >= LF*91`. After LCOV, `cargo crap --fail-above --threshold 30`
  with today's production CRAP>30 functions allowlisted in
  `.cargo-crap.toml` (chew through later). No `--fail-regression`.
  [`TESTING.md`](TESTING.md).

- **`getpeerinfo` / `getnetworkinfo` clock and sync fields are session state:**
  per-peer `timeoffset` is VERSION time minus connect time (`0` before
  handshake). `synced_headers` is the height of the peer's advertised best
  block when we know it, else `-1`; `synced_blocks` is that height only when
  the hash is on our best chain. `getnetworkinfo.timeoffset` is the median of
  outbound handshake-complete offsets (`0` if none). Connecting rows report
  `startingheight` `-1`.

- **`syncwithvalidationinterfacequeue` is not a node method:** `-32601`
  Method not found (no wallet/index callback queue). The functional proxy
  still returns `null` so Core `sync_mempools` keeps working.

- **Compact `blocktxn` apply owns first-pass slots:** pending compact keeps
  mempool/extra/orphan hits from the initial short-id walk. `blocktxn`
  overlays only the missing indexes and does not re-query the live map, so a
  mempool write or eviction during the RTT cannot force a full `getdata`.
  [`COMPAT.md`](COMPAT.md).

- **Fee estimates blend live flow with block history:** Near targets invert
  stock + capped admit-EMA (0.1 sat/vB candidates; under-full pool with live
  stock answers min-relay for N=1–5, not a last-chunk far rate). Far targets
  (144/504/1008) follow per-block p10 of confirmed packages (insufficient
  without history). Mid depths use `w=exp(-(N-1)/6)`. Confirm-memory clips
  N=1 only. Esplora `/fee-estimates` rounds to 0.1 sat/vB.
  [`docs/mempool-fee-estimation.md`](docs/mempool-fee-estimation.md).

- **Operator logs:** tip-follow and P2P INFO/TRACE use rbitcoin lines
  (`tip: best=`, `p2p: headers sync`, `p2p: getdata wtx`, `p2p: received tx`,
  `p2p: accept dropped … (prev not found)`). A store tip more than two hours
  ahead of the clock aborts in store language (not Core `-reindex-chainstate`).
  Core functional `assert_debug_log` / InitError needles stay in
  `scripts/core-functional/debuglog_map.toml` (no `--log-dialect` flag).

- **Operator CLI is kebab-only:** `--min-chain-work`, `--max-tip-age`,
  `--max-inbound`, `--blocks-only`, `--trusted` / `--always-relay` / `--relay`,
  `--ua-comment`, `--peer-timeout`, `--signet-challenge`. No Core aliases on
  `rbitcoin-node` (no `--maxconnections` / `--whitelist` / `--assumevalid-height`).
  Core names stay on the functional `bitcoind` shim (`N−11` inbound from
  `-maxconnections`). Densify/`enter_tip_mode` is catch-up; relay-inhibited
  after the switch is `--min-chain-work` + `--max-tip-age`; RPC
  `initialblockdownload` is the Core alias for that latch.

- **Dialect:** crate/README/IBD text says **relational archive** / Class A/B/C /
  densify (not “libbitcoin-class”). Production rustdoc states local invariants
  instead of Core C++ field names. Script comments use BIP/rule language.
  Disconnect score in P2P logs (not banlist). Native serve/cmpct lines use
  `tx=` (not Hungarian `ntx=`).

- **Core functional `run` is production-only:** skip scripts whose asserts
  were only the bitcoind shim (`feature_help`, `feature_blocksdir`,
  `feature_dirsymlinks`, `feature_filelock`, `tool_rpcauth`) or Core
  decode/`validateaddress` dialect the node does not ship
  (`rpc_decodescript`, `rpc_invalid_address_message`). Live proxy no longer
  intercepts `decoderawtransaction` / `decodescript` / `validateaddress`.
  `feature_filelock.py` stays skip (`harness`). Labeled `test_runner` prints
  **72** jobs (**66** inventory `run`; Core expands transport twins and
  `wallet_txn_*` flags; **201** skip).

- **Core `-bind`/`-port` map to `--listen`:** bare `-port` binds `0.0.0.0`
  plus onion `127.0.0.1:port+1`; TestNode `bind=127.0.0.1` stays loopback.
  `Bound to` matches those sockets. `feature_port.py` is `run`.

- **`--check-blocks N`:** store-open revalidate window (default 6;
  `0` / negative = whole chain). Shim maps Core `-checkblocks`.

- **Datadir exclusive lock:** `rbitcoin-node` flocks `{datadir}/.lock`.
  Dummy Core `blocks/blk00000.dat` is shim-only (`rpc_getblockstats`
  rename needle). No live-node `blocks/.lock` and no fake SQLite `-wallet`
  InitError.

- **Orphan park / `EraseForPeer`:** announcer peer ids on parked txs;
  handshake/INV stay off the tokio reactor write lock. Hidden
  `getorphantxs` dumps the park.

- **CIDR / bind net permissions:** shim `-whitelist` / `-whitebind` → `--net-permission` /
  `--net-permission-bind` (implicit flags, in/out, `--net-permission-relay` /
  `--net-permission-force-relay`). Operator `--trusted` / `--always-relay` / `--relay`
  stay global inbound knobs (not promoted from a CIDR/bind grant).
  Headers-sync stall timeout uses session `noban` (CIDR or `--trusted`).
  `getpeerinfo.permissions` is per-peer. 0-value
  spendable outputs are `dust` (Libre still admits 1-sat). Forcerelay and
  `--always-relay` recent-rejects skip ATMP on the second send (cleared on
  tip connect; fee / cluster-limit rejects stay reconsiderable). IPv6 CIDR
  grants (`noban@::1`, `2001:db8::/32`). Conf `net_permission_bind=`
  listens (same sockets as `--listen`). Shim `-whitebind` is bind-only
  (no synthesized CIDR `--net-permission`).
  `p2p_permissions.py` is `run`.

- **Coverage ratchet is merge-base, not tip of master:** PRs must not lower
  the **displayed 2-decimal** production LCOV percent vs the **highest**
  green-`master` snapshot whose SHA is an ancestor of
  `git merge-base(PR tip, origin/master)`. Raw LH jitters a few hits under
  llvm-cov; a wobble that still prints the same `91.25%` is a pass. Master
  jobs that landed after the branch forked are ignored. History:
  `badges/coverage-history.jsonl`. [`TESTING.md`](TESTING.md).

- **SCHEMA.md matches live 24:** common-header version is 24; loc freeze
  names `create.loc.ovf` u32/u32; empty-open paths rewrite `meta` to 24.

- **Owner docs match open():** `docs/invariants.md` names occupied-22/23
  payload rewrites; `OPERATOR.md` occupied 22/23 rewrite **`meta` first**,
  then ovf / `header.body`.

- **IBD tip-hole assign:** densify issues no new far getdata while `hole=` is
  open; tip-hole races prefer short inflight queues; an aged hole owner is
  dropped when another peer exists. After the confirm prefix is in hand, at
  most one extra racer on the first in-window gap, and only if that owner is
  missing, aged, or a quarter-median lemon. Repeat stall/relative-slow kicks
  lengthen AddrMan cooldown (10m / 30m / 2h) and force the SLOW flag.
  [`OPERATOR.md`](OPERATOR.md) notes `--max-outbound 8` on a constrained
  uplink (IBD floor; no new per-peer flag).

- **`height_by_hash` tip delta:** merged confirm and multi-height shrink
  extend/retain the in-process hash→height map. A full `0..=tip` header walk
  remains open / `invalidate` only. A miss **at or below** the live tip is
  `Corrupt("invariant: height_by_hash confirmed header missing")`. A request
  past the live tip (stale snapshot / concurrent disconnect) retries the
  live tip so RPC/Esplora get `None`, not Corrupt.

### Fixed

- **Unknown-parent compact asks for headers; unsolicited unknown-parent
  block disconnects:** `cmpctblock` whose prev is missing keeps the header
  in-session (`pending_headers`) and retries `getheaders` even if one is
  already in flight (`p2p_sendheaders` `mine_reorg`, `feature_bip68_sequence`
  catch-up) without storing garbage hashes. Reconstruct and hold the
  body even when one-block work looks weaker than a tall tip. Catch-up
  `getdata` uses witness bodies for hashes not on our validated tip
  (compact is tip-relay); a requested compact is not ignored as
  low-work. Held side-branch bodies stay capped at 320; in-flight
  getdata hashes are not FIFO-evicted. An unsolicited
  `block` with a missing prev is `AcceptBlock FAILED (prev-blk-not-found)`
  and disconnects (`p2p_mutated_blocks`). A *requested* unknown-parent
  body stays parked for drain and getheaders from our locator. HB
  `sendcmpct` is written as soon as a peer is selected.
  Completion-session drain-on-drop matches `UringSession` drop (no
  process abort if the kernel has not harvested CQEs).

- **Compact extra-pool is not compact prefills:** Core extra-compact holds
  rejects/orphans/replacements. Prefills from a failed compact must not
  complete a later `cmpctblock` of the same spends (`p2p_compactblocks`
  `test_multiple_blocktxn_response`).

- **IBD recently-confirmed ring:** `accept_block` only records wtxid AlreadyHave
  when mempool relay is on, matching `note_confirmed_tip`. Txs confirmed
  during IBD are requested again after tip-follow (`p2p_ibd_txrelay.py`).

- **RPC `submitpackage` is sequential ATMP then package remainder:** a later
  member fail keeps already admitted txs. Min-relay / missing-input remainders
  are re-evaluated as a package (CPFP parent below min-relay + paying child).

- **Package rollback restores RBF victims:** a later package member fail
  re-admits txs the accepted members had replaced.

- **Pending-fork headers check nBits and MTP:** `ensure_header` no longer
  persists a header-only child on claimed POW alone. Wrong bits or
  `time <=` parent MTP is rejected; a persist walk stops at the first error.

- **Package admit is all-or-nothing:** `accept_package` / RPC `submitpackage`
  rollback uses `remove_txid_tree` (hub `unindex_evicted`). Min-relay waiver
  is a child-with-parents ancestor tree only.

- **Compact fill + isolate:** a full `block` for a pending compact releases
  the Q-60 fill slot. Unique-fill merkle fail counts as a failed compact
  (second attempt disconnects; hash is not `BLOCK_FAILED`). Isolate after a
  multi-block consensus fail stays one-block until confirmed tip passes the
  original wave’s last height.

- **Store/query fail-closed:** poisoned held identity pread does not
  libc-complete; loc 8-wide prefix-sum is SSE2; negative output encode is
  Corrupt; loc-by-fk miss after Class A is Corrupt; reject rewind moves
  lookup-started-high with consume-high.

- **RPC honesty:** `maxfeerate` is sat/vB (default 10000; `>= 100000` is
  `-8`). sendraw over-cap is `-25` configured-max (`testmempoolaccept`
  stays `max-fee-exceeded`); `--rpcworkqueue` full permit is HTTP 503
  (one POST is one slot); `-blocksonly` sendraw of a valid tx still admits.
  Core BTC/kvB `maxfeerate` is the functional-harness proxy only.

- **`preciousblock`:** equal-work sibling still activates; an error path
  does not leave the preference set.

### Added

- **Esplora cross-surface leftover HTTP:** `esplora_broadcast_visible_in_rpc_and_electrum`
  pins `/blocks` start past tip (clamps), `/block/:hash/txs` one-past last page
  as `[]` (not 404), plus `/txids`, coinbase merkle-proof, and unspent
  `outspend/0` on the mined tip.

- **Cheap Esplora pages (schema 24):** `header.body` stores BIP144 size and
  BIP141 weight so `/blocks` and `GET /block/:hash` JSON skip reconstruct
  (`/raw` still rebuilds). Occupied 23 rewrites 88→96 B rows. Optional
  `--max-sh-creates N` (default 0 = unlimited) refuses Electrum/Esplora SH
  joins over N creates (503 / JSON-RPC error, no truncated stats).
  `GET /address|scripthash/…/txs/summary` is a compact dialect (not
  Blockstream Esplora `API.md`; mempool.space-shaped `{txid,value,height,time}`,
  confirmed `/txs/chain` paging). `--esplora-block-template` enables
  `GET /block-template` (default 404). Surface: [`COMPAT.md`](COMPAT.md).

- **Compact reconstruct stats and extra prefill:** each compact
  reconstruct logs one INFO `cmpct reconstruct` line from the fill that
  built the block (not a later mempool snapshot). `--prefillcompact`
  / conf `prefillcompact=` (default **on**; `=0` disables) packs extra BIP152
  prefills (10 KiB cap, extra-pool last) on high-bandwidth announce and
  CompactBlock getdata, including generate / `submitblock` / full-block
  NewPoWValid when packing does not delay forward (`try_read` only).
  Receive any well-formed inbound prefills either way.

- **Process Electrum/Esplora on `--blocksonly`:** `node_run_p2p_short` listens
  Electrum + Esplora after catch-up. `broadcast` / `POST /tx` junk is a
  decode error; a consensus-invalid tx is hub `broadcast reject` / HTTP 400
  — not `mempool not available` and not `relay disabled`. P2P/RPC `-blocksonly`
  pins stay.

- **Subsidy interval=2 overlay; H8 stays the header unit:**
  `header_and_spending_boundaries` overlays `ChainParams` halving interval=2:
  empty at interval−1 is still 50 BTC; at interval 25 BTC; `subsidy+1` at
  the new floor rejects. H8 exact +2h stays
  `h8_timestamp_exactly_two_hours_accepts_plus_one_rejects` (not duplicated
  with `with_now` on the connect pad). Subsidy **table** stays
  `p1_block_subsidy_halvings`.

- **Held 16 vs 17 park + genesis disconnect + leftover identity:**
  `reorg_same_height_then_multi_block_branch` parks 16 and 17 equal-work
  siblings as `valid-headers` (product held cap 320 does not FIFO at 17).
  `chain_connect_reorg_and_growth` disconnects to genesis, reconnects the
  suffix, then a poisoned merkle in the last 6 confirmed heights shrinks
  tip on `Query::open`. `resume_tx_head_resolves_external_prev` leftover
  TipOnly stamp is the one connected fk; RAM leftover map clobber stays
  one slot. Held 320 FIFO stays `hold_body_caps_at_320_fifo`.

- **Genesis+1 IBD + empty headers EOF vs lag:** `two_node_header_and_block_sync`
  is genesis+1 (8-block dual-seeder stays `ibd_two_peers`). Empty `headers`
  with lag keeps header sync; drained most-work path latches `headers_done`.
  Inflight-16 is B7.

- **Serve window 16 vs 17:** inbound `getdata` of 20 witness blocks serves
  `MAX_SERVE_BLOCKS` (16); the 17th is not queued
  (`getdata_skips_reconstruct_when_serve_inflight_at_cap`). Compact live pad
  stays 2-tx / merkle-fail / orphan. Catch-up window guts stay.

- **Feeler silence + inbound eviction rank:** `p2p_feeler_completes_and_closes`
  still completes VERSION then closes; `run_feeler_timed` on a silent socket
  is `Timeout`. `p2p_inbound_full_rejects_extra` still refuses the extra
  follow at `max_inbound=1`; `select_inbound_eviction` 21-cand ranking picks
  an unprotected slow peer. Inbound/outbound/plain silence and noban guts stay.

- **Same-process body-queue residue:** `serve_after_restart_via_reconstruct`
  restart RAM queue is empty. Planted leftover then
  `rehydrate_block_queue_residue` drops at/below tip, skips empty payloads,
  keeps above-tip wire, unknown height stays queued. `has_block` /
  known-archived keep and tip+1 gap `missing` stay crate guts.

- **CLI unknown conf key + `--peertimeout=1`:** `node_cli_and_surface_smoke`
  `--conf` with `unknown_key=1` still `--smoke`s. Conf `minrelaytxfee=-1`
  and `network=nope` fail start. `--peertimeout=1` smokes; `0` still
  InitError. Conf parse guts stay.

- **Mempool leftover `slots.tmp`:** `analog_milestone_and_mempool_persist`
  plants leftover `slots.tmp` after a clean flush; `MempoolHub` open
  finishes the rename and live count matches. Truncated `tx.body` vs
  slots refuses (not a silent empty pool). Compact crash guts stay.

- **RPC exact `maxfeerate` / `maxburnamount` + scantxoutset arms:**
  `sendrawtransaction` at default 0.10 BTC/kvB accepts; one sat over is
  `max-fee-exceeded`; `maxfeerate=0` still admits the huge-fee tx.
  `maxburnamount` equal to the OP_RETURN sat accepts; amount−1 rejects.
  `scantxoutset` `abort` / `status` / empty scanobjects / unknown action.

- **Process Esplora `/blocks` paging + one WS:** `esplora_broadcast_visible_in_rpc_and_electrum`
  `GET /blocks` is 10 newest; `/blocks/0` is genesis-only; `/blocks/:tip`
  starts at the tip. `/block/:hash/txs/25` last page is shorter than 25;
  unknown hash is 404. Same process: WS `want: blocks` and `track-tx`
  confirm on the pad `generate`. Caps 64 vs 65 stay crate tests.

- **Process wait/longpoll + getblock edges:** `esplora_broadcast_visible_in_rpc_and_electrum`
  `waitforblockheight` timeout=0 while behind returns the live tip;
  `waitfornewblock` / `waitforblockheight` and GBT current `longpollid`
  wake on the pad `generate` (stale id stays immediate). `getblockhash`
  tip ok / tip+1 is `-8`; unknown `getblock` is `-5`; verbosity 0 is hex
  and 2 has vin/vout. Wait-on-stop units stay.

- **Connect-path H4/H6 and BIP68 time:** `header_and_spending_boundaries`
  accepts a matching height-1 checkpoint, rejects a mismatch, and
  `validate_header` of a too-easy compact against mainnet `pow_limit` is
  `target above pow limit`. Same pad: BIP68 time-type `nSequence` of the
  height-101 child is `bad-txns-nonfinal` while prev MTP is short, then
  accepts after empty pads raise MTP. `finality_tests` / H8 units stay.

- **Process `-blocksonly` on live `run_p2p`:** `node_run_p2p_short` sets
  `mempool.blocksonly` and `-maxtipage` (so the 3-block 2011 pad leaves
  `IsInitialBlockDownload`). After catch-up, `getnetworkinfo` `localrelay`
  and `getmempoolinfo` `relay_enabled` stay false; `sendrawtransaction` is
  not the serving-only refuse; a seeder inbound `tx` disconnects the session.
  PeerHub `p2p_blocksonly` units stay.

- **`preciousblock` equal-work + held `getchaintips`:** RPC
  `invalidate_reconsider_tip` parks an equal-work sibling (`submitblock`
  `inconclusive`), `preciousblock` the loser then the original tip, ignores
  less work, and unknown hash is `-5` `Block not found`. Hub
  `reorg_same_height_then_multi_block_branch` pins `valid-fork` vs `active`,
  held `valid-headers`, FIFO parks, and the same precious/unknown needles.
  Held cap 320 FIFO stays `hold_body_caps_at_320_fifo`.

- **Live compact unique-fill merkle fail:** `p2p_compact_hb_getblocktxn_and_orphan`
  plants a mempool bait under a compact short-id whose header merkle is a
  different extra tx. Reconstruct GetDatas the hash (not `getblocktxn` /
  `accept_branch`); the header is not `BLOCK_FAILED`; the honest full `block`
  then connects. Live mutated `block` still disconnects in `on_block`
  (`bad-txnmrklroot`). Reconstruct units stay.

- **Electrum TCP line cap, merkle height, history window:**
  `electrum_server_version_history_balance` pins request line at
  `max_request_bytes` vs one-past `-32600` `request line too long`,
  `get_merkle` of a known txid at the wrong height, and `get_history`
  `from_height` / exclusive `to_height` / `to_height=-1` (subscribe status
  stays full). Leftover-mempool TCP pins `broadcast` non-hex and
  consensus-invalid with a hub attached.

- **Package count/weight and CPFP min-relay:** `submitpackage` refuses more
  than 25 hexes and over-weight packages with `package too large` (same needle
  as Esplora `POST /txs/package`). `accept_package` admits a below-min-relay
  parent when the combined ancestor package meets min-relay. Cross-surface pins
  25/26, over-weight, exact incremental RBF, exact 100 sat/kvB, and HTTP 1p1c
  CPFP.

- **Confirm reject isolate at emit:** `emit_confirm_reject` downgrades a
  multi-block consensus fail to Cascade and requests a one-block retry.
  `isolate_if_batched` stays the class table.

- **Process `submitpackage` after IBD leave:** `esplora_broadcast_visible_in_rpc_and_electrum`
  keeps serving-only `submitpackage` refuse (stale tip, relay off), then `generate`
  latches IBD false and enables relay. `submitpackage` then pins maxfeerate reject,
  1p1c success, and already-in-mempool continue. Same pad also pins process
  `getmempoolancestors` / `getmempooldescendants` / `getmempoolcluster` /
  `gettxspendingprevout` / `getmempoolfeeratediagram` / verbose `getrawmempool`
  on the Esplora 1p1c. Dispatch maxburn fail stays a unit.

- **Process `getpeerinfo` on live `run_p2p`:** `node_run_p2p_short` `--connect`s to a
  seeder, then JSON-RPC `getpeerinfo` (v2 outbound-full-relay), `getconnectioncount` /
  `getnetworkinfo` / `getnettotals` / `ping`, `addconnection inbound` refuses,
  `disconnectnode` clears the session, and `addnode onetry` reconnects as `manual`.
  Exit via `stop`. `max_run_secs=0` stays a node-crate unit.

- **Process package + live mempool HTTP:** `esplora_broadcast_visible_in_rpc_and_electrum`
  pins Esplora `POST /txs/package` 1p1c success, process `gettxout` (confirmed,
  mempool create, mempool-spent hide), `getchaintips`, live `GET /mempool` /
  `/mempool/txids` / `/mempool/recent` / `/fee-estimates`, and serving-only
  `submitpackage` refusing while relay is off (`sendraw` still admits).
  Package JSON errors and dispatch `gettxout` stay units.

- **P2P getblocks / feefilter / bloom:** live follower `getblocks` is answered
  with `inv`, inbound BIP133 `feefilter` is recorded, and `filterload`
  disconnects (bloom off). Oversize locator and MemPool/`filteradd`/`filterclear`
  stay units.

- **IBD BQ residue:** same-process `rehydrate_block_queue_into_confirm` drops
  at/below tip, keeps above-tip wire even if `has_block` / known-archived,
  skips empty payloads, and marks unknown-height plus tip+1 gaps missing
  for densify. Process restart still starts with an empty RAM queue.

### Fixed

- **`p2p_timeout_getaddr_and_keepalive_ping` follow handshake:** shrink
  `peertimeout` to 1s only after the live follow (BIP324 + VERSION). Setting it
  first let a unix-second heartbeat drop the inbound mid-handshake
  (`v2 length prefix eof`). v1-magic / pre-verack still use 1s.

- **`cmpct_differential` missing-index split:** Core extra-txn can fill a
  duplicate-txid short-id we still `getblocktxn` (018). Recipe
  `[2, 203, 4, 63]` is ours `[1, 4]` vs Core `[1]`. Agree when Core's indexes
  are a subset of ours; still panic if we filled a slot Core requested.

### Changed

- **Schema 23:** `create.loc.ovf` is 16 B (`fk:u64` + u32 strides / `n_out`) so a
  consensus-valid ~1 MiB txout (mainnet 896696 OP_RETURN) and `n_out > 65535`
  store. Occupied schema 22 rewrites 12 B ovf rows and `meta`. Occupied 15–21
  Class A still refuses. Spent vin stays u16. A 22 binary refuses 23 `meta`.

- **llvm-cov drops `rbitcoin-bench`:** optional host client crate is not a
  coverage gate (`cargo llvm-cov test --exclude` + LCOV IGNORE).
  `cargo test --workspace` still runs its lib tests.

- **Live P2P IBD in default CI:** hop serve, dual live seeders (8-block),
  post-IBD tip follow, getheaders gap fill, and product `run_p2p --connect`
  run in `cargo test --workspace` and `coverage.sh`. 48-block dual-seeder,
  20-block combo, and 4-node mesh are gone. `scripts/integration.sh` is gone
  (**Q-38** completed). [`TESTING.md`](TESTING.md).

- **Tier A IBD in default CI:** `serve_after_restart_via_reconstruct` and
  `ibd_skips_dead_peer` run in `cargo test --workspace` and `coverage.sh`.
  The separate `multinode` job is gone. [`TESTING.md`](TESTING.md).

- **No loc-count echo:** packed decode already walks loc `n_out` / seqsigwit
  `input_count`; drop the tautological len==count Corrupt. `spent_record_len(0)`
  is `0×8` (no special case). Delete unused no-op `head_reserve_additional`.

- **Coverage gate:** LCOV `LH`/`LF` counts **production files** only (test
  modules / `rbitcoin-test` / `testutil` excluded).
  `two_node_header_and_block_sync` runs under `coverage.sh`.
  [`TESTING.md`](TESTING.md).

- **Schema 22:** `create.loc` + `seqsigwit.loc` (no Class A `{txout,spent,seqsigwit}.idx`).
  LAYOUT17 omits `output_count` (decode `n_out` from loc). Spent slot is flags +
  u40 spend fk + u16 vin. `txout` amount is flags bits 4–7 = decimal
  exponent (0–9) + ULEB mantissa (`sats = mantissa × 10^e`; canonical compact,
  messy amounts stay `e=0`). Occupied 15–21 Class A with creates refuses
  (`wipe datadir and redo IBD`). Empty 15–21 rewrite `meta` to 22 and
  unlink leftover `spent.off` and leftover `*.idx`. A 21 binary refuses 22
  `meta`. Esplora `/outspend(s)` emits `vin` from the slot (mempool overlay uses
  the hub tx input index). First-wave Outs guess is `4+(max_vout+1)×38`.
  Drop `HeadOpenOpts::idx_soft_span` / `StoreLayout::with_idx_soft_span` /
  `RBITCOIN_TX_IDX_SOFT_SPAN` (unread after loc; `tx.head` still rolls at OA
  80% only).

### Added

- **Live coverage badge:** Shields endpoint from the last green `master`
  `coverage` job (`badges` branch `coverage.json`).
  [`TESTING.md`](TESTING.md).

- **asmap ASan fuzz:** nightly `asmap` target runs Core `SanityCheckAsmap` then
  `Interpret` (`AsMap::from_bytes`, leftover 16-byte IP). Junk must not panic
  or hang.

- **`--sptweaks-dust SATS`** (conf `sptweaks_dust=`): Electrum
  `blockchain.tweaks.subscribe` omits P2TR `output_pubkeys` with
  `value <= SATS` and drops txs that then have none. Default **1000**.
  `0` serves every value. **546** matches Cake electrs `sp_min_dust`.
  Index is unchanged (serve-time only). [`OPERATOR.md`](OPERATOR.md) /
  [`COMPAT.md`](COMPAT.md).

### Fixed

- **Head-resolve loc after identity:** three probe+identity waves pick fk
  only; **one** `create.loc` batch runs after TLS drops (FdOnly / standalone
  bulk). Loc is not on the held probe ring: probe poison / empty-CQ retry /
  live-ring libc-complete stay on the probe session; loc shorts libc-complete
  on their own batch and do not consume probe recover credit. `range_batch_ctx`
  on a still-held session keeps poison fail-closed. Window extract is a running
  sum + SIMD deinterleave (zero bytes in the same 16-byte load), not prefix
  `Vec`s plus a separate sentinel scan.

- **io_uring wait Ready requires a CQE:** `submit_and_wait_one` peeks the
  CQ after enter. `io_uring_enter` returns SQEs submitted; an empty CQ is
  TimedOut on the drain budget, not Ready. Live harvest (held pread/pwrite,
  probe, BDZ g-pages, spend annotate, SP tweaks) waits then retries; one
  empty harvest is not batch death or `io_uring wait timeout`. libc-complete
  on a live ring remains last-resort for leftover submit/push fail.

- **Mixed `create.loc` windows:** a no-ovf running sum bails to
  `decode_create_pair` when the 16-byte SIMD load contains a zero (overflow
  sentinel). Same pairs as scalar. About half of mainnet windows near height
  896k have at least one overflow slot.

- **Held loc pread live-ring fail is not recover-abort:** empty CQ / submit
  fail on an unpoisoned ring returns `Ok(true)` so loc libc-completes those
  windows. That used to be `io_uring held pread failed`, which consumed the
  once-per-1000 recover credit and aborted IBD (`ibd-confirm-lookup` at tip
  902337). Poison / leftover CQEs stay fail-closed.

- **Held loc pread errno is not session death:** per-op short/errno on a live
  io_uring ring returns `Ok(true)` so loc libc-completes that window (same
  as `txid.body`). Poison / leftover CQEs stay fail-closed.

- **IBD stamp loc by fk on InFlight TipOnly miss:** lookup can run a later
  wave before the parent is in `tx.head`, so the skeleton is empty while
  InFlight still holds the pin and write loc is already pruned. Stamp fills
  spent from `create.loc` by fk (miss is OK for same-wave). Mainnet 133433
  `ensure denserels/abs incomplete for spend edge`.

- **Esplora `POST /txs/package` 1p1c:** `MempoolHub::accept_package` commits each
  member before the next admit so a child can spend an in-package parent
  (same sequential shape as `ActiveMempool::accept_package`). Prepare-all
  left the child orphaned.

- **Coverage `integration_multinode` SIGABRT:** live `P2PNode` tests serialize
  on a process mutex so overlapping `shutdown` abort cannot smash the shared
  `rbtc-scripts` pool under llvm-cov.

- **`open_seals_unsealed_nontail_after_copied_roll`:** crash-copy skips
  ENOENT / `.tmp` so a live seal worker unlinking the OA cannot fail the
  snapshot. Live table drops before cleanup.

- **Write loc RAM:** Class A append returns loc pairs; write keeps them in
  height-tagged **thread-local** packs (no `Query` mutex) until write of the
  last height whose TipOnly had started at note (`lookup_started_hi`).
  `keep_until` is stamped once and never bumped. Fill of that write runs
  first. Later-wave InFlight identity still takes TipOnly loc. Same-batch /
  just-written abs stamp from that RAM (packed pin outs). Disconnect is polled
  on the write thread. Write does not pread `create.loc`. Missing stamp is
  `Corrupt`. `ibd: sizes` `wloc=`.

- **`create.loc` leftover stamp:** lookup reads/sums only through the highest
  fk in each 1024-create window, preads those windows as one bulk batch (held
  head-resolve session or `pread_batch`), and prefix-sums every window with
  SIMD then ovf correction (SSE2 on x86_64, NEON on aarch64). No cross-window
  loc cache.

- **`store_reorg` overnight ASan OOM:** sibling ops no-op at 16 parked
  `held_bodies` and the tiny hub is not reopened. Recycle-every-16 grew
  libFuzzer RSS to the 2048 MiB cap (~45 min into the Sunday 1h job)
  with a 48 MiB live heap.

- **Compact reconstruct merkle-checks before `Ok`:** a unique short-id (or
  `blocktxn`) fill is not a block until the txs match the compact header
  merkle (BIP152 `FinishBlock`). Empty missing → `getdata`, not
  `accept_branch`. `cmpct_wtxid_shortid_collision_held_fork_journey` is a
  pre-ground v2 48-bit collision (orphan unique-match on a held fork).
  Defense in depth: a merkle/`bad-txnmrklroot` that still reaches
  `accept_branch` is not cached `BLOCK_FAILED` (ConnectFailed wrap used to
  poison the hash; mainnet 966500/966501, 2026-09-11). True consensus
  rejects (`bad-txns-inputs-missingorspent`) still mark `BLOCK_FAILED`.

- **`p2p_timeouts.py --v2transport`:** VERSION handshake timeout needles are
  logged for every connecting peer (id order) before TCP teardown, and a
  pre-verack ping does not skip the `peer=0` line. Core's `assert_debug_log`
  uses `timeout=0`.

- **Electrum 1.4 leftover:** `blockchain.scripthash.unsubscribe` returns whether
  the connection was watching (frees the per-connection cap). `get_history`
  unconfirmed rows include `fee`; confirmed rows (including genesis height 0)
  omit it. `listunspent` mempool height is `-1` when a parent is still in the
  mempool (otherwise `0`).
- **Wallet overlay leftover:** Electrum `get_balance` / `get_mempool` skip
  hub txs already connected on the tip (`tx_fk_by_txid_tip`, not an SH
  join). `listunspent` skips a mempool create already in the confirmed UTXO
  set. IBD / `-blocksonly` (relay off, `remove_for_block` is a no-op) cannot
  double-count confirmed value. Esplora `GET /tx/:txid/status` returns
  `{confirmed: false}` for mempool-only txs; live `/outspend(s)` overlay
  mempool spends (`?asof=` still omits them). `gettxout` uses the connected
  instance: a leftover still in the hub is confirmed, not
  `confirmations: 0`; a disconnected archive row is `null`.
- **Packed P2TR scan:** `scan_packed_p2tr_outs` fails closed on an output
  value above `i64::MAX` (`Corrupt("output value too large")`), matching
  `OutputRecord::decode_at_secret`.
- **Class C `flush_dirty`:** packed dirty-epoch (`0` = clean). Snapshot stays under the `data` read lock; persist IO is unlocked; CAS `e0→0` so a racing `set` is not marked clean. Wrap of `u64::MAX` stays dirty (never publishes 0).
- **fuse8:** `decode_body` refuses fingerprint arrays shorter than `hash_of_hash` geometry. `contains` is unchanged.
- **Spender overflow:** `for_each_spender_create` stops after `spenders.count()` hops (`Corrupt` on a cycle).
- **Index seal:** `meta` / `.mphf` / SH `.idx` install is sibling tmp + `sync_all` then rename (empty truncate of the live name is not a seal).
- **`list_runs`:** catalog scan does not unlink. Residual `*.run` files are discarded with the leftover dir (open-time SH `key_len` and leftover-run **count** do not delete).
- **Mempool persist order:** admit `persist_all` writes body, then LIVE slots, then meta. A crash after a grown body and before new slots loses admits; it does not claim LIVE ranges past durable `tx.body`. Packed compact uses tmp+`sync_all`+rename, then meta only, so packed body cannot mix with old slots.
- **Worst-chunk eviction:** `evict_worst_chunk_once` uses `remove_txid_tree` so a parent-only chunk cannot leave a child without its mempool parent.
- **Same-block coinbase maturity:** a later tx in the same block that spends
  the coinbase is `coinbase immature` (Core `nHeight < coinbaseHeight + 100`).
  Assemble already maps this block’s txids (`txid_index`); parent index 0
  is the coinbase. Durable maturity still uses `create_fk == first_tx_fk`.
- **IBD `lookup_taken_hi` rewind:** merkle/witness SoftWire, Cascade,
  EngineFault, and ConsensusInvalid rewind the lookup consume high-water to
  the confirmed tip so densify can re-getdata. Previously only BadPrev did.
- **SH overflow compact / tip append:** `compact_sealed_ovf` installs L1
  before dropping L0 so `locate_head` never sees both empty. Occupancy walk
  includes compacted L1. Tip append probes sealed heads when `live_count == 0`
  but head slots are still occupied (crash mid-finish).
- **Equal-length reorg work:** `disconnect_to` truncates `chain_work_prefix` to
  `keep_height+1` so the next most-work compare is rebuilt from the new branch.
- **Header anti-DoS:** `ensure_header` runs POW / nBits / MTP when the parent is
  on the best chain (claimed POW otherwise). Pending ranking and getdata skip
  headers whose claimed nBits the hash does not meet, and fail closed on a
  pending-header hole.
- **IBD stamp/pin fail:** re-offer the rest of the wave into the **body
  queue** (lookup never reads `feed.ready` wire), `clear_all` in-flight
  identity, rewind `lookup_taken_hi` to the confirmed tip, and bump the feed
  epoch so later same-wave loadq chunks are stale (those chunks re-offer on
  drop).
- **IBD session-fault resume:** after Class C, a uring session fault on spend
  annotate or `tx.head` drain finishes annotate+drain on the write thread
  (tip `connect_at` retries `finish_post_commit`; IBD does the same in place
  when every hash is connected). Load recover after `note_lookup_ok` rebuilds
  create-fk HWM from durable Class A (`clear_all`) so retried plans are not
  stamped past an abandoned pack.
- **1p1c child-fail rollback:** rolling back a below-min-relay parent also
  evicts mempool txs that spend it (a concurrent spender in that window
  cannot stay).
- **RPC `maxfeerate`:** prevout-sum overflow is over-cap (reject), not
  fail-open. Missing prevouts still skip the cap so `accept_tx` can say
  missing-inputs.
- **P2P caps (Q-60):** AddrMan learned/`peers`/`addpeeraddress` stay at 8192
  (evict incompat, then failed last-connect, then oldest new). 4096 was
  below Core's GetAddr cache floor (`1000 / 0.23`), so
  `p2p_getaddr_caching` could not fill 1000. `--connect` / DNS inject may
  exceed when only tried addrs remain. Shutdown `merge_from` trims to
  8192 (tried first). `announced_wtx` and `from_this_peer`
  insertion-order FIFO-roll at 50k instead of `clear()`. Compact `cmpct_fills`
  decrement on reconstruct fail, getdata expire, and unregister (Accepted still
  clears the hash).
- **IBD io_uring drain stall:** `drain_all` no longer returns after 5 s with
  leftover SQEs (that freed in-flight buffers). Every TLS session waits while
  CQEs arrive; a 120 s zero-completion stall aborts explicit drain (session
  `Drop` does not abort). Write/lookup/load/scripts and tip-connect recover once
  per 1000 heights (credit only; Class C leftover waits for open repair)
  instead of a 19h warn loop. Restart with `RBITCOIN_IO=pread` if completions
  cannot complete. [`OPERATOR.md`](OPERATOR.md)
  / [`docs/io-modality.md`](docs/io-modality.md).
- **`cmpct_differential` fill vs Core extra-txn:** Core v31 latches IBD in
  `UpdateIBDStatus` (`LoadChainTip` / connect), not `setmocktime`. A fresh
  regtest genesis stays in IBD under the default 24h `-maxtipage`, so P2P
  `tx` is dropped and the fill seed panics `ours=[] core=[1]`. P2P
  `bitcoind` now gets `-maxtipage=999999999`.
- **`store_reorg` overnight ASan timeout:** equal-work siblings park in
  `held_bodies` and `try_apply_held` walks all of them. The fuzz hub is
  reopened every 16 applies so a 4-byte unit cannot run past `-timeout=30`.

### Changed

- **Journey-first tests:** `header_and_spending_boundaries` is the one connect
  pin for MTP, immature coinbase, `in < out`, subsidy+1, same-block double
  spend, and parent/child order (skinny remine twins removed). Electrum TCP
  journeys cover confirmed history `fee` omit, scripthash subscribe notify,
  subscribe cap/unsubscribe, leftover mempool, and connection/idle caps.

  pair. Body queue is in-process; confirm is lookup+load+scripts+write OS
  threads.
- **RPC / CLI honesty (Q-59 rest):** `gettxout` default `include_mempool`
  returns `null` when a live mempool tx spends the confirmed out.
  `sendrawtransaction` / `testmempoolaccept` / `submitpackage` enforce
  Core-shaped `maxfeerate` (default 0.10 BTC/kvB, `0` unlimited, `>1`
  BTC/kvB is a parameter error) and `maxburnamount` (default 0) **on RPC
  submit only** — P2P `accept_tx` is not capped. JSON-RPC array batches
  longer than `--rpcworkqueue N` (when set) are HTTP 500; unset stays
  unlimited. `getmininginfo.blockmintxfee` is `sat_btc_json` BTC/kvB.
  [`docs/rpc.md`](docs/rpc.md) / [`OPERATOR.md`](OPERATOR.md).
- **One assemble path:** `AssembleMode::Full` and `validate_block_connect` are
  gone. Confirm is optimistic assemble then `structural_validate_spends`
  (spentness, coinbase maturity, BIP68). Connect tests use
  `accept_and_connect_block`. [`docs/invariants.md`](docs/invariants.md).
- **One Class A planner:** `archive_plan_batch_from_store` is gone. IBD and
  Class A-without-tip fixtures plan with `archive_plan_batch_from_wire`;
  write fills packed ins from the wire block + spend edges.
- **Store IO probes (X-03):** SQE counts, page writes, SH page IOs, and BQ
  raw clones live on the session/table/queue that did the IO. TLS
  `test_take_*` / `TEST_FORCE_SESSION_FALSE` / crate-root `take_raw_clone_n`
  are gone.
- **Archive-prep twins (C-03):** `prepare_block_for_archive` is the one
  CPU-side Class A helper; `_new` is private; `_with_txids` deleted;
  `validate_block_structure_precomputed` is crate-private.
- **Class A fixture conversion (Q-21):** `tx_apply_to_tx` /
  `block_from_applies` live in `rbitcoin_query::testutil`. Production
  `Query` no longer converts TxApply to a dummy Block (`connect_block` /
  `commit_class_a_only` / `archive_prepared_*` gone).
- **Dated crate-complexity inventory removed:** the 2026-09 program is
  [`docs/quality.md`](docs/quality.md) Completed. Dual-path / probe
  rules live in What to protect, [`docs/invariants.md`](docs/invariants.md),
  [`CONTRIBUTING.md`](CONTRIBUTING.md) principle 11, and
  [`TESTING.md`](TESTING.md). Clippy: no workspace `allow` list; leftover
  lints are site-local with a reason
  ([`docs/code-shape.md`](docs/code-shape.md)).
- **Clippy `cognitive_complexity`:** workspace `warn` (nursery).
  Core-faithful loops and dense surface tests keep a site allow. Do not
  peel **R-10** to silence. [`docs/code-shape.md`](docs/code-shape.md).
- **RPC / CLI honesty (Q-59 slice):** `submitblock` uses the live chain hub
  on all networks (same receive path as P2P; `generate*` / `setmocktime`
  stay regtest-only). `--minrelaytxfee` / `--blockmintxfee` reject garbage
  and negatives at config parse (`0` is still no floor).
  `--permitbaremultisig` is gone; `getmempoolinfo.permitbaremultisig` is
  always `true` (Libre has no Core `IsStandard` bare-multisig gate). The
  Core-functional `bitcoind` shim still ignores `-permitbaremultisig`.
  `getnetworkhashps` is labeled dummy 2-work-per-block / elapsed (not Core
  chainwork hashrate). [`docs/rpc.md`](docs/rpc.md) / [`OPERATOR.md`](OPERATOR.md).
- **Esplora outspend includes `vin`:** `/tx/:txid/outspend/:vout` and
  `/outspends` emit the spending input index from the schema-22 spent
  slot (`PointRecord.spending_vin`). Mempool overlay uses the hub tx’s
  input index. Unspent remains `{spent:false}` with no `vin`.
  [`COMPAT.md`](COMPAT.md).
- **Leftover index layouts refuse on open:** fuse8 **v1** sealed filters, flat
  `tx.head.meta`, flat `*.idx.meta`, Shared (file) `scripthash.body`, and pack8
  **Paged** (mode 10) fail closed with a one-line wipe/rebuild message (Class A
  kept). No always-probe fuse rewrite, no flat-idx/head rename, no Shared body
  read. Shared SH read/write arms deleted.
  [`SCHEMA.md`](SCHEMA.md) / [`docs/operator/storage.md`](docs/operator/storage.md#schema-upgrade).
- **CLI and conf share one setter:** `--key[=value]` and conf `key=value` both
  run `NodeConfig::apply_kv` (conf then CLI). `CliAccum` and the field copy
  are gone. `--smoke` / `--help` / `--version` / `--conf` / `--log-level` stay
  CLI-only. `DatadirOpts` is a path field plus `path()` (no Deref). Explicit
  `--milestone 0` / `--assumevalid-height 0` / conf `milestone=0` stays 0
  (full scripts); omitted milestone still uses the network default.
- **Fuzz/differential harness is not compiled into the node:** `block_diff`
  and compact recipe/v2 encode helpers live in the `fuzz` crate. Net still
  exposes `ChainHub` accept, `try_reconstruct`, `encode_v2_contents`,
  `drain_pending_now`, and `PendingBlocks`. `cargo fmt --all` still formats
  `fuzz/` (workspace fmt-anchor tests; fuzz stays its own cargo-fuzz
  workspace so `bitcoinconsensus` is not in the product graph).
- **Suggested-order 5 dead paths:** IBD awaiting-bodies / full-Block hold gone
  (presence-only hashes; most-work stays header rewind). Leftover SH
  16-byte head codec and `ShOverflowStack` test harness deleted (wipe +
  leftover-OA refuse stay). Test-only page-RMW, `HeadRole`,
  `repair_orphan_class_c`, and 1:1 spend IO aliases gone. One
  `RBITCOIN_IO` token parse. Compact reconstructs once. Query
  `archive_filter_need_bodies` / unused pubs, unread fee-flow confirm/evict
  EMA, last-log capture beside `capture_logs`, bench-private hex, and
  retired `TableKind` variants deleted.
- **Suggested-order 4 test fixtures:** IBD Tiny+hub tests call
  `tiny_regtest_hub_labeled`. RPC / query catchup / consensus structure-rule
  leftover `temp_dir` inlines use `TempDir` / `tiny_query`. BIP34 encoding
  twins live in `bip34_tests` only (structure-rule keeps the wrong-encoding
  reject pin). Peer tests hold `PeerFollowState` and call `handle_peer_frame`;
  the 11-arg unpacking shim is gone. SH tests use store `TempDir`.
- **Tiny-regtest net hub fixture:** `tiny_regtest_hub` /
  `tiny_regtest_hub_labeled` compose Tiny query + shipped `ChainHub::new`
  with regtest params. `peer_tests` and named `tmp_hub` copies call it.
- **Shared Tiny test fixtures:** `rbitcoin_store::testutil::{TempDir, tiny_store}`
  and `rbitcoin_query::testutil::tiny_query` own unique-path drop-clean Tiny
  opens. Named `tmp_dir` / `temp_query` / `tmp_hub` copies now use them.
  Deleted Core JSON spot-check twins (`core_script_spot_*`,
  `core_tx_spot_first_valid_accepts`); `*_all_rows` remains the corpus pin.
- **`ibd: perf` / `ibd: sizes` drop leftover always-zero parent-cache slots:**
  `thru=` / `load thru=` / `bodies=` on the sizes line were the four-zero
  `parent_cache_perf_snapshot` tuple (only `plans=` is live). Slow-load INFO
  `ibd: confirm load slow` no longer prints `adopt=` / `publish=` (production
  `note_last_pin` always stored 0). Live lookup / load / scripts / write
  timers stay.
- **Head scale is open-time, not process env:** `StoreLayout::single` /
  `with_cold` are Mainnet; tests use `StoreLayout::tiny` /
  `Query::open_or_create_tiny`. `RBITCOIN_HEAD_SCALE`, cargo-test `/deps/`
  sniffing, and `HeadScale::test_with` are gone. Tx-head rebuild seal bits /
  workers and idx soft-span are the same open options (production still reads
  `RBITCOIN_TX_HEAD_REBUILD_*` / `RBITCOIN_TX_IDX_SOFT_SPAN` once at open).
  `NodeConfig` production `store_layout` is Mainnet; tests use
  `with_tiny_heads()`; `--smoke` opens Tiny heads (CI / windows / macos).
- **Store crate-root surface:** drop re-exports other crates never import
  (`AddressHead`, packed decode aliases, SH remap/slab Vec codecs, sorted-run
  catalog helpers, …). Tests use the remaining production insert/probe/decode
  paths; rustc `dead_code` then deleted the unused wrappers.
- **Visibility policy:** unused crate-root `pub` is forbidden (no out-of-tree
  library API today). `#[cfg(test)]` on production items is a smell; fuzz-only
  exports are the same smell. Owner: CONTRIBUTING principle 11.
- **Workspace crate-root surface:** drop re-exports other crates never import
  from query, consensus, mempool, net, rpc, electrum, esplora, node, and log.
  Types that appear in remaining public signatures stay `pub`. Fuzz keep-list
  on `rbitcoin_net` (ChainHub, compact v2 encode helpers, `store_reorg_*`,
  `prepare_cmpct_fuzz_*`, …). rustc `dead_code` then deleted unused wrappers
  (`ScriptsPhaseHandle` / feed-ahead, `select_most_work` / `WorkCandidate`,
  `ConfirmLoadStats`, `cmpct_missing_empty_mempool`, `handle_request`,
  `magic_for`, `max_level`, `drive_script_waves` wrapper, `NetConfig` /
  `P2PHandle` / `handle()`, `SortedHeadWriter` / idx-only open). Tests drive
  the remaining production entries (`drive_script_waves_with`,
  `confirm_bq_resolve_wave_capped`, `dispatch` / `run_rpc`, `enabled`,
  `hold_body` / `register_explore`, `SortedHead::write`/`open`). Dropped
  crate-root names are denied by ast-grep (`crate-root-dropped-pub`).
- **Workspace version 0.6.99:** in-tree toward 0.7.0.
  Published GitHub Releases remain 0.6.1; `v0.6.x` is the patch branch.
- **`ibd: perf` / `ibd: sizes` drop never-written meters:** DEBUG no longer
  prints `recon`/`wire`/`resolve`, `parent_io`, `miss_p`, `cold_idx`,
  `tip_gc`, `recent_pub`, annotate `pread=`, `spend_mix i=/skip=`,
  `pstore`, or always-zero heap `recent=` occupancy. Slow-batch INFO
  `ibd: confirm write slow` also drops `tip_gc=` (write no longer GCs
  header plans). Live lookup / load / scripts / write stage tokens stay.
  `write=` is Class A + ensure + structural + class_c + SH + spend +
  tweaks + pins + head_sub + drain_join + dequeue.

## [0.6.0] — 2026-09-08

Named published **0.6** line. **Not 1.0.** Patch branch is `v0.6.x`. Schema 20
is still bumpable (named refuse/wipe, no silent wipe). Default mainnet
`--milestone 840000` skips historical script/sig checks (`--milestone 0` is
full scripts). `--shindex` default off. BIP324 v2-only. GitHub Release: Linux
musl (operator) + Windows CRT-static PE + Darwin aarch64.

### Highlights

- **Schema 20:** sealed `tx.head` is packed BDZ2; sealed SH is BDZ3. Occupied
  schema 18/19 `tx.head` or `scripthash*` is refused (wipe those index dirs,
  keep Class A). Empty 18/19 indexes rewrite `meta` to 20.
- **RPC decode on the node:** `decoderawtransaction`, `decodescript`, and
  `validateaddress`. Verbose `getrawtransaction` / `getblock` v2 vin include
  `scriptSig`; `scriptPubKey` includes Core-style `type`.
  `getnetworkinfo.version` is `600`.
- **P2P / IBD:** Core asmap outbound diversity (`--asmap` /
  `{datadir}/ip_asn.dat`; `getpeerinfo.mapped_as`); learned book 4096 with
  last-resort eviction; handshake-then-die is a failed connect; IBD follows
  most-work (not max advertised height); unanswered getdata retried after
  10s; compact HB announce before tip-accept; IBD getdata serve reconstructs
  from Class A spans.
- **Tip-follow does not stall the reactor:** mempool accept is
  `spawn_blocking`; session never parks on mempool `inner`; FeeFilter overlay
  is atomic; tip connect runs on a dedicated `tip-accept` OS thread.
- **`--shindex` after IBD:** unsorted-shard materialize is the default (nCPU
  collect, in-place unique-sort, sealed heads kept on SIGINT). Pack workers
  auto-tune to free RAM.
- **Core functional / fuzz:** 71 unmodified v31.1 scripts `run` (14 at 0.5.0).
  Nightly differential fuzz vs Core v31.1 is continuous (Q-30: block / spend /
  fork / compact / script / BIP324).

### Added

- **RPC decode subset:** `decoderawtransaction`, `decodescript`, and
  `validateaddress` on the node (see [`docs/rpc.md`](docs/rpc.md)). Verbose
  `getrawtransaction` / `getblock` v2 vin now include `scriptSig`;
  `scriptPubKey` includes Core-style `type`. Core dialect wrap / miniscript /
  `error_locations` stay on the functional-test proxy.

### Fixed

- **Host A/B docs:** [`docs/io-modality.md`](docs/io-modality.md) no longer
  tells operators to build `rbitcoin-store-bench` (removed from the default
  graph). Head-insert A/B is musl `rbitcoin-node` plus `ibd: perf`. Mimalloc
  in [`docs/reproducible-builds.md`](docs/reproducible-builds.md) is node/cli
  only.
- **`store_reorg` extend after a heavier held fork:** `try_apply_held` may
  return `Accepted` above the next height; that is not store corruption.

### Changed

- **`cmpct_differential` encodes a structured BIP152 recipe:** extra-tx
  count, prefill mask, fill/duplicate/corrupt flags, then grind+short-ids.
  Raw consensus bytes remain one arm (`data[0] % 8 == 7`). Fill sends those
  txs before `cmpctblock`; empty missing (full reconstruct) counts as a
  comparison. Seeds and `fuzz/dict/cmpct.dict` ship with the job. Skip-rate
  is 0.5% of libFuzzer execs again (the unstructured mute-rate no longer
  applies).
- **IBD outbound diversity stays, but last-resort no longer fills the spare slot:**
  unused-netgroup preference is per dial tier; a handshake with no block
  bytes is a failed connect plus 10-minute cooldown; recently attempted
  addrs are skipped while others remain; redial asks for at least two
  peers when below target. Learned book cap is 4096, evicting
  incompatible/failed entries when full so getaddr can still grow the
  pool (DNS seeds already exceeded the old 256 cap).
- **Release process:** [`docs/releases.md`](docs/releases.md) (via
  [`AGENTS.md`](AGENTS.md)) owns tag / `vX.Y.x` / `.99` bump. Ship PRs
  write CHANGELOG `### Highlights`; `./scripts/release-notes.sh` is the
  GitHub Release text. `release-extra` runs Core functional on ship PRs.
- **Confirm/net rejects are typed at the sender:** IBD matches
  `ConfirmRejectClass` (not English). Side blocks, unknown parents, mutated
  compact bodies, and duplicate mempool txs keep the same log/RPC strings.
  `io_uring` not available logs as `io_uring unavailable` (no `corrupt record:`
  prefix).
- **One-shot confirm load is stamp then pin:** `confirm_wire_load_phase`
  is `confirm_wire_lookup_stamp` + `confirm_wire_load_from_plan` (same
  as IBD after BQ TipOnly). Script jobs carry `ScriptVerifyFlags`.
  CLI flags and IBD cadence unchanged.
- **Mempool admit/evict helpers:** conflict scan is shared by prepare and the
  write-lock re-check; eviction is one worst-chunk loop; P2P staged admit
  is `admit_staged`. Policy strings and persist order unchanged.
- **Query SH write-behind is `ShWriteBehind`:** same mutexes and condvar as
  before (confirm enqueue vs Electrum join stay separate). `IndexMode`
  names the archive-spend and SH-enqueue products. Body-txid head probe is
  `TxTable::probe_body_match_fk`.
- **ChainHub holds side bodies in one `HeldBodies` map:** first-seen seq
  lives next to the body (one `RwLock`, cap 320 FIFO). Invalidated hashes,
  header-only tips, and mining knobs are named types. RPC/P2P façades
  unchanged.
- **IBD confirm-event drain is `apply_confirm_events`:** the main loop still
  drains before assign and after `offer_confirm_ready` (plus the stall tick).
  Headers apply is named stages; a repeated header window does not grow the
  header table. Confirm reject no longer clones unused wire.
- **Workspace version 0.5.99:** in-tree toward 0.6.0. Published GitHub
  Releases remain 0.5.1; 0.5.2 is the 0.5.1 maintenance branch.
- **`NodeConfig` is composed option groups:** `DatadirOpts` / `ListenOpts` /
  `MempoolOpts` / `RpcOpts`. CLI flags and `apply_kv` keys unchanged.
  `config.datadir` still `Deref`s to the process datadir `PathBuf`.
- **P2P inbound dispatch and session `select!` arms are named functions:**
  `handle_peer_frame` calls `on_ping` / `serve_getdata` / `on_cmpctblock` / …
  Session stages are `on_heartbeat` / `on_tip_event` / `run_writer_task`.
  `LivePeer::peer_hub()` is the `PeerHub` accessor (`hub` in `peer.rs` is
  `ChainHub`).
- **RPC handlers live in domain modules:** `methods/{chain,net,mempool,mine}.rs`.
  `METHOD_LIST` and `dispatch_inner` stay in `methods/mod.rs`.
- **Electrum session is `ElectrumConn`:** `dispatch_pinned` takes one
  session bag. Tests live in `server_tests.rs`.
- **RPC `help` / `getrpcinfo.methods` list every dispatched method**,
  including `generate`, `mockscheduler`, `addpeeraddress`, and
  `getnodeaddresses`. Electrum genesis hex and Esplora WS txid / tip `id`
  use `display_hash_hex`.
- **Node start catch-up is a `CatchUp` enum:** not four independent bools.
  Indexes, IBD, and Electrum/Esplora start are named phases. Electrum and
  Esplora share one hub-tip broadcast bridge.
- **P2P follow session is `PeerFollowState`:** `handle_peer_frame` takes one
  session bag instead of twelve mut maps. Compact `sendcmpct` preference is
  `PendingSendCmpct::{None, Lb, Hb}` (`AtomicU8` payload unchanged). Tx and
  wtxid GetData share `serve_mempool_getdata`.
- **Esplora asof/live scripthash reads share `sh_at_view`:** utxo,
  chain page, and combined txs no longer copy the pin fork.
- **Electrum asof/live scripthash reads share `sh_at_view`:** history,
  balance, and listunspent no longer copy a 4-way pin fork.
- **CLI / conf share `NodeConfig::apply_kv`:** argv still has its own
  flag match and help text; conf `key=value` goes through one setter.
  Parsed flags live in `CliAccum` instead of ~40 `mut` locals.
- **Display-order 32-byte hash hex** lives in `rbitcoin-primitives`
  (`display_hash_hex` / `parse_display_hash32`). RPC, Electrum, and Esplora
  call that pair instead of each reversing then encoding.
- **Code shape:** [`docs/code-shape.md`](docs/code-shape.md) owns control
  flow, naming, and composition (CONTRIBUTING principle 10).
  [`docs/quality.md`](docs/quality.md) **Q-61** named extracts landed
  (Completed); residual god-file peels are **R-10**.
- **Release builds skip store/query IO spies:** `tx_full_gets` /
  `body_ok_reads` increment only under `debug_assertions`, not on the
  operator hot path.
- **Tip-hole getdata races four peers immediately:** `IMMEDIATE` already
  equalled `MAX`, so the 5s third-peer delay never ran.
- **getheaders stale hashstop uses `is_block_archived`:** presence is the
  Class A `header_txs` check IBD already uses, not a full archive reconstruct.

### Fixed

- **Fuzz harness: `cmpct_differential` compiles, kernel always sets P2SH, store_reorg does not require the submitted sibling to be tip:** `BlockOracle` was used without import. `script_kernel_differential` passed `VERIFY_WITNESS` without `VERIFY_P2SH`, which `libbitcoinconsensus` asserts. `store_reorg` treated `Accepted` as “this hash is tip” after `try_apply_held` connected a heavier held/archive path.
- **`getpeerinfo` omits a completed peer after TCP FIN even with unread bytes:**
  `peek==0` missed the far-side close while the session was still draining
  (`mempool_reorg` `disconnect_nodes` 5s). Linux uses `POLLRDHUP`.
- **Held consensus-invalid children are not retried on the next sibling:**
  `try_apply_held` skipped `invalidateblock` hashes but not a missing-prevout
  child that failed mid-branch. That child stayed in `held_bodies` and the
  next equal-work `accept_received_block` re-applied it (`side reject` on
  `block_fork_differential`). Failed branch tips are marked invalid and
  dropped; `accept_branch` refuses invalidated hashes. Fork-diff `setup_side`
  parks the sibling without applying held work.
- **Catch-up child-before-parent bodies connect after the parent:** a
  child whose parent header was already stored is `gap above tip`, not
  `unknown parent`, so it was dropped. `asked_blocks` also kept the hash
  after receive, so drain would not re-ask. Hold that body like an
  unknown parent, apply held children when the parent connects, and
  forget `asked_blocks` on successful accept or hold, not on consensus
  reject (`feature_bip68_sequence` activateCSV `sync_blocks` 60s;
  `feature_csv_activation` BIP113 must not re-getdata a rejected body).

- **Reorg-n differential parks tip on stem after reject:** `compare_fork_n_one`
  left the hub on the side chain when the child was rejected, so the next
  input could fail harness `side extend`. Reject paths now rewind + precious
  the stem; side extend prefers `accept_branch`.

- **Mempool accept no longer panics on overflowing output sums:** fuzzer
  txs can have `u64` output totals that wrap `.sum()` in debug. Checked add
  returns `bad-txns-txouttotal-toolarge`.

- **Mempool/script-verify fuzz skips Core `mempool-script-verify-flag-failed`:**
  v31.1 `PolicyScriptChecks` always runs STANDARD flags and uses that
  prefix (not `non-mandatory-script-verify-flag-failed`). CLEANSTACK extra
  items on OP_TRUE/SHA1 spends were reported as consensus splits.

- **Mempool/script-verify fuzz `testmempoolaccept` uses `maxfeerate=0`:**
  Core v31 treats `0` as accept-any fee rate. Values above 1 BTC/kvB are
  rejected as RPC parameters; `10000` made every oracle call `RpcError` and
  muted both targets (zero comparisons). Default 0.10 remains skipped as
  `max feerate exceeded` when the arg is omitted.

- **Tip-follow `getdata` that a peer never answers is retried:** inflight
  hashes sat in `requested` / `asked_blocks` with no timeout, so a serve-cap
  skip (or compact miss) stalled catch-up for the rest of the session.
  `rpc_createmultisig` `generate(149)` then 3-node `sync_blocks` 60s could
  leave node0's tip off node1/node2. After 10s without a body, those hashes
  are forgotten and the header path is asked again.

### Added

- **Core functional `run` 68 → 71:** unmodified `p2p_v2_misbehaving`
  (EARLY_KEY_RESPONSE holds ellswift until v1-prefix mismatch, V2 handshake
  timeout, garbage-terminator / decrypt logs), `p2p_addrv2_relay`
  (post-verack `sendaddrv2` disconnect, addrv2 relay, oversized 1010), and
  `p2p_leak_tx` (`getpeerinfo.last_inv_sequence` / `inv_to_send`, batched
  `notfound`, serve an announced tx from the tip block).

- **IBD `getdata` serve reconstructs from Class A spans:** contiguous
  `header_txs` loads `txout.body` + `seqsigwit.body` as libc sequential preads
  (not per-tx `get_tx_full`), off the session reactor. Host probe:
  `scripts/ibd-serve-bench.py`.

- **Core functional `run` 67 → 68:** unmodified `p2p_addr_selfannouncement`
  (`-externalip` in `getnetworkinfo.localaddresses`, first addr message is
  the self-announce, mocktime re-announce). `IsInitialBlockDownload` latches
  false after the first leave (Core `m_cached_finished_ibd`).

- **Core functional `run` 66 → 67:** unmodified `p2p_leak` (no pre-verack
  pong, VERSION `addrFrom` 0.0.0.0:0, sendaddrv2/wtxidrelay only for
  nVersion ≥70016, obsolete version 31799 disconnect).

- **Core functional `run` 65 → 66:** unmodified `p2p_timeouts` (mocktime
  VERSION/VERACK timeout, `-peertimeout=3`, ping-before-handshake logs).

- **Core functional `run` 62 → 65:** unmodified `p2p_ibd_txrelay` (IBD
  MAX_MONEY feefilter, no tx getdata/accept), `p2p_fingerprint` (month-old
  stale serve withhold), and `p2p_mutated_blocks` (`getpeerinfo.inflight`
  plus merkle-mutated / missing-parent disconnect).

- **Tip-follow compact relay matches Core `NewPoWValidBlock`:** a
  reconstructed or received body whose header has valid PoW and extends
  the current tip is announced as `cmpctblock` to other high-bandwidth
  peers **before** `tip-accept` connect. Invalid body still keeps the
  session. `tip: accept` now names `lookup=` / `struct=` / `drain=` /
  `mp_strip=` / `other=` so the connect wall is not a silent remainder.

- **Q-30 height-1 differential fuzz vs Core v31.1:** nightly
  `block_differential` mutates a regtest height-1 block, runs in-process
  `ChainHub::accept_received_block`, and `submitblock`s the same bytes to
  official `bitcoind` (downloaded tarball, SHA256 in
  `scripts/core-functional/inventory.toml`). Compare accept vs reject only.
  Default `cargo test` does not fetch Core. Not a required PR check.

- **Q-30 mature-pad spend differential:** nightly `block_spend_differential`
  mines a byte-identical 100-block empty pad, then compares height-101
  blocks that spend the mature height-1 `OP_TRUE` coinbase. Same oracle and
  verdict-only contract. Default-suite pins use a 3-block pad for rewind
  keep-height only. Q-30 stays Open (BIP324 / P2P still later).

- **Q-30 2-block fork differential:** nightly `block_fork_differential`
  holds an equal-work sibling of a pad+1 stem, then compares the heavier
  child (reorg). Same v31.1 `bitcoind` oracle and verdict-only contract.
  Q-30 stays Open (BIP324 / compact P2P still later).

- **Q-30 BIP324 `v2_contents` ASan:** nightly libFuzzer feeds post-decrypt
  v2 application contents through `parse_v2_contents` + `try_decode`
  (`--sanitizer address`, no `bitcoind`). Q-30 stays Open.

- **Q-30 BIP324 session vs live Core v2 peer:** nightly `v2_session`
  completes VERSION/VERACK with official v31.1 `bitcoind` (`-listen=1`
  `-v2transport=1`), then encrypts fuzzed application contents on that
  session (`V2PlainSession`). Finding = our crash / ASan / failed
  handshake; Core dropping TCP on garbage is expected. Not a
  `submitblock` accept/reject compare. Q-30 stays Open.

- **Q-30 compact reconstruct vs live Core:** nightly `cmpct_differential`
  sends `sendcmpct` then a fuzzed BIP152 `cmpctblock` and compares
  empty-mempool `try_reconstruct` missing indexes to Core `getblocktxn`.
  Malformed compact that Core drops is skip. Not accept/reject; not a
  two-node reorg. Q-30 stays Open.

- **Q-30 script-mutating vs Core `submitblock`:** nightly `script_differential`
  spends the mature pad `OP_TRUE` coinbase into a fuzzer-owned scriptPubKey,
  then spends that output in the same block so the interpreter runs the
  bytes. Accept vs reject only. JSON corpora stay static. Q-30 stays Open
  (two-node compact reorg later).

- **Q-30 compact reorg via `drain_pending` vs Core:** nightly
  `cmpct_reorg_differential` mines the same pad+stem fork as
  `block_fork_differential`, but the hub inserts child then parent into
  pending and drains once (014/020). Core `submitblock`s parent then child.
  Accept vs reject of C / final tip only. **Q-30 Completed.**

### Fixed

- **Mempool/script-verify diffs skip Core standardness:** `scriptpubkey`,
  `nonstandard`, and non-mandatory script flags join fee/dust/RBF as
  COMPAT skip (not a consensus finding). RPC-only fuzz `bitcoind` uses
  `-acceptnonstdtxn=1` so OP_TRUE pad spends compare consensus. Skip-heavy
  jobs (`cmpct_differential`, mempool, script-verify) require ≥1
  comparison when runs ≥1000, not 10.

- **Weekly ~1h fuzz + compounding corpus cache:** `fuzz.yml` runs Sunday
  07:17 UTC with `-max_total_time=3600` (nightly stays 600s). Per-job
  corpus cache restore/save and crasher artifacts. New target jobs
  (N-reorg, CSV, mempool, script-verify, addrv2, inv/getdata, Electrum
  JSON). **Operator must push this workflow** (GitHub App cannot).

- **Q-31 fuzz seeds:** tiny existing `signet_block_*.bin` and
  `mainnet_block_290329.bin` merge into `block_wire` / `block_differential`
  corpora (copy-if-absent, remine onto regtest). Electrum hermetic packs
  still Open.

- **ASan parser jobs:** `addrv2_wire`, `inv_getdata_wire` (`parse_v2_regtest_named`),
  and `electrum_json` (`parse_electrum_request_line`). Junk must not panic.
  Nightly jobs wait on operator-pushed `fuzz.yml`.

- **Interpreter-only differential:** `verify_tx_scripts_detached` vs Core
  `testmempoolaccept` of the parent+spend package. No `submitblock` / remine
  per exec. Policy skips same as the mempool oracle.

- **Mempool differential vs Core `testmempoolaccept`:** same raw spend,
  `MempoolHub::test_accept` vs Core. **Consensus-class only** — Libre
  policy (dust, min-relay, RBF, cluster) is skip, not a finding (COMPAT).

- **N-block reorg and BIP68 CSV-age differentials:** `compare_fork_n_one`
  (side chain length 3 vs a 1-block stem) and `compare_csv_age_one`
  (version-2 spend of a mature coin with relative-height `nSequence`)
  vs Core `submitblock`. Nightly jobs land when the operator pushes
  `fuzz.yml`.

- **Differential fuzz mutates consensus fields:** leftover fuzzer bytes
  overlay extra-tx `nVersion` / `nLockTime` / `nSequence` / scriptSig /
  witness / taproot annex and same-block order. `script_differential`
  reads a version+witness prefix (`0x80`); a bare `OP_TRUE` seed is
  unchanged.

- **Nightly fuzz corpus compounds:** `fuzz-run.sh` merges committed seeds
  into an existing corpus (does not overwrite grown inputs), prints and
  passes libFuzzer `-seed`, copies `fuzz/artifacts` into `fuzz/crashers`
  on failure, and fails Core-oracle jobs whose skip-rate is mute
  (`Done N runs` with N≥1000 and fewer than 10 comparisons; skip-heavy
  cmpct/mempool/script-verify jobs need ≥1).

- **Inbound `tx` log is TRACE:** default INFO stays `ibd: progress`
  (Q-36). `p2p_ibd_txrelay.py` still matches `received: tx` because
  TestNode passes `-loglevel=trace`.

- **Nightly fork/cmpct-reorg Core rewind:** `reconsiderblock(side)` resets
  **descendant** fail flags, so the first unique child becomes tip again and
  the next child is equal-work `inconclusive` (`core not at pad tip`). Do not
  invalidate the side. After each child, `invalidateblock(child)` then
  `preciousblock(stem)`. Side stays a valid parked sibling.

- **Nightly Core-oracle uniquify extra txs and `reconsiderblock`:** corpus
  `tx[1]` still reused one spend txid after coinbase extraNonce, so BIP30
  filled a 1024-slot OA page (spend probe-exhaust). Every extra tx gets an
  output-script suffix. `invalidateblock` is sticky: unique fork/cmpct-reorg
  children then hit `bad-prevblk` (`core not at pad tip`). Stem/side restore
  `reconsiderblock`s before `submitblock`. Core-oracle jobs drop
  `RBITCOIN_TX_HEAD_BITS=21` and use tiny 16-bit `tx.head`.

- **Nightly Core-oracle coinbase extraNonce and RPC keep-alive:** same-height
  harness coinbases reused one txid, so rewind+reaccept BIP30-filled one
  1024-slot OA page (`block_spend` / `block_fork` probe-exhaust / `side
  reject`). Candidates stamp a BIP34 extraNonce (scriptSig ≤100, else first
  output). Core JSON-RPC uses one TCP connection (`Connection: keep-alive`)
  so rewind after ~15k height-1 accepts does not burn ephemeral ports.

- **Nightly Core-oracle rewind and default-spend uniqueness:** Core keeps
  every `submitblock` body; `invalidateblock` of the tip can activate
  another sibling at the **same** height, so rewind progress is a hash
  change (no 128-step cap; same-hash is stuck). Default missing-tx[1]
  spend appends a unique `OP_TRUE` script suffix so BIP30 does not fill
  one 1024-slot OA probe chain (`mix_txid` is SHA256(secret‖txid) and
  already spreads distinct txids). Core-oracle jobs use
  `RBITCOIN_TX_HEAD_BITS=21`.

- **Nightly fork/cmpct-reorg/spend differential harness:** Core
  `submitblock` of an equal-work sibling returns `inconclusive` (parked,
  not tip). Side-submit treated that as fatal (`side submit` on the first
  corpus item). Core-oracle jobs keep tiny **header** heads and set
  `RBITCOIN_TX_HEAD_BITS=20` so rewind loops do not fill 16-bit `tx.head`
  OA (probe-exhaust stays fail-closed).

- **Tip-follow FeeFilter no longer panics on the reactor:** session handshake
  called `min_relay_sat_kvb()`, which took a blocking `inner` read after
  #320's `assert_not_reactor`. The overlay is an atomic; `rebroadcast_unbroadcast`
  uses `try_contains` instead of blocking `contains`.

- **Tip-follow reactor never parks on mempool `inner`:** INV/getdata/compact
  use `try_read` (busy write skips that item). Accept commit, orphan
  promote, package, and reorg strip no longer hold `inner` write across
  Query or script verify. Compact fill clones matching bodies only, not
  the live set. Dropping a `tip-accept` join detaches instead of
  condvar-waiting on the worker. Esplora WS announce and mempool HTTP
  enter `BlockingRegion` on `spawn_blocking` (same assert as P2P).

- **Leftover hop-dump is not cleared by the next head-resolve batch:**
  `clear_leftover_miss` wiped `diag=1` at the start of every TipOnly
  resolve. Parallel `cargo test` failed `leftover_miss_dumps_probe_diag`;
  the operator reject line could also lose the dump. Miss classification
  is still per-batch.

- **Mempool accept does not run on a tokio worker:** P2P `tx` and Esplora
  `POST /tx` used `accept_tx` on the session/axum thread, holding
  `inner` write across store UTXO lookups. All workers parked; timers and
  P2P died. Accept is `spawn_blocking` (`BlockingRegion`); prepare uses a
  graph **read** lock. The node runtime caps blocking threads at nCPU
  (min 4).

- **IBD tip is most-work, not max advertised height:** a higher-height
  less-work fork (or bogus `version.start_height`) is `register_explore`
  only and does not raise the work-path horizon. Empty `headers` at a
  drained most-work path is EOF even if `max_peer_height` is hundreds
  ahead — restart-at-tip no longer chases that height.

- **IBD empty-headers lag no longer reseeds a live work path:** `getheaders`
  empty while peers advertise ahead still re-asks, but
  `seed_work_path_from_store` (full header-graph walk) runs only when
  `ordered` is empty. Latter mainnet IBD was walking ~1M headers every ~2s
  (0.5–1.2s each) while already holding 12k–64k ordered hashes. The matching
  WARN is `trace` unless the path is empty.

### Changed

- **IBD `getdata` span IO:** `txout.body` and `seqsigwit.body` span preads run
  in parallel (SSD one volume, or `--datadir-cold` split). BIP324
  `write_v2_contents` takes owned bytes (no extra `to_vec` on the serve writer).

- **Historical `getdata` serve meters on `tip: perf`:** per-block DEBUG
  `p2p: serve` is gone. The 5s line adds
  `serve n= bytes= ntx= avg_us= max_us=` (reconstruct+encode; not BIP324 send).

- **Tip-follow accept/relay CPU:** the 50 ms session INV tick no longer
  walks every live wtxid/`accept_at` once any tx is 30 s old. Age-INV is an
  append-only due log plus a per-peer cursor (inbound 30 s gate and
  `clock_due` / unbroadcast unchanged). Accept caches tip MTP until the
  header fk changes; `get_coin` skips create MTP unless a BIP68 time lock
  is present and skips `block_tx_fks` when the create's input-0 record
  exists; `index_txid` hashes prepare prevouts instead of re-Querying.
  Expiry skips the live walk while nothing can be old enough.

- **IBD main loop cadences housekeeping off the event path:** getdata
  assign (≤50 ms, immediate if inflight empty), main-loop `getheaders`
  locator walks (≤500 ms, empty path immediate), peer stall/relative-slow
  (≤1 s), and work-path hygiene (≤1 s) no longer run after every peer
  frame. Drain and confirm-offer stay event-driven. Full 2000-header
  continuation still fires from the Headers event. Cuts CPU/IO that was
  competing with confirm (64 k densify scans and `locator_hashes`
  header-table walks at event rate).

- **Tip connect runs on a dedicated `tip-accept` OS thread:** P2P reconstruct
  and RPC generate/submitblock no longer take `connect_lock` or run
  `confirm_wire_run_preverified` on a tokio worker. The peer awaits a oneshot;
  scripts still steal on `rbtc-scripts-*`. Not the IBD body-queue pipeline.

- **Electrum `blockchain.tweaks.subscribe`:** pre-taproot empty heights go out
  as **one notify** with ≤1024 keys (Cake last-key progress), not one line per
  height. Cake `historicalMode=false` (param `[2]`) **cut-through**: omit
  confirmed-spent P2TR outs (and txs with none left). Spentness is one
  `spent.idx` batch plus one spent-body walk per create, not a serial
  idx+body per eligible tx. `true` keeps spent outs
  for restore. Probe `[0,1,false]` is still `{"0": {}}`. `{"message":"done"}`
  ends a **chunk** (60s wall at a wave boundary, or the requested `count` if
  sooner) so Cake resubscribes; it is not “`count` through tip”.

### Added

- **Hornet block-validation matrix:** happy-path and boundary pins for every
  Hornet `spec.h` / spec.html rule (H01–S09), in the existing structure /
  header / connect suites (stripped-size 1 MB, per-tx oversize, duplicate
  inputs, null prevouts). Map: [`docs/peer-clients.md`](docs/peer-clients.md).
  Selector: `./scripts/test-hornet-rules.sh`.

- **Unsorted-shard SH materialize is the default:** tip finalize does one Class A
  `txout` pass into unsorted `scripthash.unsorted/NN` (nCPU collect, 1 MiB
  per-shard buffers, offset-ordered pwrite, 64 MiB fallocate extents), then
  unique-sorts each file **in place** and seals `head/NN` (~2 GiB per pack
  worker). Catalog k-way merge and Class A catalog recollect/spill are
  removed (`RBITCOIN_SH_RECOLLECT_WORKERS` / `RBITCOIN_SH_RECOLLECT_SPILL_BYTES`
  deleted). Leftover `scripthash.runs` are discarded at tip (never rematerialized).
  Collect workers are always nCPU. Class A collect body IO is libc `pread`
  (16 MiB spans), not TLS uring. SIGINT keeps sealed shards; missing `DONE`
  restarts collect.

- **Unsorted SH recs store the 16-byte head prefix:** each file rec is 24 B
  (`prefix16` + `create_fk`), matching the sealed head. `DONE` magic is
  `SHUNSRT3` and records the inclusive Class A create_fk scanned. Leftover
  `SHUNSRT2` / `SHUNSRT1` files restart collect. If Class A grows after `DONE`
  with no sealed shards, collect appends the tail into the unsorted files;
  if any `head/NN` is already sealed, pack finishes then Direct Class A tail
  backfill fills the gap (write-behind no-ops until Tip).

- **SH collect body IO is libc pread:** nCPU workers read coalesced 16 MiB
  `txout.body` spans with blocking `pread`. The TLS uring 5 s wait is a
  lost-CQE fence for 4 KiB lookup/g-page machines — not this path. Avoids
  `undrained pending=1` when n workers share the disk.

- **Peer full-node notes:** [`docs/peer-clients.md`](docs/peer-clients.md)
  compares Hornet Node and satd (tests and ideas to consider later, and
  explicit non-copies). Not a quality.md Open list.

- **Write `other=` classification:** `ibd: perf` names `pins=take+map`
  (plan Arc copies + create-pin FkMap) and `head_sub=` (tx.head drain
  submit). They join the write inventory so `other=` is the leftover
  residual. [`crates/rbitcoin-net/src/ibd/perf_log.rs`](crates/rbitcoin-net/src/ibd/perf_log.rs).

- **Structural lint / CRAP / Miri:** required `ast-grep` scan for discarded
  `tokio::spawn`, `mem::forget`/`Box::leak`, and dropped `thread::spawn`;
  `coverage.sh` prints a cargo-crap summary after the ≥90% LCOV gate (no
  CRAP-30 fail); nightly Miri on `rbitcoin-primitives` only. Further work
  is **Q-54–Q-56** in [`docs/quality.md`](docs/quality.md);
  how to run is [`TESTING.md`](TESTING.md).

- **Confirmed-tx chain view:** Electrum/Esplora responses for confirmed
  txs are built at one published tip and stamp that tip for the client
  (`X-Bitcoin-Chain-Tip` on Esplora; JSON-RPC `chain_tip` on Electrum).
  Same-height reorgs invalidate the SH join cache and change Electrum
  status (block hash in the preimage). Yuval raised the A-B-A hole;
  shape from [mempool#6584](https://github.com/mempool/mempool/issues/6584)
  and [electrum-protocol#2](https://github.com/spesmilo/electrum-protocol/pull/2).
  [`COMPAT.md`](COMPAT.md), [`docs/concurrency.md`](docs/concurrency.md).

- **As-of ancestor snapshot:** `?asof=<blockhash>` (Esplora) and a trailing
  Electrum `asof:<blockhash>` string on `get_balance` / `listunspent` /
  `get_history` / `transaction.get` / `transaction.get_merkle` return
  confirmed data as of a still-live best-chain block (scripthash reads
  are also capped at visible SH). Thanks again to Yuval — this is the
  buried-height half of binding confirmations to a chain. Stamp is the
  asof hash; unknown/disconnected → 404 / `asof not on chain`. The
  `asof:` prefix cannot be a later official hash/string arg. Clients
  negotiate protocol `1.4.2-asof` (`server.features.asof_protocol`);
  Electrum `protocol_max` stays dotted-int `1.4.2`.

- **Road to 1.0:** [`docs/road-to-1.0.md`](docs/road-to-1.0.md) owns 1.0
  product gates (claimed Core functional, Core-parity fuzz, selected
  crates.io libraries, SH/RSS, eclipse/DoS, fee validation, schema freeze).
  [`docs/quality.md`](docs/quality.md) stays the living Open backlog.

### Changed

- **Electrum thin tweaks serve:** indexed `blockchain.tweaks.subscribe`
  joins packed eligible create_fks with one `txid.body` range pread and
  a sequential idx walk, batches consecutive `sp_tweaks` heights (one
  idx + one body pread per segment), loads the JSON-RPC first height in
  the same Class A `txout` span as the first notifies, overlaps the next
  wave's load with the previous TCP flush, and skips zero-fill on the
  span pread. Default wave cap is **16384** eligible txs (128 heights
  unchanged). No `sp_tweaks` schema change.

- **Parallel `tx.head` wipe-rebuild:** ranges seal concurrently,
  min(CPUs, free RAM / **1 GiB**, range count). Distinct from SH
  materialize (1.5 GiB/worker). `RBITCOIN_TX_HEAD_REBUILD_WORKERS`
  overrides (`1` = serial).

- **`tx.head` seal uses less RAM:** uniqueness is an in-place sort (no
  per-key `HashMap<Vec>`), BDZ peel is XOR-degree with reused scratch
  (no CSR+edge list), fuse builds from the unique key vec, packed BDZ2
  streams `g[]` in 4 KiB pages. Wipe-rebuild default range is **2²⁵**
  keys (`RBITCOIN_TX_HEAD_REBUILD_SEAL_BITS=26` still available). Same
  on-disk BDZ2. Live IBD roll-seal uses the same path.

- **`header.head` open-grow is sibling then rename:** undersized single-gen
  rewrite writes `header.head.grow`, fsyncs, then rename over the live file
  (`.mlt` kept). Crash during rewrite leaves the previous OA. A target-sized
  empty gen0 with a non-empty `header.body` / `.mlt` is Layout refuse
  (wipe `header.head`, `header.head.mlt`, `header.body`).
  [`SCHEMA.md`](SCHEMA.md), [`docs/concurrency.md`](docs/concurrency.md).

- **Tip-follow catch-up getdata matches serve cap:** connecting headers
  asked the whole path while a peer reconstructs at most 16 bodies.
  Extra hashes stayed in `requested` and were never re-asked
  (`sync_blocks` 60s overnight: `feature_minchainwork`,
  `rpc_createmultisig`, `feature_bip68_sequence`, …). First ask and
  drain continuation use `MAX_SERVE_BLOCKS`. Accepting a `CmpctBlock`
  (node-to-node `MSG_CMPCT_BLOCK` getdata) also drops the hash from
  `requested` so the next window can be asked. Writer saturating-subs
  `serve_inflight` so unpaired compact tip announce cannot wrap to
  `usize::MAX`. Announce does not occupy reconstruct slots (a burst of
  16 would skip later getdata). Coinbase-only compact fills from
  prefilled txs without a mempool.

- **Nightly Miri installs nightly:** `miri.yml` asked the CodeQL-pinned
  1.95.0 `dtolnay/rust-toolchain` snapshot for `components: miri` (that
  action has no `toolchain` input). First scheduled run died in 9s.
  Nightly + miri is a `rustup` step; product rustc stays 1.95.

- **IBD exits to tip follow at the peer horizon:** leftover off-path
  `getdata` is dropped so catch-up can complete; if peers then advertise
  a higher tip (`lag > 2`), `headers_done` unlatches and `getheaders`
  resumes. Near-tip (`lag ≤ 2`) still does not re-fan.

- **In-flight drop after last load batch of a wave:** lookup snapshots
  `drain_and_fence_hi` before TipOnly and passes it on the last load
  batch. After that batch's in-flight read, load drops map rows with
  pack height below the snapshot (equality keeps). Not Class C tip;
  `class_a_hi` is not a drop gate. Stamp walks the load-thread `InFlight`
  map then skeleton (IBD); leftover TipOnly for plan=None / S0.
  [`docs/invariants.md`](docs/invariants.md),
  [`docs/concurrency.md`](docs/concurrency.md).

- **In-flight is a load-thread map:** one `txid → fk` / `fk → CreatePin`
  HashMap with a height index (not `InFlightLog` layer snapshots). Insert
  after stamp so the current pack is invisible to that stamp. Disconnect
  `drop_from_height` on pack height.

- **Load-batch parent skeleton:** lookup TipOnly-fills `BatchParentIds`
  (fk + body/spent ranges + per-chunk need-vouts) onto each `LoadBatch`.
  Load binds same-batch → in-flight → skeleton → `Corrupt`. Published
  `live_union` / `PublishedIds` are gone. plan=None / S0 still leftover
  TipOnly. Lookup `wave=… spent=` is `tx_spent_range_batch` for those hits.

- **Confirm Class A kind per batch:** a load/write batch is all need-body
  (`plan=Some`) or all already-bodied (`plan=None`). Lookup splits loadq
  at `header_txs.has_body`; write drain stops on plan polarity. Mixed
  stamp is `Corrupt("invariant: confirm batch mixed archived")`. Write
  vs tip is all-old (`Ok([])`), all-new (fill zip), or
  `Corrupt("invariant: write batch spans tip")` — no prefix strip.
  [`docs/invariants.md`](docs/invariants.md),
  [`docs/concurrency.md`](docs/concurrency.md).

- **Pin `merge_outs` no-op Arc:** empty / already-covered `checked`+`live`
  keep the outs Arc (assemble sticky `ptr_eq`). RCU compose borrows `live`
  instead of cloning script bytes on every retry.

- **IBD Class A ins at write:** `confirm_wire_lookup_stamp` plans from
  wire (`archive_plan_batch_from_wire`) without `TxApply`. Packed ins stay
  empty; SpendEdges + CreatePin remain. Write encodes ins from `Arc<Block>`
  + those edges. CreatePin outs stay stamp-time for in-flight.

- **Retire `docs/algo-review.md`:** remaining worth-fixing items are
  **Q-57–Q-60** in [`docs/quality.md`](docs/quality.md) (store publish/flush,
  mempool persist/eviction, RPC/CLI honesty, P2P caps). Inventory, gotchas,
  and micro-opts are not a second backlog.

- **`load_thr stamp=` nest:** `ibd: perf` prints
  `stamp=Nms(pack=Xms head=Yms)`. `head=` is leftover TipOnly
  (`prep_head_fk_ns`). After a lookup wave publishes a parent, load
  stamp leftover for that parent is 0 — pack stays on load.

- **Held tx.head `.rel` pread:** after fail-closed `begin_batch` (`f07415b5`),
  a poisoned leftover ring made `pread_batch_on_ctx` return false and
  `read_rels_batch` opened a second TLS uring — nested panic on
  `ibd-confirm-lookup`. Held failure is now `Corrupt`; `pread_batch` only
  when `IoCtx` has no session.

- **Algo-review S-H1:** HashHead / ScriptHashHead no longer rewrite occupied
  tables while serving. Mainnet `header.head` creates at 2²² slots (~96 MiB
  sparse). Overflow rolls `header.head.gN`. Undersized single-gen files
  rewrite on open. Ingest SH seals at 0.80. `ShardedHashHead`,
  `HeadRole::ScriptHash`, and `rehash_gate` are deleted. Leftover 256-way
  `header.head/` is Layout refuse.
  ([#248](https://github.com/reardencode/rbitcoin/pull/248)).

- **Algo-review P7/P8/P10/P16:** leftover TipOnly fence snapshot is
  `Arc` (COW on extend). Densify assign resumes after the BQ-ready
  prefix. BIP324 v2 decode is command+payload (no sha256d checksum, no
  v1 reframe). Fence-tip BIP113 MTP is an 11-slot ring.
  ([#245](https://github.com/reardencode/rbitcoin/pull/245)).

- **Algo-review P1–P3:** BIP339 wtxid inv is a `TxGraph` map (no mempool
  scan under the lock). Best-chain cumulative work is a RAM prefix
  (~32 B × tip), not a genesis walk per unrequested body / `chainwork`.
  Mempool `worst_chunk` is an ordered cluster-rate index.
  ([#244](https://github.com/reardencode/rbitcoin/pull/244)).

- **BQ assign-stop 1 GiB:** `RBITCOIN_BLOCK_QUEUE_GB` / `_BYTES` no longer
  refuse enqueue. Default 1 GiB densify assign-stop (`0` = unlimited): fill
  holes through the already-fetched height horizon; do not grow past it.
  [`docs/ibd-memory.md`](docs/ibd-memory.md).

- **Idx fill windows io_uring SQ:** unique `tx.idx` page preads harvest when
  the session is at in-flight cap (same shape as BDZ / bulk_io). SQ full is
  `BudgetFull`, not `corrupt record`. Lookup retries it at debug, not WARN.

- **RecentCreates layers:** write publishes one Arc layer per Class A batch
  (shared splice with live_union; no full-map clone). Drop when Class A has
  covered `lookup_started_hi` at publish. Stamp carries CreatePin so pin does
  not re-walk the ring. [`docs/ibd-memory.md`](docs/ibd-memory.md).

- **Headers sync locator:** a full 2000-header reply continues `getheaders`
  from that last hash (not our tip locator). Periodic poll skips a peer
  whose best-known header is already on our chain behind tip, or a
  connecting fork that cannot beat us. [`docs/ibd-memory.md`](docs/ibd-memory.md).

- **Tip-follow peer set:** disconnect sessions whose connecting header tip
  cannot beat us and is more than 288 blocks behind (BIP-110-class minority
  forks). Stale-tip extras no longer grow past `max_outbound`; at cap a
  random outbound is rotated for a new addrman addr. GetData reconstruct
  queues at most 16 full blocks per session; per-peer `pending_blocks`
  evicts at 128. [`docs/ibd-memory.md`](docs/ibd-memory.md).

- **Cargo.lock compatible bumps:** `bitcoin-consensus-encoding` 1.2.0,
  `cc` 1.4.4, `find-msvc-tools` 0.1.11, `futures-channel` 0.3.34,
  `http-body-util` 0.1.5, `log` 0.4.34, `rand` 0.8.8, `syn` 3.0.4,
  `zerocopy`/`zerocopy-derive` 0.8.56. Direct crates already at latest
  compatible; skipped `bitcoin_hashes` 1.x and `tokio-tungstenite` 0.30
  (axum 0.8 still on 0.29).

- **Two SH methods only:** a durable scripthash head stays Tip (short
  catch-up uses write-behind, leftover runs discarded). No head: Direct
  defers SH; post-IBD Class A recollect + FullCold/ColdResume. Removed the
  IBD memtable→runs worker and WarmOnly apply-onto-live-head (mainnet
  2026-08-25 `fk stream zero delta` on a 12-block catch-up).

- **Tip accept does not wait on scripthash:** Class C publishes `confirmed[]`
  then enqueues collected SH records onto a RAM head; `rbtc-sh-wb` seeds the
  durable index only after tip announce (`release_sh_writebehind`). Wallet SH
  reads join that RAM head at live tip so mempool can drop confirmed txs
  without a hole. Reorg reaccepts into the mempool overlay before dropping
  pending. Headers subscribe stays live tip. `tip: accept` now `sh_lag=`
  and `tweaks=`; worker logs `sh: apply h= wall= lag=`.

- **SH workers follow free RAM:** recollect and k-way materialize default to
  at most **one worker per 1.5 GiB** host free RAM (Linux `MemAvailable`,
  Darwin free+inactive pages, Windows `AvailPhys`; unknown OS → 1 worker).
  Unset env is auto; `RBITCOIN_SH_RECOLLECT_WORKERS` /
  `RBITCOIN_SH_MERGE_WORKERS` still override (`1` = serial). Start logs
  include `free_GiB=`.

### Removed

- **RecentCreates ring and `PipelineParentStore`:** write no longer clones
  a second identity+outs layer list; IBD never used the Weak pin registry.
  `ibd: sizes` `recent=` / `pstore=` stay 0. CreatePin outs live on
  in-flight keep-until and batch-local `BatchParents`.

- **Dead production APIs:** SH catalog materialize is always k-way (no
  fan-in reduce / CHECKPOINT / READY, no `RBITCOIN_SH_MERGE_FANIN` /
  `TARGET_RUN_BYTES` / `MAX_DIRECT_MERGE`). One catalog write policy (no
  L0 / paced IBD / DURABLE alias). Unused Store `*_at` body helpers,
  `header_head_occupied`, `header_body_contains`, `flush_index_tables`,
  `for_each_strong`, `BlockQueue::load_all`. `RBITCOIN_IO=mmap` is no
  longer a silent pread. No-op SH `stop_and_drain_spills` and unused
  `archive_plan_batch_from` / `archive_plan_batch_owned` wrappers.
  Unused `NodeClock::mock_value`, `ChainParams::min_difficulty_target`,
  `outbound_for_ibd`, `InvalidHashSet::{mark_path,is_invalid_fn}`,
  `MempoolHub::mining_frontier_snapshot`, `ConfirmParentCache::get_header_plan_arc`,
  `NodeConfig::with_datadir_cold`.

### Fixed

- **IBD catch-up complete ignores leftover explore/orphan getdata and
  competing `hash_height`:** exit uses connected-path remainder vs peer
  height (one-block version chatter). Empty path with a missing tip+1
  keeps `getheaders` instead of latching `headers_done` two blocks short
  of the horizon.

- **Esplora mempool-only tx JSON includes vin/vout/size/weight:** Class A
  miss uses the mempool wire body (`GET /tx`, `/txs`, `/txs/mempool`, WS
  address-transactions). No more txid+fee stub.

- **Mempool `relay_seq` / `accept_at` drop on unindex:** confirm, RBF, and
  eviction no longer leak per-admit INV maps for the process lifetime.

- **Electrum subscribe status row order matches `get_history`:** confirmed
  height-asc, then mempool tail (no `sort_by_key` on height). Extra
  confirming `blockhash` in the preimage is unchanged (A-B-A).

- **`testmempoolaccept` is dry-run:** `MempoolHub::test_accept` runs
  prepare + scripts + RBF/cluster checks without commit, announce, or
  conflict eviction.

- **RPC `getrpcinfo` active list is id-keyed:** concurrent `dispatch`
  no longer `pop()`s the wrong in-flight command.

- **Headers-sync stall timeout runs in production:** the 50 ms session
  tick calls `PeerHub::on_session_heartbeat` →
  `check_headers_sync_timeouts`.

- **Inbound VERSION/VERACK handshake has a 60 s bound:** timeout is
  `NetError::Timeout` and drops the `max_inbound` permit.

- **Script-pool wave `failed` is Acquire/Release:** a worker cannot enter
  a wave after the publisher observed `in_wave == 0` (ARM).

- **Signet matches Core BIP141 last-commitment + challenge flags:** last
  exact 38-byte `6a24aa21a9ed` output; verify with P2SH, WITNESS, DERSIG,
  NULLDUMMY (not CLEANSTACK / Base-only eval).

- **Assemble checks future-time and BIP34/66/65 nVersion on every block,**
  not only headers-first `validate_header` (pipelined / multi-block confirm).

- **Witness sigops only after segwit:** `GetTransactionSigOpCost` witness
  component is gated on `segwit_active_at` (pre-segwit P2WPKH-shaped prevouts
  no longer add 1).

- **P2SH sigops match Core GetSigOpCount(scriptSig):** opcode `> OP_16` yields 0.

- **Regtest subsidy halves every 150 blocks** (Core `nSubsidyHalvingInterval`).

- **Coinbase (and every tx) with empty vout is rejected:** Core
  `bad-txns-vout-empty`, including the coinbase.

- **Testnet 20-minute min-difficulty:** off-interval headers with
  `time > prev + 2×spacing` use powLimit bits; otherwise walk back to the last
  non-min-diff block (Core `GetNextWorkRequired`).

- **P2SH scriptSig matches Core EvalScript + IsPushOnly:** `OP_1NEGATE` is a
  valid push; scriptSig >10 000 bytes is rejected. Finding 006 520-byte pin kept.

- **BIP342 tapscript validation-weight budget:** script-path CHECKSIG /
  CHECKSIGADD with a non-empty signature subtracts 50 from
  `50 + witness_serialized_size`; remaining `< 0` fails (Core
  `SCRIPT_ERR_TAPSCRIPT_VALIDATION_WEIGHT`).

- **Truncated PUSHDATA2/4 no longer counts leftover opcodes as sigops:**
  `script_sigop_count` stops when the length field or body overruns, matching
  Core `GetOp` / `GetSigOpCount` (`[0x4d, 0xac]` is 0, not 1).

- **SIGINT after `clean exit` no longer waits on peer header walks:** tip-follow
  sessions walked pending headers with a store lookup per step (`knows_header` /
  `header_height`), so a 2000-header stale-fork reply could peg the Tokio
  runtime for ~90s after shutdown logged (mainnet 2026-08-25, `disconnect stale
  fork tip announced=961638`). Walks are RAM-first (one store lookup at the
  join). Shutdown `request_disconnect`s live peers, aborts nested inbound/dial
  sessions, timeout-joins, and the process runtime uses `shutdown_timeout(2s)`.

- **io_uring drain fail-closed:** `drain_all` treats unmatched CQEs and CQ
  overflow as `Corrupt` (no longer ignored). `begin_batch` returns `Err` on a
  poisoned session or leftover that cannot drain. Held idx fill (`fill_idx_pages`)
  propagates that error instead of libc-falling back on a dirty TLS ring (that
  mixed `KIND_BULK_PREAD`/`KIND_IDX` into BDZ g-page harvest as
  `bdz g page bad slot` / leftover CQE). Invariant WARNs fire on every hit with
  `pending=` / `epoch=` / `thread=`. [`docs/concurrency.md`](docs/concurrency.md).

- **Tip `--sptweaks` write-through:** after backfill completes, every tip
  block indexed tweaks on the confirm wall. A pin miss on a *non-P2TR* tx
  failed the whole height into `tweaks_for_height` (Class A + secp). Ineligible
  txs now skip the prevout walk; spend lookup is a map. `tip: accept` shows
  `tweaks=`. Regression:
  `ineligible_external_spend_does_not_fail_the_height`.

- **Held io_uring leftover CQE vs BDZ g-pages:** lookup TipOnly resolve shares one TLS ring across OA probe, idx, sealed MPHF `g` pages, and rel preads. A swallowed `drain_all` left `KIND_BULK_PREAD` in `pending`; the next `stream_g_pages` harvested it as `bdz g page bad slot` and could park on unbounded `submit_and_wait`. `begin_batch` now drains leftover SQEs first; machines match `(kind, epoch, slot)`; undrained/unexpected/wait-timeout poison the session and drop the TLS ring. Caps `submit_and_wait_one` at 5 s.

- **Nightly fuzz vs musl cargo-fuzz:** `taiki-e/install-action`'s
  `cargo-fuzz` is a musl binary, so `cargo fuzz run` defaulted
  `--target x86_64-unknown-linux-musl` and ASan refused
  (`sanitizer is incompatible with statically linked libc`).
  `scripts/fuzz-run.sh` now passes rustc's host triple (gnu on the
  GHA runner).

## [0.5.2] — 2026-08-23

Tagged on the **0.5.1** maintenance line (`v0.5.x`), not as a master ancestor.
The same tapscript fix is on master.

### Fixed

- **Tapscript initial witness stack ([023](docs/external_findings/023-tapscript-initial-stack-limits.md)):**
  after the BIP342 OP_SUCCESS scan, tapscript now rejects an initial
  stack over 1000 items (`stack size`) and any initial element over 520
  bytes (`PUSH_SIZE`), matching Core `ExecuteWitnessScript`. OP_SUCCESS
  still overrides both. Regression:
  `script_path_rejects_initial_stack_over_max_size`.

## [0.5.1] — 2026-08-22

Workspace version **0.5.1**. Consensus + Electrum serve fixes on the 0.5 line.

### Fixed

- **Script stack size vs altstack ([022](docs/external_findings/022-stack-altstack-share-max-size.md)):**
  `push()` and `OP_TUCK` counted only the main stack against `MAX_STACK_SIZE`.
  Core shares 1000 across **stack + altstack** on every push (including
  `PushBytes`). Combined overflow now rejects (`stack size`). Regression:
  `stack_and_altstack_share_max_size_on_pushdata`.

- **Electrum silent-payment tweak serve:** indexed join is one sequential
  `txout` span per wave (not one body pread per eligible tx). Pre-taproot
  empty Cake maps flush in ≤1024-height waves. `server.ping` does not drop
  an in-flight wave.

### Changed

- **PR CI OS smoke:** `ci.yml` `windows` / `macos` jobs run native store
  platform tests (TableFile, SH free-RAM probe, pool/IOCP session, default
  `RBITCOIN_IO` kind) + `--smoke` on every PR and master push. Operator
  binaries are GitHub Releases only (`release.yml`). Snapshot workflows
  `musl.yml` / `windows.yml` / `macos.yml` and the `static-binaries` label
  are gone.

- **`getnetworkinfo.version`:** `rpc_client_version("0.5.1") == 501`.

- **Release script:** `./scripts/release.sh` on clean `master` checks
  Cargo/nix/CHANGELOG, creates annotated `vX.Y.Z`, and pushes **master
  + the tag** (`release.yml` builds the snapshots). `--dry-run` /
  `--no-push`.

## [0.5.0] — 2026-08-22

First **named published** 0.x line. **Not 1.0.** Schema 19 is still bumpable
(named refuse/wipe, no silent wipe). Default mainnet `--milestone 840000`
skips historical script/sig checks (`--milestone 0` is full scripts).
`--shindex` default off (required for Electrum/Esplora). BIP324 v2-only.
GitHub Release: Linux musl (operator) + Windows CRT-static PE + Darwin
aarch64 binaries + SHA256SUMS (ad-hoc signed, not notarized). In-tree `fuzz/` `block_wire`
nightly job (not a required PR check). P2P DoS is not Core-parity.

### Added

- **Fuzz (Q-30 min):** isolated `fuzz/` workspace, `block_wire` target on
  `check_block_wire` (consensus-encoded block → archive structure). Nightly
  `.github/workflows/fuzz.yml` (not a required PR check). Operator may need
  to push the workflow file.

- **Tag GitHub Release:** `.github/workflows/release.yml` on `v*.*.*` builds
  musl + Windows + Darwin snapshots and attaches them (Linux SBOM included).
  `workflow_dispatch` builds artifacts only. Operator may need to push the
  workflow file.

- **`rbitcoin-bench`:** optional Electrum/Esplora **client** benchmark (not
  default-members, not musl). Casa sequential median (`get_balance` /
  `get_history` / `listunspent`), Sparrow batched subscribe+history, fat-key
  `hot` suite. Embedded `--corpus` lists: `hot` (P2A + public high-tx
  addresses), `casa`/`sparrow` unique scripts sampled from 77 heights
  genesis→tip on a mainnet store (not one 200-block window).
  Stderr progress: 5% steps plus at most one line per 15s, with ETA.
  `--out FILE` writes a per-key CSV (heights, tx/utxo counts, warm
  latencies per query). `--suite clients` runs N concurrent small-wallet
  loads on one OS thread (`--clients`, default 8; corpus default
  `sparrow`; keys over `--max-txs`/`--max-utxos` dropped).
  `cargo run -p rbitcoin-bench --features cli --release`.

- **CI Windows / Darwin snapshots:** after a green `ci` run on
  `master`/`main` (and on `workflow_dispatch`, and on PRs labeled
  `static-binaries`), workflows `windows` and `macos` upload CRT-static
  PE and system-dylib Darwin `rbitcoin-node` / `rbitcoin-cli` +
  `SHA256SUMS` (90 days). Not required checks. `musl` uses the same
  label. Linux musl stays Nix; Darwin/Windows are native runners.

- **`generateblock submit=false`:** mine one block without connecting it
  and return `{hash,hex}` for `submitheader`. `output` accepts `raw()`
  descriptors.

- **`getblockstats`:** reconstruct the block and return Core fee / UTXO /
  weight fields (`hash_or_height`, `stats`). Genesis is excluded from
  actual UTXO counts; `OP_RETURN` is unspendable. Even `medianfee` is the
  integer mean of the two middle scores (Core `CalculateTruncatedMedian`).

- **`docs/errata.md`:** RAM leftover maps are one fk per txid. Pre-BIP30
  clobber is correct enough; post-BIP30 a disconnected sibling in those
  maps is an unlikely visibility hole, not the n−1 leftover miss.

- **`getmempoolcluster`:** cluster weight, tx count, and mining chunks
  (modified fees) from the live graph.
- **Test RPC proxy** (Core functional suite only): utility RPCs
  (`createrawtransaction`, `signrawtransactionwithkey`, `createmultisig`,
  `combinerawtransaction`, decode helpers) and an Esplora-backed wallet
  façade (`createwallet`, `importdescriptors`, `send`, `listunspent`, …)
  live in the bitcoind shim, not on `rbitcoin-node`.
- **Mempool verbose fees:** `getrawmempool` / `getmempoolentry` emit
  `fees.{base,modified,ancestor,descendant,chunk}` and `chunkweight`.
  `prioritisetransaction` deltas flow into modified/ancestor/descendant/chunk
  and into min-relay admission (free tx + delta can enter).

- **Core `-testactivationheight` overlay:** `name@height` (regtest) is parsed
  on `rbitcoin-node` and applied in `ChainParams` (`csv` / `segwit` / `bip34`
  / `dersig` / `cltv`). Script flags still follow the getters in a later
  confirm step. Shim forwards consensus/mempool/peer flags
  (`whitelist`, `blocksonly`, `minrelaytxfee`, `permitbaremultisig`,
  `limitcluster*`, `peertimeout`, `maxconnections`, `persistmempool`,
  `minimumchainwork`) instead of dropping them. `-minimumchainwork` keeps
  the node in IBD (no relay) until tip work meets the hex floor. There is
  no `-txindex` flag: Class A always looks up by txid. Core v31.1
  ancestor/descendant limit flags stay ignored (they are no-ops there).

- **Core functional coverage:** analog scenarios for `--milestone` skip-below /
  check-above, reconstruct after lost RAM head, and durable mempool reopen
  (`crates/rbitcoin-test/tests/core_analogs.rs`). Inventory `analog=` is
  required on `rpc-missing` as well as prune / LevelDB / UTXO-set skips.

- **MiniWallet + receive-block path:** `generatetodescriptor` (`raw(HEX)`),
  `scantxoutset` over Class A, `gettxout`, `getindexinfo` (Class A tx
  lookup), `getchaintips` (active tip), `waitforblock*`. Generate includes
  mempool txs then `remove_for_block`. `sendrawtransaction` maps accept
  rejects to Core `-26` strings. `submitblock` and P2P `block` share
  `ChainHub::accept_received_block` (hold never-confirmed side bodies,
  `accept_branch` on more work). Once-confirmed losers stay in Class A.
  Not a coins-DB / GBT product.

- **Core functional `run` set:** 14 unmodified scripts (first-green nine plus
  `rpc_getchaintips.py`, `rpc_invalidateblock.py`, `rpc_preciousblock.py`,
  `feature_csv_activation.py`, `feature_bip68_sequence.py`).
  `feature_nulldummy.py` is run (stateless raw-tx + ignored `-addresstype`).

- **`echo` + mixed `{args, argN}`:** Core testing RPC and AuthServiceProxy
  mixed named+positional. Inventory marks `rpc_named_arguments.py` `run`.

- **rbitcoin 199-block cache:** `create_cache.py` mines 199 via `generate`
  into `scripts/core-functional/cache/store`. `run.sh` preseeds empty Core
  `blocks/`+`chainstate/` and `--keepcache`; the shim copies our store into
  cache-shaped dests only.

- **`invalidateblock` / `reconsiderblock` / `preciousblock`:** disconnect
  via `ChainHub`; reconsider reconstructs from Class A; precious prefers
  an equal-work sibling (held or archive).

- **Debug.log mapper:** `scripts/core-functional/debuglog_map.toml` plus
  shim line pump. First extra Core script: `rpc_uptime.py` (setmocktime
  range + uptime ignores mock).

- **Regtest `setmocktime`:** `NodeClock` (AtomicI64; `0` = wall). Generate
  timestamps and future-header checks honor the mock. Not a process
  `time()` hook (log stamps stay wall).

- **Live `getpeerinfo` / `addnode` / `disconnectnode` / `addconnection`:**
  sessions register after BIP324 handshake. `addnode onetry` dials via the
  same outbound path as tip-follow. `subver` is the peer's version UA
  (our `-uacomment` is advertised on our `version`). `bytesrecv_per_msg.pong`
  is counted so Core `connect_nodes` can wait for handshake.

- **`syncwithvalidationinterfacequeue`:** no-op `null`. Core’s framework
  calls it from `sync_mempools`; we have no wallet/index callback queue.

- **First unmodified Core functional scripts:** inventory marks
  `feature_help.py` and `feature_uacomment.py` `run`.
  `scripts/core-functional/run.sh` invokes those two via Core’s
  `test_runner.py` (still never from default `cargo test`).

- **Regtest generate / submitblock (harness only):** `generatetoaddress`,
  `generateblock`, `generate`, and `submitblock` mine or accept through
  `ChainHub::accept_block` (same confirm path as P2P). Refused on mainnet /
  signet / testnet. Not a mining product (no GBT).

- **Core v31.1 submodule is the JSON source:** `third_party/bitcoin` is a
  shallow gitlink at `9be056a`. `cargo test` hard-links or copies
  `script_tests.json` / `tx_valid.json` / `tx_invalid.json` from
  `src/test/data` into `$CARGO_TARGET_DIR/core-data` every run (no in-tree
  copies). Missing pin: the fixture helper and `scripts/coverage.sh` run
  `./scripts/core-functional/init-submodule.sh` (sparse ~16 MiB).
  `sync-core-fixtures.sh --check` requires the three files in the submodule
  and none under `tests/fixtures/`.

- **Local extras after the v31.1 pin:** rust units for CHECKSIGVERIFY /
  CHECKMULTISIGVERIFY then `OP_1` (VERIFY must abort), empty-stack CLTV,
  and CLTV/CSV `0x80` (scriptnum −0) not taking the negative branch.

- **Core functional nightly job:** `.github/workflows/core-functional.yml`
  runs `scripts/core-functional/nightly.sh` on cron, `workflow_dispatch`,
  and PRs labeled `core-functional`. Unlabeled PRs keep cargo gates only.
  The job warns — does not fail — when a newer final Bitcoin Core release
  exists than `inventory.toml` `pin` (semver of published finals, not
  GitHub `/releases/latest`). Bump the submodule, fixtures, and inventory
  when it fires.

- **Core functional bitcoind shim:** `scripts/core-functional/bitcoind`
  starts `rbitcoin-node` from TestNode argv (`-datadir` → `DIR/regtest`
  so the cookie is `{datadir}/regtest/.cookie`). Clean chain:
  `getblockcount` is 0; RPC `stop` shuts down. Not the operator CLI.

- **Core functional runner:** `scripts/core-functional/run.sh` invokes Core
  `test_runner.py` only for inventory `run` names (`--v2transport`,
  `--exclude` every skip). A skip name fails `not in run set`. `--list` /
  `--dry-run` need no node. Default `cargo test` does not call it.

- **Core functional inventory (v31.1):** `scripts/core-functional/inventory.toml`
  classifies every Bitcoin Core `test/functional/*.py` (`run` / `skip` +
  reason; `analog` required for prune / LevelDB / UTXO-set skips).
  `python3 scripts/core-functional/check_inventory.py` fails on an unknown
  or incomplete row. See [`docs/core-functional.md`](docs/core-functional.md).
  No Core scripts run in default `cargo test` yet.

- **`--datadir-cold PATH`:** Class A `seqsigwit.body` / `seqsigwit.idx/` (cold; ~486 GiB
  on mainnet) live under `{PATH}/store` when set. `--datadir` still holds every
  other file (`txout`, `spent`, heads, mempool, peers, cookie). Omit the flag
  and both hot and cold files stay in `--datadir`. Conf: `datadir-cold=`.
  Existing split: move `seqsigwit.body` + `seqsigwit.idx/` yourself; the hot store
  records `seqsigwit.reloc` so a later open without the flag refuses.

- **CI musl artifacts:** after a green `ci` run on `master`/`main`, workflow
  `musl` builds `nix build .#rbitcoin-musl` and uploads
  `rbitcoin-node` / `rbitcoin-cli` + `SHA256SUMS` (90 days). Not a required
  PR check. Manual retry: Actions → musl → Run workflow.

- **IBD write meters:** `tweaks=` on `ibd: perf` / `perf_dbg` and `confirm write slow`
  (BIP-352 index wall after spend annotate). Makes the `--sptweaks` write-thread
  cost visible in the fat-era IBD hole.

- **`--sptweaks`:** optional thin BIP-352 index (`sp_tweaks.idx` / `.body`).
  Persist is `len:tweak` only (0 or 33-byte compressed `A_tweak`). Cake outs
  join `txout`. Confirm appends; reorg truncates; background backfill.
  Electrum still serves naive when the flag is off or a height is a hole.


### Changed

- **0.5 operator voice:** README / SECURITY / experimental-mainnet treat
  **0.5.x** as the named published 0.x line (not 1.0, not a soak badge).
  Default milestone skip, `--shindex` off, and schema refuse/wipe stay
  unmissable. Workspace version **0.5.0**.

- **`getnetworkinfo.version`:** pin `rpc_client_version("0.5.0") == 500`
  (`major*10000+minor*100+patch`, same as `0.1.0` → `100`).

- **Core functional inventory:** skip reason `rpc-dialect` for COMPAT-done
  methods whose unmodified script still fails on type-check / field zoo.
  `rpc-missing` is only “method not implemented.” Analog required.

- **Schema upgrade one-pager:** [`docs/operator/storage.md`](docs/operator/storage.md#schema-upgrade)
  copy-paste for 17 populated `tx.head` / `scripthash*` (wipe those dirs, keep
  Class A), 18→19 `meta` rewrite, and kill-9 → crash-recovery. Byte layout
  stays [`SCHEMA.md`](SCHEMA.md).

- **RPC docs:** permanent gaps no longer call GBT a non-goal. Template RPC is
  the cluster-chunk selector (no stratum / testdummy); `generate*` stays
  regtest harness. Matches [`COMPAT.md`](COMPAT.md).

- **SH materialize resume:** [`OPERATOR.md`](OPERATOR.md) `--shindex` section
  documents abort/resume: keep `scripthash.runs`, sealed shards stay, restart
  packs unsealed shards only. Not a schema bump.

- **SH decode-into + drop ShEntry:** page/slab decode appends into a caller
  `Vec<Fk>`. Collect, tip pack, and `put_chain` work on `Fk`. Query history
  uses `create_fks`. `ShEntry` / `ScriptHashEntry` are gone. On-disk pack8 /
  slab / page bytes are unchanged.

- **SH pack write-behind:** sequential slabs append to a 16 MiB session
  `body_buf` (one `pwrite` per flush; HWM persist at shard seal). Slab and
  page encode write into a caller buffer; 1-FK keys stay head-only with no
  heap collect; megakey pages encode the delta stream once. `recs` hold
  `u64` pack8 through `MphfHead::write_pack8`. Stage timers
  (`merge`/`pack`/`mphf`/`body_flush`) are disjoint; pack-only
  `head_fill_ns` is 0. On-disk pack8 / slab / page bytes are unchanged.

- **SH recollect / tip materialize:** catalog spill writes outside `runs_io`,
  a bounded writer queue overlaps Class A scan with catalog fsync, pack
  reuses one FK scratch, and BDZ peel uses CSR adjacency (same `BdzMphf::build`
  for SH and `tx.head`). Stage timers (`merge`/`pack`/`mphf`/`body_flush`)
  are real. Catalog and SH head bytes are unchanged.
  `RBITCOIN_SH_RECOLLECT_SPILL_BYTES` overrides the 128 MiB default
  (16–512 MiB).

- **Quality reaudit (2026-08-21).** [`docs/quality.md`](docs/quality.md)
  refreshed against #177: schema **19**, Core functional **44/267**,
  confirm no-coord / park / head-drain and SH last-page extent called
  Completed. Open ranking unchanged (Q-30 fuzz still rank 1). Won't-fix
  adds headerless SH interiors, script coordinators, flattening uring
  machines, process pin FIFO, and `rbitcoin-bench` in required CI.

- **Quality cheap wins:** confirm queue owner docs match **14/4/14**.
  **Q-34** first hour is [`OPERATOR.md`](OPERATOR.md) (regtest mine →
  Electrum → Esplora). **Q-36** default INFO is `ibd: progress`;
  `ibd: perf` / `ibd: sizes` are DEBUG. **Q-50** closed (named `other=`
  residual). Inline tests moved out of `peer.rs` / `methods.rs` /
  `scripthash.rs`. Dead `ConfirmEvent::BodyMissing` removed.

- **tx.head drain thread:** confirm write-behind insert runs on a process-wide
  `ibd-confirm-head` OS thread overlapping structural + Class C, instead of a
  per-batch `thread::scope` spawn.

- **Script coordinators removed:** `ibd-confirm` publishes script waves itself
  (lock-free `next` / `in_wave` / `failed`), writes completed batches in
  height order, and feeds `scriptq` when steal is empty (up to 4 in-flight).
  A script reject finishes leftover inflight heights without write and keeps
  taking `scriptq` (cancel still stops); start-fail keeps the batch meta.
  `SCRIPT_NS` is publish → first complete (not write-queue pop). Steal
  workers unpark the publisher on wave complete; load unparks on `scriptq`
  send. No `rbtc-script-coord-*` threads.

- **Query-path `api:` / `sh_join` / tweaks timing are TRACE:** one line per
  Electrum/Esplora/RPC call (and per slow SH join) flooded DEBUG during
  wallet/bench load. `--api-log` JSONL is unchanged. Connect/disconnect
  stay INFO.

- **Serve lean (Electrum / Esplora / RPC):** block txids, merkle proofs, and
  `getblock` verbosity 1 read `txid.body` (no packed `txout`). Esplora `/txs`
  uses SH join fks. `/utxo` matches Electrum mempool listunspent. History
  `to_height` skips Class A expand for later creates. Parent prevouts are
  outs-only. Electrum scripthash subscribe restatuses on confirming tip
  when the block creates or spends that hash (posting-list probe).

- **Esplora `/utxo`:** status comes from the SH join height plus unique
  headers (`block_hash` / `block_time`). No per-coin `tx.head` or
  Class A `get`. Balance / `/address` stats skip `txid.body`; listunspent
  loads create identity for unspent creates only. `sh_join` debug adds
  `need=`.

- **Electrum fat-SH join:** `listunspent` identity is unspent-only. Tip
  subscribe no longer full-joins every subscribed hash on each block.
  Each TCP connection reuses the last scripthash outs+spent join until
  tip height changes (`get_balance` → `get_history` → `listunspent`).
  Packed `txout` expand is unchanged (no schema bump). Re-run Casa on
  the operator host; do not treat VM times as product numbers.

- **Esplora fat-SH join:** REST reuses one last-scripthash outs+spent join
  until tip height changes (`/scripthash` stats + mempool_stats, `/txs`
  pages, `/utxo`). WS `block-transactions` probes the posting list against
  the new block instead of a full history window.

- **Per-item `received getdata for: wtx` is TRACE:** one line per peer
  `MSG_WTX` getdata is too noisy at DEBUG. Counts stay on `tip: perf`.
  Core functional still sees the needle: the bitcoind shim maps
  `-loglevel=trace` (TestNode always passes it) to `--log-level trace`.

- **`tx.head` shards by create count:** live OA rolls at 80% of slots
  (~26.8 M at 25-bit); wipe-rebuild ranges are `2^bits` (default 2²⁶).
  Idx `RBITCOIN_TX_IDX_SOFT_SPAN` (16 GiB) no longer cuts head shards.
  `.rel` stays `n×4` 1-based relative to `first_fk` in `tx.head/meta`.

- **Sealed MPHF `g` is FdOnly:** `Store::open` no longer copies BDZ
  graphs into process heap (~4.92 B/key). Lookup streams unique 4 KiB
  `g` pages on the held uring session (`KIND_MPHF_G`), same shape as
  open `tx.head` OA page probes. Fuse8 fingerprints stay in RAM (~9
  bits/key). `ibd: sizes` adds `mphf_g=` (0 after open).

- **Tip-follow INV tick:** `queue_due_tx_invs` no longer `list_live()`
  (clone every mempool body + `compute_wtxid`) on the 50 ms session
  poll. Idle ticks return after a cheap due-check; flushes walk stored
  graph wtxids.

- **`--sptweaks` backfill:** one-core completion machine (`txout`, then
  `seqsigwit`/parents only for P2TR) and batched height-blob + idx writes.
  Mainnet origin→tip on SSD is typically **about 1–2 hours** (was several
  hours at ~15–25 h/s serial `get_tx_full`). INFO every 10 s:
  `sptweaks: backfill next=… tip=… rate=…/s remain=…`.

- **`--sptweaks` backfill CPU:** `tweak_from_tx` runs on idle
  `rbtc-scripts-*` steal workers (`try_for_each_parallel_idle`). Block
  script waves and mempool `run_detached_join` still take the pool
  first. The uring load machine stays one-core.

- **`sp_tweaks` roll at u32 start:** a height blob may extend past 4 GiB
  as long as its idx **start** fits in `u32`. `put_blocks` rolls a new
  `NNNNNN` pair when the next start would overflow (including mid-batch)
  instead of `Corrupt("sp_tweaks body exceeds u32 off")`.

- **SH tip materialize is sliced k-way:** one worker per CPU core
  (clamped to shard count) k-way-merges one prefix shard's catalog
  slices with a loser tree of stable 256 KiB double-buffered cursors.
  Dir-variant `scripthash.body/NN` + `scripthash.ovf/body` (schema 17
  orientation, not a version bump): workers write the shard file
  directly; publisher only seals `scripthash.head/NN` in order so
  `scripthash.cold_progress` (`SHCOLDP1`) is still a prefix HWM.
  Legacy file `scripthash.body` stays one writer (`workers=1` for pack).
  No temp `pack*.body`. No extra 64-file catalog pass.
  `RBITCOIN_SH_MERGE_WORKERS=1` stays the serial oracle.
  Status is a 10 s observer of global pack/seal counters
  (`keys` / `creates` / unpublished `pending` / `shards` sealed /
  `rate`) rather than a per-worker session log.
  On the dir variant each pack worker seals its own `head/NN` (no
  ordered publisher). SIGINT keeps sealed holes; resume packs only
  unsealed shards. Shared file body stays prefix `SHCOLDP1`. Pack
  threads use default IO priority — tip materialize is the work.
  Pack streams `head/NN.part` (no in-RAM rec vec). Class A recollect
  walks `txout` fk-spans, not per-fk get. Seal progress uses observer
  atomics (not `entry_count()`). Sealed-main lookup is per-shard
  `RwLock` (not one process mutex). k-way merge submits 256 KiB ahead
  pages on the pack thread's TLS completion session (`io_uring` /
  process-shared `pool` / IOCP) and waits only if that page is still
  inflight at promote; `RBITCOIN_IO=pread` stays blocking.
  Bulk pack picks slab class from the ULEB payload size (not `n×8`
  geometric cap) and carves 4 KiB page-align gaps onto the relocating
  freelist so later slabs fill the hole.

- **Load stamp reuses lookup `TxPrecompute`:** `LoadBatch` carries the
  decode-time `pres` Arc; `confirm_wire_lookup_stamp` must not `from_tx`
  again (`stamp_sub struct_txid=` is 0 on IBD). BQ is not a decoded stash
  after `take_raw`.

- **Confirm queue caps:** `loadq=14` · `scriptq=4` · `writeq=14`
  (was loadq=8 · writeq=20).

- **Core functional Wave E / thin leftovers.** Official unmodified
  `p2p_getdata.py` is `run` (37→**38**). Invalid GETDATA inv type 0
  does not stall the session; a later MSG_BLOCK getdata of the tip
  is served. `p2p_invalid_block.py` stays skip at `--v1transport`
  magic-bytes mismatch (`:44`). `feature_chain_tiebreaks.py` stays
  skip at missing-parent B7 getdata (`:86`). `mempool_accept.py`
  stays skip at `testmempoolaccept` type-check dialect (`:98`)
  after `getmempoolinfo.permitbaremultisig` and `incrementalrelayfee`
  match Core. Q-41 is 38/267.

- **Lookup→load queue:** explicit `loadq=8` of load-sized batches.
  Lookup walks BQ in height order, dequeues raw on emit, and parks
  decoded `Block`+pres on the queue. Densify skips `H <= lookup_taken_hi`.
  RecentCreates horizon is EWMA(`lookup_taken_hi − tip`)+25% (floor 32,
  cap 32×144). `ibd: sizes` keeps `union=` / `h2h=` / `fence=` /
  `recent= live=/pub=/ov= fifo=` and adds loadq wire to `accounted`.
  `ready=` / `bq_dec=` are no longer queue tokens.

- **v2-only peer discovery (Q-49):** DNS queries `x809.<seed>`
  (`NETWORK|WITNESS|P2P_V2`) before the unfiltered name; learned
  `addr`/`addrv2` requires `P2P_V2`; dial ranking omits known-v1
  (`INCOMPATIBLE`) while any better candidate remains.

- **Core functional leftover-P2P follow-up.** Official unmodified
  `p2p_compactblocks_blocksonly.py` and `p2p_blocksonly.py` are `run`
  (35→**37**). `-blocksonly`
  does not select HB; it getdata's `MSG_WITNESS_BLOCK` while relay
  peers getdata `MSG_CMPCT_BLOCK` after `sendcmpct` v2. Handshake
  advertises BIP155 `sendaddrv2` before verack. Low-work header
  announces log Core `Ignoring low-work chain (height=N)` /
  `Synchronizing blockheaders, height: N` (pending-path height, not
  one-header-from-genesis); non-noban does not persist a low-work
  headers tree; noban stores headers-only. INV of a known fork header
  may getdata missing bodies on that path. `p2p_headers_sync_with_minchainwork.py`
  stays skip at the ~2032-block `generatetoaddress` 120s timeout
  (`:112`). `p2p_invalid_messages.py` stays skip at empty addrv2 Core
  logs (`:203`). `p2p_unrequested_blocks.py` stays skip at
  wait_for_disconnect on an immature-coinbase fork (`:275`). Known-header
  INV does not getdata (sendheaders `inv_node`). `-blocksonly` reports
  `localrelay=false`, disconnects P2P txs/tx-invs, and exposes
  `relaytxes`; RPC sendraw is still accepted and INVs inbound peers.
  `getpeerinfo.permissions` exposes whitelist `relay`. `testmempoolaccept`
  rolls back admits while relay is off so sendraw can note unbroadcast.
  Inbound + relay-on keeps the 30s INV/GetData gate on a brand-new sendraw
  after a mocktime jump (`mempool_reorg.py:122`). Q-41 is 37/267.

- **Lookup wave intake + write drain:** `wave_intake` classifies raw vs
  promoted heights with **no payload clone**; decode pulls `raw_payload`
  per height. Peer offer copies wire **before** the BQ lock.
  `lookup_thr wave=` nests `head=` (TipOnly `get_fk_by_txid_batch`);
  `lookup_sub head=` is that token, not load stamp. Collect sets use
  `TxidHasher`. Write merges at most **¼ of writeq** (5 of 20) so scripts
  keep empty slots; RecentCreates expire once per write. Pstore
  `size_snapshot` is insert/gc counters (no slot walk); pin names `thin=`.
  Restart leftover is still empty RAM identity (not a horizon miss).

- **Confirm pack / leftover / lookup meters:** load waits on `feed.cv` when
  tip+1 is ready but BQ resolve is incomplete (no retain+BQ spin). Write
  notes RecentCreates **per prepared height**; published identity layers
  stay while `tip − hi < 2×soft_win` after the span leaves the BQ.
  In-flight / pstore `size_snapshot` is O(1) occupancy (no per-pack pin
  script walk). Lookup wave names `decode=` / `precompute=` / `collect=`
  under `lookup_thr wave=`. BQ keeps a height→id map; load pack takes
  one feed collect, one `block_queue_pack_snapshot`, one inflight mark
  (stored hash vs feed; no happy-path `block.block_hash()`). Script
  steal is unchanged — decode stays on the lookup thread.

- **Docs remotes + lookup:** `origin` fetch is HTTPS, `pushurl` is SSH
  (`AGENTS.md`). `OPERATOR.md` lookup row includes the hard min 8000
  inputs. Living pointers use `block/mod.rs` / `structure_rule_tests.rs`.

- **Lookup wave min 8000 inputs:** do not publish a TipOnly layer under
  8000 Σ `tx.input` when more unresolved BQ heights can still join,
  including `ready=0` / load-frontier / unknown window. Last available
  thin wave still emits. Max remains 64000 inputs / 1080 blocks.

- **Core functional leftover-P2P.** Official unmodified
  `p2p_initial_headers_sync.py` and `p2p_compactblocks.py` are `run`
  (33→**35**). Initial `getheaders` goes to one `NODE_NETWORK` peer
  until the tip is within 24h; each new block INV may add one extra
  peer; headers-download timeout disconnects a stalling peer unless
  whitelist `noban`. BIP152: tip INV is `MSG_BLOCK`; `sendcmpct(1)`
  announces `cmpctblock`; getdata type 4; getblocktxn depth 10;
  compact getdata depth 5; OOB getblocktxn disconnects; HB max 3
  with 2 inbound + 1 outbound fill slots; cached-invalid child
  compact is `bad-prevblk`; a second failed `blocktxn` disconnects.
  v2 length-prefix reject logs `V2 transport error: packet too large`
  and disconnects; unknown short/long type logs and stays connected
  (`*other*` raw size). `getnettotals` counts raw TCP when a session
  has `WireBytes`. `p2p_invalid_messages.py` stays skip at inbound
  `sendaddrv2` (`:188`). Q-41 is 35/267.

- **Script steal claim + join:** `rbtc-scripts-*` claim a published
  wave snapshot (`ArcSwap`) instead of locking `WAVES` per job;
  steal is **32-wide chunks** (`in_wave` = in-flight chunks, AcqRel).
  After feed-ahead submits N+1, scripts join blocks instead of
  `recv_timeout(200µs)` for the rest of N. `script=` is still
  verify/`wait_done` wall, not the poller.

- **Confirm structure one-pass + lookup stash:** `TxPrecompute::from_tx`
  (txid + wtxid + weight + BIP143/BIP341 common SHA256 midstates) lives
  on Query. Lookup decodes each BQ height once, promotes to decoded-only
  (drops raw; `bytes()` keeps `max(payload, decoded)` charge; one mutex
  per wave), and load pack / structure reuse `Arc<Block>` + pres.
  Script jobs carry that pres (no job `from_tx` / `finish_spent`;
  WitnessV0 does not rehash per CHECKSIG). `SighashCache` is lazy
  (P2WPKH does not construct one). Stamp loads published/recent once
  per pack (`TxidHasher` on remaining txid maps); lookup keep uses a
  height `BTreeSet` (`range`, not `lo..=hi` / `list_meta`). Assemble
  confirmed-parent skips `validate_header` after the MTP walk; one
  `pending_spent` set; assemble clocks flush once per block.
  `ibd: sizes` adds `bq_dec=`. BIP143 P2WPKH/P2WSH / interpreter consume
  those midstates. `stamp_sub` adds `struct_txid=` / `struct_walk=`.
  rust-bitcoin remains the test oracle. Taproot still uses `SighashCache`.

- **Assemble meters and maps:** prevout path counts flush once per block
  (no per-input `Instant` / atomics). Same-block outs use `txid_index`
  (`TxidHasher`); pack `pending_creates` is `txid → fk`. `ibd: perf`
  assemble tokens stay; `us/in` is still `ASM_PREVOUT_NS / ASM_IN_N`.

- **Core functional field leftovers.** Official `rpc_net.py` stays
  skip: dual-connect `getconnectioncount` now counts inbound+outbound
  PeerHub sessions; `getpeerinfo` emits `last_block` /
  `last_transaction` / `minfeefilter`; `addnode` is `manual`; nodes
  send/record BIP133 `feefilter`; `getblockchaininfo` has tip `time`
  and `mediantime`. First remaining official fail is pre-version
  `getpeerinfo` (`rpc_net.py:138` — v1 magic / v2 `wait_for_new_peer`).
  Inventory still **33 run**. Q-41 table matches 33/267.

- **Store IoCtx:** head-resolve / identity / idx page fill share one
  `IoCtx` (`held` session or standalone). Crate-private
  `probe_candidates_batch_{open,sealed_hot,cold}_on_session` twins are
  one `probe_candidates_batch_wave`. Machines still hold TLS; nested
  `with_thread_local` still panics. Public `*_on_session` wrappers remain.

- **IBD write sample nest:** `IbdPerfSample.write` is a `WriteStageSample`
  of the eight inventory tokens (`class_a+ensure+struct+class_c+sh+spend+tweaks+tip_gc`).
  `write=` still equals `write_stage_ms`. INFO/DEBUG token strings unchanged.

- **Recent-create identity ring:** write publishes `txid → (create_fk,
  body_range)` after Class A + idx. Load stamp probes it after published
  live-union and before leftover TipOnly. Height-FIFO expire is
  `2 × soft_confirm_window` (floor 256). Identity only — no outs / not a
  process pin FIFO. `ibd: perf` adds `recent=` / `recent_ms=`; `ibd: sizes`
  adds `recent=Nh/Nk≈NMiB`.

- **Stamp identity union:** load/plan stamp no longer accepts a BQ-ahead
  hits map. Facts come from in-flight → published `live_union` →
  recent-creates → TipOnly.
  Deleted `BqParentHits` and `confirm_wire_lookup_stamp_with_hits`.
  Pin denserels read only `ParentPinStamp` (no `plan.external_parent_*`
  fallback). S0 plan and plan=None rehydrate share
  `stamp_external_parents` (query). `archive_plan_batch_from_store` no
  longer takes a parent-store argument — pstore is outs, not create_fk.

- **Core functional Wave D leftovers.** Official unmodified
  `interface_rpc.py` and `mempool_reorg.py` are now `run` (33 inventory
  run names). HTTP JSON-RPC 2.0 batch, notifications (204), and
  version/HTTP status dialect match Core v31.1. `getnettotals` sums live
  peer byte counters. Mempool GetData follows Core `info_for_relay`
  (entry sequence < last INV); reorg-reaccept uses sequence 0 so
  disconnected-block txs are servable without INV, and a later regular
  submit of the same wtxid is `notfound` until announced.

- **`ibd: perf` load/script tokens:** `load=` is pin+assemble only.
  `load_thr pack/stamp/pin/asm/prune` is the load OS thread (leftover
  TipOnly is `stamp=`; in-flight drop after scriptq is `prune=`). `script=`
  is verify ns (`jobs=`/`skip=`), not submit-to-join. `lookup_thr keep=`
  times live-union splice.

- **Store completion session:** `IoSession` backends — Linux `io_uring`
  (default), portable `RBITCOIN_IO=pool` (Darwin default), Windows IOCP.
  Spend-annotate, head-resolve, and bulk fill stay multi-stage machines.
  kqueue / POSIX AIO / `dispatch_io` are not file SQ/CQ rings.
  `RBITCOIN_IO=pread` still disables the session.

- **Confirm parent identity:** lookup prepends one `IdLayer` per resolve
  wave (`lo..=hi`) and `Arc`-bumps the chain head (`PublishedIds`). Get
  walks the chain (txid identity hasher; no union `reindex`). Drop is
  splice when no height in the span remains on the BQ. While `ready` is
  over half the 1-min BQ window, lookup holds short waves so it does not
  mint one layer per newly fetched block, unless the first unresolved
  height is in the load-facing half of that window (O(1) vs `path_lo`). Disconnect stores `None`
  immediately. `pin_txid=` counts published-union hits. IBD lookup
  TipOnly-resolves up to **64000** inputs (include-overshoot) or **1080**
  blocks per wave (8× load's 8000-input cap; ~1 week of 10-minute blocks).

- **Head resolve identity:** each probe wave fills `txid.body` in two shots
  (first four cands, then the rest if still unfinished). A connected win
  skips the tail. Sealed-hot probes only unfinished keys, same mask as cold.

- **Confirm pin outs:** `ArchiveWritePlan.external_parent_outs` and
  `ensure_external_parent_denserels_from_plan` are gone. IBD pin is
  `pin_for_wire_batch` (in-flight / same-batch / pstore adopt / cold
  range). Plan keeps ranges+txids until `freeze_after_pin`.

- **One SH durable dialect.** Incremental creates go to ingest OA (then
  sealed `SHSR` ovf). Live OA main / `ShOverflowStack` writes are gone.
  Leftover OA at `scripthash.head` or non-`SHSR` `ovf/NNNNNN` refuses
  open — wipe `store/scripthash*` and restart with `--shindex`.

- **`getblockchaininfo` disk / progress:** `size_on_disk` is a walk of
  store file lengths (plus cold seqsigwit when split). `verificationprogress`
  is `blocks / headers` (1.0 when headers is 0), not a dummy 0.5 / 1.0.

- **No soak program.** Signet-first remains ordinary run advice. Q-35 is
  won't-fix. Docs no longer title a gated “soak” checklist.

- **SH on/off:** COMPAT and README point at the OPERATOR cost table.
  Disable-after-on leaves SH files on disk; tip follow stays up.

- **Electrum `electrs` UA + versions:** COMPAT documents why
  `server.version[0]` contains `electrs` (Cake `getNodeIsElectrs()`).
  README no longer hardcodes `0.1.0`; shipped strings stay
  `workspace.package.version`.

- **Quality:** **Q-47** closed (honest chaininfo). **Q-48** is BIP331 when
  rust-bitcoin grows the types — no private `rbtpkg` stand-in.

- **COMPAT GBT:** template RPCs (`getblocktemplate` / `getmininginfo` /
  `prioritisetransaction`) are shipped. COMPAT no longer lists GBT as
  never. Stratum / wallet keys stay non-goals.

- **Head resolve is three waves, no rank rounds.** Probe+identity is
  open, then sealed ages 1..=3, then sealed age ≥4. Each wave fills
  `txid.body` in two shots (first four cands, then the rest if still
  unfinished) and walks newest-first (fence-connected wins). Sealed-hot
  and cold probe only unfinished keys. Unconnected identity still
  continues to later waves. TipOnly still strips unconnected at the end.

- **Leftover probe dump.** A leftover miss (load leftover, not lookup /
  BQ-ahead TipOnly) logs hop + every cand (`txid.body` prefix, match,
  rel/abs fk) once. The reject line adds `diag=1`.

- **Quality reaudit (2026-08-17).** [`docs/quality.md`](docs/quality.md)
  Open list re-ranked. Q-37 (suite ≤3 min) closed on CI `test` ~85 s.
  Won't-fix: CODEOWNERS, crates.io publish, rustdoc site, structured
  logs, tier-C in default CI. New: honest chaininfo disk/progress
  (**Q-47**), BIP331 rust-bitcoin types (**Q-48**), v2 peer discovery
  (**Q-49**).

- **Withdrawn: open `tx.head` page seqlock (#82 / #84).** Leftover misses
  are old parent txids with a long hop of cands (`miss_on=body`, ~25–34).
  A torn old/new page still holds those occupants; seqlock cannot explain
  that miss. The 250 ms odd-page `Corrupt` aborted lookup waves and dumped
  more work onto leftover. Per-page `AtomicU32`s are gone; insert is again
  sole-writer page-coalesced `pwrite`.

- **Tests assert behavior, not the repo.** Default-suite tests no longer
  `include_str!` production sources or `CONTRIBUTING.md` to grep
  identifiers. Query open leftover-strong repair is pinned by
  `Query::open_or_create` reopen. CONTRIBUTING principle 8.

- **Documentation map.** [`docs/README.md`](docs/README.md) is the only
  index (one audience, one start file; one fact, one owner). Coverage
  policy lives in `TESTING.md`. Schema 17 freeze tables live in
  `SCHEMA.md`. Confirm start states live in `docs/invariants.md`.
  Most-work reorg rules live in `docs/architecture.md`. `AGENTS.md` is
  the slim harness contract. Removed `COVERAGE.md`,
  `docs/store-format.md`, `docs/startup-states.md`,
  `docs/design-ibd-most-work-reorg.md`, and `docs/future-features/`.

- **Source-code comments are a smell.** `CONTRIBUTING.md` now states that
  a comment restating *what* the next code does, *why* it exists, or a
  *weird* approach usually means names, signatures, or the library fit
  are unclear. Most `//` comments should not exist; remaining ones name
  an invariant, protocol, `SAFETY` requirement, or library quirk. First-party
  production sources were cleaned to that bar.

- **Core functional Wave D.** Future-tip load abort (Core 2h
  `MAX_FUTURE_BLOCK_TIME` vs `-mocktime`). `getblock(verbose=2)`
  `scriptPubKey.address`. `getrpcinfo.active_commands` + `logpath`.
  Official leftovers stay skip with first-failure analogs:
  `rpc_blockchain` missing `time` (`:157`), `rpc_generate` `combo()`
  (`:55`), `interface_rpc` JSON-RPC 2.0 batch (`:151`),
  `rpc_getblockfrompeer` method (`:69`), `mempool_reorg` unannounced
  getdata (`:94`), `rpc_net` dual connections (`:100`). Inventory still
  **31** `run`.

- **Core functional Wave C.** Official unmodified
  `p2p_sendheaders.py` and `p2p_compactblocks_hb.py` are now `run`
  (31 inventory run names). Header announce follows Core
  `pindexBestHeaderSent` (inv after a large reorg until the peer
  catches up; getblocks does not resume). Block bodies are requested
  from header announcements or getheaders replies, not from inv.
  Unrequested anti-dos:
  minwork header skip, weaker forks stay headers-only, missing parent
  header disconnects, 288-height window. `p2p_unrequested_blocks.py`
  / headers-sync / `p2p_invalid_messages.py` / `p2p_compactblocks.py`
  stay skip with first official-failure analogs. Compact **filters**
  stay skip.

- **Core functional Wave B.** Official unmodified
  `mempool_unbroadcast.py` is now `run` (29 inventory run names).
  Unbroadcast set persists across restart; `mockscheduler` re-INVs it.
  GBT/submitheader field zoo, `-blockversion` / `-blockmintxfee`, and
  GBT sigops shipped. `mining_basic.py` stays skip (first remaining
  official failure is `test_block_max_weight` empty mempool /
  reserved-weight). `rpc_net.py` / `rpc_getblockfrompeer.py` /
  `rpc_blockchain.py` stay skip with first-failure analogs.

- **Core functional Wave A.** Official unmodified
  `feature_dersig.py` / `feature_cltv.py` / `p2p_ping.py` /
  `feature_minchainwork.py` / `tool_rpcauth.py` are now `run` (28
  inventory run names). Compact block filters stay skip.

- **Core debug.log campaign (Step 21).** BIP34/66/65 outdated `nVersion`
  is `bad-version(0x…)`. Connect script fail logs
  `Block validation error: …` (`SIG_DER` / five CLTV parens).
  `testmempoolaccept` emits `reject-details`. Ping/pong logs Core
  `Short payload` / `Nonce mismatch` / `Nonce zero` / `ping timeout`
  and `getpeerinfo` RTT fields. Confirming an unbroadcast local tx
  logs Core's removal line. V2 unknown type and redundant version
  log the `p2p_invalid_messages` needles.

- **Height fence extend is fail-closed.** Missing or empty `header_txs` for
  the header is `Corrupt`, not `Ok` with a live `height_of` hole (TipOnly
  leftover miss that restart rebuild then heals). Confirm publishes the
  fence run **before** `confirmed[]` so a failed extend cannot leave tip
  ahead of `height_of`.

- **Invalidate evicts immature coinbase spends.** `QueryUtxoProvider`
  now ORs the input-null coinbase signal with first-in-block, so
  `evict_after_reorg` sees `ImmatureCoinbase` after `invalidateblock`
  drops tip below maturity. Creates whose Class A height is above tip
  are not chain coins, so children of a reorged spend leave too.
  Re-accepting a disconnected parent wires edges to children that were
  already live (`ancestorcount` 2).

- **`-minimumchainwork` is live on P2P.** Below the floor: stay in IBD
  (also if tip age > 24h), do not announce blocks, ignore inbound
  `getheaders`. Tip-follow still runs so later blocks can raise work.
  `getblockheader` / `getblockchaininfo` report real header `chainwork`
  (regtest 2 per block), not `""`. Download (getdata/accept) waits until
  the peer's best-known path meets the floor.

- **IBD leftover miss names the table:** stamp reject lines include
  `miss_on=head|body|idx|fence` and `miss_cands=` so a TipOnly miss is not
  read as a bare missing prevout (`body` is `txid.body` identity).

- **Load pin hygiene (scriptq feed).** Sparse need-vouts are binary-searched
  (sorted decode outs). Stamp maps move off the plan (`take_from_plan`)
  instead of cloning two ~100k U64Maps. Archive bind is one walk
  (in-flight → pin_txid → BQ → TipOnly). `pin_txid` is one Weak-map lock
  per pack (`bulk_lookup_txid`), not one mutex per remaining prev_txid.
  Load pin no longer `tx_spent_range_batch`s the parent set — write
  `ensure_spend_abs_layouts` is the sole `spent.idx` stamper. IBD
  `pread_skip` on write may drop; `scriptq` is the customer. Leftover
  TipOnly vs BQ leakage is still a host spike (no pending map, no
  soft-requeue).
- **io_uring harvest is fail-closed.** Unmatched/duplicate CQEs, leftover
  undrained SQEs, CQ overflow, and identity-without-idx-range are
  `Corrupt("invariant: io_uring …")` / `idx range missing after identity`,
  not a quiet TipOnly `MissingPrevout`. Distinct `user_data` kinds + epoch
  so a leftover probe slot cannot complete an identity pread. Spend
  annotate drains before slot buffers drop. Pwrite unfilled ops fail
  closed to libc retry. Uring resolve no longer swallows Corrupt into
  pread (ring-unavailable still falls back).

- **Mempool block connect evicts conflicts:** a confirmed block that
  spends a mempool tx's inputs (without including that tx) drops the
  conflict and its descendants. `wallet_txn_*` reorgs need this.
- **Mempool accessors:** `getmempoolancestors` / `getmempooldescendants` /
  `getmempoolfeeratediagram` / `submitpackage` / `gettxspendingprevout`.
  `-limitclustercount` / `-limitclustersize` overlay the live graph
  and survive `maybe_compact` rebuilds. Cluster overflow is
  `too-large-cluster`. `getmempoolinfo.optimal` is true (we linearize
  on insert). `sendrawtransaction` of a live mempool tx returns the
  txid (Core no-op), not `-26 txn-already-in-mempool`.
- **GBT proposal:** Core reject needles without writing UTXO / requiring
  PoW. `submitblock` maps `high-hash` / `prev-blk-not-found`.
- **BIP152 / inbound:** handshake `sendcmpct` is v2 low-bandwidth;
  HB (`send_compact: true`) is selected when we accept a tip from the
  peer (max 3). Announce compact with coinbase prefill. `getpeerinfo`
  reports `bip152_hb_to` / `bip152_hb_from`. Feeler outbounds send
  `relay=0` and close after version. Empty-locator `getheaders` is a
  single-hashstop request.

- **No leftover pending map.** Parent identity is in-flight until
  drain-fk **and** fence after pin + scripts handoff (n−1 outs).
  Prune-after-bind dropped those outs before pin (mainnet 187
  `load parent without body_range denserels`). Fence alone dropped
  layers during `tx.head` seal (269204 leftover 1121/1120).
  Disconnect drops in-flight layers at that height. Header-cache GC
  polls store tip every load pack. Store `PendingHeadInserts` is a
  write-local drain `Vec`. Not a leftover soft-requeue.

- **`tx.head` insert has no mmap-era CPU fence:** `insert_many` / page
  probe no longer `SeqCst`/`Acquire` fence. Tables are fd `pwrite`/`pread`;
  visibility is the syscall and `published_len` Release. VarTable seqlock
  and Class C `sync_data` are unchanged. Not a leftover-prevout fix.

- **Pending `tx.head` snap lives until insert and fence:** drain
  inserts head for probe; `forget_if_fenced` skips still-queued keys.
  Write forgets after `drain.join()` *and* `height_fence_extend` — not
  from Class C while insert is in flight. Fence-first (early IBD huge
  packs) dropped pending before `tx.head` published (`67438`
  leftover_n=11 hit=4). Drain-first hole was `327331` leftover_n−1.
  No leftover soft-requeue — union miss stays Corrupt.

- **IBD lookup wave select is one BQ lock:** unresolved heights come from
  `block_queue_unresolved_heights` (in-entry `resolve_complete`, capped).
  The old `list_meta` + per-height `is_resolve_complete` scan was O(n²)
  at a few thousand queued bodies (`lookup_thr other=` pegged at ~140k).

- **IBD connecting search only from a competing tip+1:** `consider` no
  longer walks `max_ordered`. A linear tip+1 (parent is the tip) is a
  download hole, not a fork. Most-work search still runs when tip+1's
  parent is some other known header.

- **IBD connecting search needs a connected LCA:** a capped ancestor walk
  from a far header-only horizon (early IBD, tip at a few thousand, headers
  at `max_ordered`) is not a disconnected fork. The old `!has_block(join)`
  shortcut treated that mid as a disconnected fork and getdata-stormed
  32 connecting hashes. Real forks still search when the join is on the
  best chain.

- **Tip-follow stale redial:** a persistent 60s interval plus the 5s
  `tip: perf` wake now run the extra-outbound check. The previous one-shot
  sleep in the same `select!` was reset by every perf/RPC tick, so a node
  that lost its last follow peer (mainnet 962723) never redialed.

- **Class A idx rolls:** each stem (`txout` / `seqsigwit` / `spent`) rolls its
  own idx at the soft span. SeqSigWit no longer forces hot idx splits.
- **`strong_tx`:** always L2 (1 bit/fk). `RBITCOIN_CLASS_C_INRAM_MAX_MB`
  still caps `confirmed` / `header_txs_*` only.
- **Schema 17 freeze note:** [`SCHEMA.md`](SCHEMA.md)
  (hot set, widths, kinds without wipe, what forces 18).

- **`getdeploymentinfo`:** buried `bip34` / `bip66` / `bip65` / `csv` /
  `segwit` / `taproot` from `ChainParams` (including the activation-height
  overlay). `active` is Core `DeploymentActiveAfter` (next block). No BIP9.

- **Confirm overlay:** `-testactivationheight` changes BIP68/CSV/CLTV/DERSIG
  and BIP147/WITNESS (with `segwit`) on the same `ChainParams` confirm uses.

- **Confirm reject log:** BIP113 uses the same `bad-txns-nonfinal` needle as
  BIP68. Script-flag rejects emit Core `block-script-verify-flag-failed (…)`
  on the receive path (P2P / `submitblock`).

- **`scantxoutset`:** `raw(script)` uses `--shindex` `scripthash_listunspent`
  when the index is on; otherwise Class A txout + spent. Never reconstructs
  every block.

- **Block selector:** `generate*` includes mempool txs via
  `TxGraph::select_block_txids` (best-chunk order, parent-before-child,
  block-weight cap). Same helper will feed `getblocktemplate`.
  Chunks are prefix-maximal feerate (cheap parent + hot children stay
  together; a cheap descendant does not dilute a hotter prefix).

- **`getblocktemplate` / `getmininginfo`:** template from the selector on
  every network. `rules` must include `segwit`. Proposal validates without
  connecting. No BIP9 testdummy version bit. `longpollid` waits for a new
  tip or a mempool/priority update (same production template).

- **`prioritisetransaction`:** additive i64 sat fee delta by txid (even if
  not in the mempool). Dummy must be 0. Selector / generate / GBT rank by
  modified fee; non-positive modified fee is not mined. Min-relay and RBF
  use the incoming modified fee. Mined txs drop the delta.
  `getprioritisedtransactions` reports the map.

- **`-persistmempool=0`:** start with an empty live set (do not reload the
  durable sidecar). The flag was already parsed; it now takes effect.

- **Mempool BIP68:** confirmed inputs use the parent create MTP (not 0).
  `getblockheader.mediantime` is real MTP.

- **`submitheader`:** same `ensure_header` path as P2P headers. Header-only
  children show up in `getchaintips` as `headers-only`. `getblockchaininfo.headers`
  is the best known header height. `invalidateblock` of an unknown hash is
  Core `-5 Block not found`; after invalidate the next most-work fork is
  applied. `preciousblock` breaks equal-work ties only (not less work).
  `generatetodescriptor` accepts `addr(ADDRESS)#checksum`.

- **`getchaintips`:** active tip plus losing `valid-fork` (archive after
  reorg) and held never-confirmed `valid-headers`. Hashes only — not a
  block index.

- **Mempool RPC graph fields:** `getmempoolentry` / verbose `getrawmempool`
  ancestor and descendant counts (and size/fee sums) come from the cluster
  graph, not stub `1`. `getmempoolinfo.unbroadcastcount` and per-entry
  `unbroadcast` track `sendrawtransaction` until a peer `getdata`s the tx.
- **`rbitcoin-cli`:** cookie / `--rpcuser` HTTP client for the documented
  JSON-RPC subset (plain HTTP, same as the node).
- **`--maxinbound`:** passed into `P2PNode` as a field. `RBITCOIN_P2P_MAX_INBOUND`
  is parse-time input only (no `set_var`).
- **`getnetworkinfo` / `getmempoolinfo`:** `version` is rbitcoin (`0.1.0` →
  `100`); `localservices` match advertised flags; `maxmempool` is the hub
  weight budget.

- **Schema 17 (durable) — wipe the datadir and redo IBD.** Opening a
  store that already has Class A creates (schema 15/16 16-byte meta /
  9-byte spent) or leftover `key_len=32` SH runs is refused. Empty
  Class A still soft-opens. This is meant to be the last full-datadir
  reindex for the Class A / B / C layout; later work (seqsigwit Δfk, a new
  consensus script kind) would be schema 18 and should not require
  another wipe of `txout` / `spent` / heads. Layout in 17: SH runs
  unique `(scripthash, create_fk)` at `key_len=40`; megakey pages are
  uleb fk0+deltas; thin LAYOUT17 `txout` meta; script kinds 0–9; 8-byte
  spent slots; overflow is `spent.ovf`; reserved seqsigwit bits 4–7 and
  spent flags other than `MULTI_SPENDER` are Corrupt. Leftover
  `archive_epoch`, `store/wire`, and single-file `sp_tweaks.idx` /
  `sp_tweaks.body` are unlinked on open. Tweaks (when `--sptweaks`) are
  segmented dirs: tip-only `off:u32` (no `header_fk`), original `0`/`33`
  body, new `NNNNNN` pair when the next body start would exceed `u32`.

- **IBD lookup is BQ-ahead TipOnly `head_fk`:** the lookup thread resolves
  external parents for at most **8** ready body-queue heights in one
  `get_fk_by_txid_batch` wave and attaches hits on the BQ record. Load claims
  only resolve-complete heights (soft **8000** inputs, typically 1–3 dense
  blocks — not a ~32-block pack) and stamps from those hits plus a leftover
  TipOnly `tx.head` for parents not in live caches (almost all open head; the
  rest ages ≤3 sealed). No `TipThenAny` last-chance on the confirm path.
  One-shot `accept_branch` / `confirm_wire_run` still stamp in-process with
  TipOnly. Progress/sizes print **`ready=`** (BQ resolve-complete count), not
  a fake `loadq=n/8`. Load leftover head is `leftover_n/hit/ms/pend/cdf`;
  lookup wave wall is `lookup_thr wave=`.

- **Confirm write path:** Class C `strong_tx` flush already wrote only the dirty
  suffix — now pinned. Class A `txout`/`seqsigwit`/`spent` bodies submit as one
  `pwrite_batch` wave. `tx.head` insert is write-behind (page-grouped drain
  overlaps structural/Class C); resolve hits a pending txid→fk map until drain.
  Crash-open backfills a lagging head from Class A.
- **`ibd: sizes` residual:** `fuse8=` / `open_keys=` / `class_c_l2=` enter
  accounted. Sealed fuse fingerprints (~9 bits/create) were the ~1.6 GiB gap
  at 1.42 B creates — see [`docs/ibd-memory.md`](docs/ibd-memory.md).
- **Agent delivery:** plans land on a worktree topic branch as many small
  commits and **one PR**. Full workspace test/coverage is GitHub Actions, not
  a local plan-end ritual; poll the PR to green. Musl install stays
  post-merge on `master`. Leave `origin` on SSH (operator auth); the App
  fetch/push uses an explicit HTTPS URL. See `AGENTS.md` and
  `docs/how-we-plan.md`.

- **Docs honesty:** root `/api.jsonl` is gitignored. SCHEMA `archive_epoch.wire_depth`
  is an unread leftover field (no tip wire ring). `page_rmw_pipelined` is
  documented as test-only. io-modality no longer describes a map hatch;
  OPERATOR densify is body-queue soft depth (no archive-queue cap).
- **Table flush:** `TableFile::flush` always `sync_data` after a dirty persist.

- **Docs Q-14:** [`docs/heads.md`](docs/heads.md) is the head-module glossary.
  Pipeline details stay in `concurrency.md`; architecture / OPERATOR / AGENTS
  link instead of restating. SCHEMA tree uses `tx.head/` (not flat names).

- **Lookup stamp:** consult live `PipelineParentStore` by prev_txid before
  `tx.head` (`pin_txid=` / `pin_txid%` / `pin_txid_ms` / `head_n` /
  `us/pin_txid` on `ibd: perf`). Remaining head `txout.idx` fills are
  page-grouped on the held resolve session. `pin_hit%` is adopt/plan
  reuse only (this-window range-fills stay `pin_new`).

- **Schema 16:** drop `tx_height.body` (~5 GiB). Create height is a resident
  fence from `confirmed[]` + `header_txs_*` (O(blocks), RAM bsearch). Reorg
  holes return unconnected. Schema 15 stores soft-open (unlink leftover file).
  Old binaries refuse 16 (they still write `tx_height`).

- **Script pool:** `try_for_each_parallel` steals on process-wide
  `rbtc-scripts-*` workers (no per-batch `thread::scope`). Confirm phases run
  on two `rbtc-script-coord-*` threads so a steal worker is not blocked inside
  the phase. Pool wait uses a condvar deque (not `recv` under mutex).

- **`--sptweaks` during IBD:** Direct confirm no longer write-throughs the
  thin BIP-352 index (it was 50–80% of fat-era write). After tip, SH
  materialize (if `--shindex`) then a sequential backfill to live tip;
  Tip write-through only when `height == next_height`. Restart resumes
  from `next_height`.

- **Schema 15 Class A split:** `txout.body` (outs) + `seqsigwit.body` (ins+witness)
  + `spent.body` (9 B×n_out). Packed `tx.body` with creates is refused. Pin/SH
  read outs only; annotate RMW is `spent_off+9×vout`. Working-set census in
  [`SCHEMA.md`](./SCHEMA.md).
- **Schema 15 Class B SH:** geometric slabs + megakey pages; sealed
  sorted+idx main (**no** main fuse); global ingest OA; sealed ovf keeps
  fuse8. Tip lookup is overflow (ingest + ovf fuse) then main. Open
  rematerialized SHSR shards via an OA stub; sealed ovf files are not
  opened as OA. Unlink writes the home `locate_head` found. Cold bulk
  streams packed recs (no per-shard OA image). Page-era durable SH is
  refused. The OA global `scripthash.head.fuse8` builder is gone.
- **Electrum / RPC:** skip O(mempool) API walks; overlap Electrum dispatch;
  thin `--sptweaks` serve is idx→body uring, not a packed span.
- **Electrum `server.version`:** first element is `rbitcoin-electrs <ver>` so
  Cake Wallet’s `getNodeIsElectrs()` will probe `blockchain.tweaks.subscribe`.
- **CLI-first config:** `--maxinbound`/`--maxconnections`, `--conf`,
  Core-like aliases (`--assumevalid-height`, `--maxmempool`, `--chain`).
- **Tip-follow logging:** every accepted tip block logs Core-like `UpdateTip: …`.
- **Fee snapshot / mempool APIs:** published fee table and mining chunks so
  Electrum/Esplora estimates do not block accepts (R-01–R-04).
- **Quality gates:** `cargo deny` on PR (Q-20); coverage uses prebuilt
  `cargo-llvm-cov` (Q-22); `scripts/sbom.sh` emits CycloneDX from Cargo.lock.


### Fixed

- **Fuzz CI nightly:** `scripts/fuzz-run.sh` / `fuzz.yml` set
  `RUSTUP_TOOLCHAIN=nightly` so `rust-toolchain.toml` 1.95 cannot feed
  cargo-fuzz (`-Zsanitizer` is nightly-only).

- **SH materialize last page:** megakey chunking sizes the last extent page
  for the `ver=2` 24 B header (4072 B stream), not the `ver=1` 4088 B cap.
  A key whose delta stream sat in 4073..=4088 B overflowed
  `scripthash page pack: entries exceed page capacity` and aborted bulk
  materialize.

- **Script pool wake:** idle `rbtc-scripts-*` workers `park` with an epoch +
  `unpark` permit (wave publish / detached job). A worker that misses steal
  and parks after the wake still runs the work. Jobs mutex stays the
  detached-job queue only.

- **Script steal last-chunk:** `in_wave` increments before `next.fetch_add`,
  so `is_complete` cannot free wave ctx under a claimer about to `apply`.
  A lost claim decrements `in_wave` and re-checks completion.

- **Darwin / Windows smoke:** schema 17 dir-variant SH body is
  `scripthash.body/NN` + `scripthash.ovf/body`. Snapshot jobs now accept
  that layout (legacy file body still ok). Default `--datadir` is
  `Path::new(".").join("datadir")` so Windows does not mix `./datadir\store`.

- **Lookup wave at-least-unless-tip:** the 8000-input floor still
  holds a thin *far* layer while more BQ heights can join, but a
  single block at store tip+1 emits so load can take it.

- **IBD most-work rewind:** a heavier header branch (resume sibling
  fork, competing tip+1, or BadPrev) disconnects to the LCA and the
  normal confirm pipeline extends the winner. Gather-then-`accept_branch`
  could not converge: awaiting was overwritten, `HELD_CAP=32` evicted
  mids, and lookup stamped disconnected BQ heights (`…f972` @ 961635
  while tip stayed on the loser).

- **IBD BadPrev / fork child at tip+1:** work-path slots are first-wins
  and prev-anchored. After `take_raw`, Reject carries the wire so
  CompetingPath still classifies; `lookup_taken_hi` rewinds to tip;
  the losing slot identity is evicted (not `mark_missing` / re-get
  the same hash). Reorg apply clears the path suffix.

- **Tip-hole / densify / receive share one in-hand rule:** confirmed,
  matching BQ hash, or `H ≤ lookup_taken_hi`. Taken loadq heights are
  not fetch holes and do not re-getdata or `mark_pending`.

- **Lookup walk after loadq take:** `block_queue_unresolved_heights`
  starts after `lookup_taken_hi`. Taken BQ rows are not a fetch hole,
  so lookup can fill loadq ahead of tip. A missing height *above*
  that high-water still stops the walk.

- **Windows / Darwin store smoke `--release` compile:** `take_raw_clone_n`
  and the raw-clone meter are `cfg(any(test, debug_assertions))`. Native
  `cargo test --release -p rbitcoin-store --lib` (windows.yml / macos.yml)
  compiles the whole test crate; the meter stays off in production
  `--release` node builds.

- **Windows store create (os error 87):** table files open
  `FILE_FLAG_OVERLAPPED` for IOCP. `TableFile::create` / `open` / trailing
  header used std `Write`/`Read`/`Seek`, which call `WriteFile`/`ReadFile`
  with a NULL `OVERLAPPED` and fail with `ERROR_INVALID_PARAMETER` on the
  first file (`scripthash.body`). Header IO is positional `IoHandle`
  pread/pwrite; grow uses `SetFileInformationByHandle`. IOCP associate no
  longer treats every 87 as success (tracked same-port rebind only).
  `windows.yml` / `macos.yml` smoke `TableFile` create/open and
  `--smoke` until `store/scripthash.body` exists. Darwin zips are ad-hoc
  `codesign -s -` (not notarized).

- **Core functional proxy ports:** Esplora binds `rpcport+20000`, not
  `node_rpc+1`. Consecutive Core `-rpcport` values made the next node's
  internal RPC land on the previous node's Esplora (`HTTP 404` on
  `getblockcount` in multi-node tests).

- **`sp_tweaks` rolls a new 4 GiB body instead of dying at `u32` off:**
  mainnet backfill hit `store: corrupt record: sp_tweaks body exceeds u32
  off` once a single body crossed 4 GiB. Schema 17 keeps the original
  `0`/`33` records and stores only a per-segment `u32` start (no
  `header_fk`). The next put whose start would exceed `u32::MAX` opens
  `sp_tweaks.{idx,body}/NNNNNN`. Leftover single files are dropped;
  backfill regenerates.

- **SH bulk materialize heartbeats during a megakey:** status INFO only ran after
  `put_chain` (unique-key boundary). One scripthash can absorb tens of millions
  of creates with no key change — mainnet shard 1 went ~6.5 min silent
  (`keys≈36.6M→38.6M`, `creates≈92.7M→155.6M`) and looked stalled. The loop now
  samples the 10 s interval every 64 Ki recs of the same key and prints
  `pending≈` (in-progress chain) so `creates`/`pct` keep moving.

- **IBD tip no longer storms getheaders / re-admits:** already-known 1-header
  announces (inflight, BQ-pending, or height ≤ tip) stay off `ordered`. Empty
  `ordered` near the peer horizon marks `headers_done` instead of fanning
  getheaders to 4 peers every loop. That loop was ~1k INFO lines/s at mainnet
  tip and blocked catch-up complete → SH → tip follow. Mid-sync 292k re-admit
  of drained-but-still-needed headers is unchanged.

- **Disconnecting a confirmed block logs `DisconnectTip` at warn:**
  `Query::disconnect_tip` (every reorg / tip restore) emits
  `DisconnectTip: hash=… height=… tx=…` so leaving the best chain is
  never silent.

- **IBD searches connecting blocks for a heavier disconnected header chain:**
  if competing tip+1 does not meet the current tip, walk prev to the
  best-chain LCA and getdata the shortest prefix whose work beats the
  losing tip (then `accept_branch`). Do not wait for the dead fork to grow.
- **Leftover pending needs no fence; in-flight prune waits for fk span:**
  write-behind `pending_fk` is already a Class A identity — TipOnly leftover
  no longer requires `height_of`. In-flight drops a layer only when
  `covers_fk_span` of that pack's create fks (not fence max height).
  Mainnet **950545** `leftover_n=1752 hit=1751` after PR #37.

- **Class C open repair is a fence complement, not a full-bit walk:**
  `Query::open` revalidates the tip window first (last six heights now also
  require those `header_txs` runs to be all-strong), rebuilds the fence on
  shrink, then runs **one** `repair_class_c_above_tip`. Repair unstrongs holes
  between fence runs plus a short suffix (stop at a 64 KiB zero page) instead
  of `for_each_strong` + `height_of` on every set bit (~1.4 B visits × 2 on
  mainnet, ~1 minute pegged CPU even after a clean shutdown). Logs
  `class_c repair cleared= ranges= ms=` even when nothing is cleared.

- **In-flight prune is fence coverage, not confirmed tip HWM:** leftover
  TipOnly accepts a create iff `fence.height_of` is `Some`. `confirmed.set_many`
  publishes tip before `height_fence_extend`, and leftover held the fence lock
  across head IO — prune-on-tip dropped just-committed layers while TipOnly
  still saw the old fence. Open-head hits wiped; valid tip+1 blacklisted
  (mainnet **945952**, `leftover_n=3546 hit=2811`, age0=100, pend=0). Prune
  now uses `fence_tip_height`; leftover clones the fence before resolve.
  Occupied-HWM form of the same implication was **929462** / **931147** /
  **933474**.

- **In-flight prune is confirmed tip, not head occupied:** planned creates stay
  until `tip >= pack max_height`. Occupied/fence_max prune dropped tip-ahead
  parents after drain while leftover TipOnly still required `height_of` — valid
  tip+1 blacklisted (mainnet **929462**, **931147**, **933474**). Leftover
  remains connected-head only. Stamp reject logs `leftover_n/hit` for the fail
  pack.

- **Load leftover parents are TipOnly `tx.head`, not an invariant:** after the
  BQ wave, some externals remain (same-batch / in-flight / not yet in the
  wave hits). Treating those as `Corrupt("external parent missing BQ TipOnly
  hit")` rejected a valid mainnet block at 928640 and stalled IBD. Load now
  TipOnly-heads leftovers; a true miss is still unresolved (not TipThenAny).

- **Lookup nested io_uring on write-behind pending hits:** IBD
  `ibd-confirm-lookup` panicked (`nested thread-local io_uring`) when stamp
  resolved a parent still in the `tx.head` pending map — `record_range` opened a
  second TLS ring inside the plan machine. The window is long while drain
  **seals** a full segment. Pending hits now run **before** the plan
  `with_thread_local` (same serial `record_range` as before).

- **Tests:** head and `tx.idx` share one thread-local soft-span override.
  `HeadScale::test_with` pins tiny/mainnet without process-global `set_var`.

- **Head resolve 2-wave:** wave 1 is open + sealed ages ≤3 again. The spend-only
  DONTCACHE change had made `head_or_idx_segment_index` always false, so hot
  probed every segment and cold was empty. Unconnected hot hits still run
  wave 2 so `TipThenAny` / `TipOnly` can take a connected sibling in age ≥4.

- **Tests:** scripts-phase steal-worker pin records the coordinator thread on
  the handle (not a process-global name). Archive plan/commit wall stats sample
  under an exclusive lock so parallel `sample_and_reset` cannot steal the
  window. Head soft-span override is thread-local so a sibling
  `test_set_soft_span_bytes(0)` cannot reset another test's 48-byte roll
  window (`tip_then_any_connected_in_cold_beats_unconnected_hot`).

- **Findings 012–021** (fuzzamoto differential): identity/BIP30 cluster,
  tapleaf, compact-block, reorg drain — all closed with named regressions.
- **Mainnet BIP30:** skip the two Core `IsBIP30Repeat` overwrites (91842 /
  91880 hashes). Those coinbases were overwritten while still unspent, not
  fully spent. IBD `bad-txns-BIP30` at logged `@91859` was the first height
  of a write batch that contained 91880.
- **Electrum tweaks subscribe:** stream remaining heights as notifications
  and finish with Cake’s `{"message":"done"}`. A one-shot 8-height result left
  the scan isolate idle after `[restore, remaining, false]`.
- **Electrum `get_balance`:** unconfirmed delta uses the mempool scripthash
  index instead of store-resolving every live chain input. Empty Cake keys were
  ~1.5 s each on a mainnet mempool.


### Removed

- **Host forensics and cargo benches:** `examples/diag_*`, `dump_wit`,
  all `[[bench]]`, `rbitcoin-store-bench`, `freeze_benches`,
  `reader_contention`, `diag_tip961461`, and ignored page-group / SH-head
  wall microbenches. Default graph is product + suite
  (`scripts/check_default_targets.test.sh`). Host A/B is musl + `ibd: perf`.

- **Unused spend-annotate wrappers:** `Store::put_spend_batch_by_create` and
  `_ranged`. Confirm write is abs-meta only
  (`put_spend_batch_by_abs_meta_known`). `put_spend` / `put_spend_batch`
  (txid) stay for `connect_block` / archive commit.

- **`script_bench` facade:** detached script verify and fixture tests use
  `ScriptCheckJob` + `verify_scripts_pool` / `verify_job_all_inputs`.

- **`rbtpkg` P2P command.** Homegrown len-prefixed package inject is gone.
  Packages stay on RPC `submitpackage` and Esplora `POST /txs/package`.

- **`RWF_DONTCACHE`:** first-party flag, capability probe, and
  `dontcache_policy`. `spent.body` is its own file; evicting those pages
  does not protect `txout`. Uring machines stay.
- Unused Core-style `check_tx_standard` (admit is Libre only).
- Path-named IO backend aliases and always-true `class_a_append_uses_pwrite`.
- `crate_name()` / `smoke_crate_names` coverage theater.

- **Dead store APIs / duplicate benches:** refuse-only `TxTable::put` /
  `Store::put_tx` / `Query::put_tx`, `body_txid_at`, and
  `head_resize_in_progress`. Deleted `script_parallel{,_ab,_focus}` and
  `rayon_audit` (they duplicated `script_pool` / `script_hotpath`).

- **Zero meters:** `WRITE_STICKY` / `WRITE_DONTNEED`, `ASM_PREV_RES_*`,
  `pin_spent_ns` / `unpin_spent_parent_outs`, `archive_resolve_stats` alias,
  and mmap-half `sample_spend_*_ab_*` helpers.

- **Hash-only confirm:** `confirm_archived_*`, hash `confirm_load_phase` /
  `confirm_script_phase`, `wire_rebuild`, and `ChainHub::confirm_hash` /
  `confirm_run`. Confirm is wire-only (`confirm_wire_*`). Store fixtures
  `Query::connect_block` / `confirm_blocks_run` stay.

- **Archive queue budget:** uncharged `ArchiveQueueBudget` / `--archive-queue-mb` /
  `RBITCOIN_ARCHIVE_QUEUE_MB`. Densify is gated by body-queue soft depth only.

- **`rbitcoin-wire-cache`:** unused tip wire-format ring crate. Node no longer
  opens `{datadir}/wire`. Reconstruct + body queue + peer wire serve tip/reorg.
  On-disk `archive_epoch.wire_depth` bytes stay unread.

- **FdOnly ceremony / leftover ghost surface:** `TableAccess` / ignored
  `RBITCOIN_TX_HEAD_ACCESS` / bench `--access`. `ibd_io_policy` (always-false
  defer). Always-empty `denserels_from_packed_records`, test-only packed
  spender-rel helpers, unused `head_insert_many_sole`, no-op
  `ConfirmParentCache::from_env`. Unprinted `connect_prevout_stats` and
  always-zero `HeadResizeSizeSnapshot` shadow fields. Printed `ibd: sizes` /
  `ASM_PREV_*` unchanged.

- **Hash-load confirm twin:** `Query::load_confirm_parents`, ConfirmParentCache
  scan watermark, and `BatchFullBodies`. Confirm load is wire-only
  (`pin_for_wire_batch` + `load_creates_once`). Reconstruct always reads
  Class A from the store. Header plans stay for MTP.

- **Dead wrappers after archive-ahead / hash-confirm:**
  `confirm_wire_lookup_and_ensure_denserels`, `ChainHub::confirm_wire_lookup_phase`
  / `_pipelined_cold` / `confirm_scripts` / `is_archived`,
  `prepare_block_for_archive_ibd`, header `put_raw`/`rewrite`, unread
  `archive_epoch` mutators, fused `get_fk_and_outs_by_txid_batch`, always-false
  `txid.body` DONTCACHE and confirm load-retry hook, no-op
  `warm_scripthash_create_index`, always-true `IndexMode::uses_durable_spends`.

- **Ghost meters those paths fed:** plan `sticky_ns` / `head_dens`, unused
  `last_stamp`, `lookup_thr resolve=` (always 0). `last_plan_batch`
  leftover_n/hit stays for stamp-reject. Live leftover `head_fk` /
  `pin_txid` / leftover CDF stay.

- **Public archive-without-confirm:** `Query::archive_block`,
  `accept_and_archive_block`, and `ChainHub::archive_block`. Confirm is sole
  Class A (`archive_plan_batch_*` + `archive_commit_plan`). Crash / `plan=None`
  tests use `commit_class_a_only`. `Query::connect_block` stays as the cheap
  store fixture. Plan stamp is TipOnly; store `TipThenAny` remains for RPC.

- **Dead DONTCACHE / IO aliases:** head/idx probe no longer threads an always-false
  DONTCACHE flag. `sealed_age_from_index` lives with winner-age stats.
  Dropped `get_outs_denserels_by_range_batch`, `spend_meta_backend_next`,
  `load_needs_resize`, `HeadRole::Tx` / `RBITCOIN_HEAD_SLOTS_TX`, and
  `RBITCOIN_IO_URING` (`RBITCOIN_IO=pread` is the only pread hatch).

## [0.1.0] — 2026-07-26

### Experimental first public packaging

Initial **0.x** packaging of an experimental Bitcoin full node in Rust:

- Multi-peer IBD and tip follow over **BIP324 v2-only** P2P
- Relational Class A/B/C archive (reconstruct historical blocks; tip wire ring + tip durability after catch-up; store later fully map-free — see `docs/io-modality.md`)
- **Pure-Rust** consensus/script path (secp256k1 via rust-bitcoin only; no libbitcoinconsensus dual-eval)
- Confirm pipeline (load / scripts / write), Direct index mode during IBD, native scripthash + in-process **Electrum** after tip
- Libre-class mempool admission with script checks on accept; BIP152 v2 compact blocks and BIP339 wtxid relay on tip sessions
- Operator docs for **signet lab first** and **experimental mainnet** (default milestone skips scripts ≤ 840000)

### Documentation

- Architecture overview for unique store / IO / consensus design (`docs/architecture.md`)
- Security policy (`SECURITY.md`), this changelog, dual MIT OR Apache-2.0 licenses

### Notes

- On-disk schema is **unstable until 1.0** (reindex on incompatible changes).
- Completing a full mainnet IBD on an operator host is **out of band** for this
  release packaging; experimental mainnet remains lab-only.
- Workspace package metadata does not claim a public `repository` URL until one
  is published.
