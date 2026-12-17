# Node operations

## First hour (regtest)

One loop: mine a block, one Electrum RPC, one Esplora GET. This is **regtest**.
The default mainnet milestone skips historical scripts on the anchored header
path. Mainnet: [`mainnet.md`](mainnet.md).

Electrum and Esplora **start without `--sh-index`**. Address/scripthash history
needs it (fail closed otherwise). JSON-RPC is only there so `rbitcoin-cli` can
mine.

```bash
./target/release/rbitcoin-node \
  --datadir /tmp/rb-hour \
  --network regtest \
  --no-seeds \
  --sh-index \
  --rpc \
  --electrum-listen \
  --esplora-listen
```

In another terminal:

```bash
./target/release/rbitcoin-cli --datadir /tmp/rb-hour --network regtest \
  generatetodescriptor 1 'raw(51)'

python3 - <<'PY'
import json, socket
s = socket.create_connection(("127.0.0.1", 50001))
req = json.dumps({"id": 1, "method": "server.version", "params": ["rbitcoin-hour", "1.4"]}) + "\n"
s.sendall(req.encode())
print(s.recv(4096).decode())
PY

curl -s http://127.0.0.1:3000/blocks/tip/height
```

Expect: a generated block hash list, an Electrum `server.version` result, and
`1` from Esplora (tip height after the generate). More Electrum/Esplora surface:
sections below and [`COMPAT.md`](../../COMPAT.md).

## CLI (operator-first)

Routine knobs are **CLI / conf**, not required env vars. `rbitcoin-node` flags
are kebab-case (`--max-inbound`). Conf keys are snake_case (`max_inbound=`).

RPC auth is a unix socket (`--rpc`) or Bearer `{datadir}/rpc.token` (TCP).
`--rpc-cookie-file` additionally accepts a Core `username:password` cookie over
TCP. There is no `--rpcuser` / `--rpcpassword`.

Core names (`-maxconnections`, `-whitelist`, `-blocksonly`, `-minimumchainwork`,
…) are translated by the functional `bitcoind` shim only
([`docs/core-functional.md`](../core-functional.md)).

Clean smoke:

```bash
./target/release/rbitcoin-node --smoke --datadir /tmp/rb-smoke --network regtest
```

| Flag | Conf | Default |
|------|------|---------|
| `--datadir PATH` | `datadir=` | cwd `datadir` (`./datadir` Unix, `.\datadir` Windows) |
| `--datadir-cold PATH` | `datadir_cold=` | unset — append-only IBD files under `{PATH}/store`: `seqsigwit.*`, `txstat.*`, `input.*`, and (once created) `blockfilter.*` and `sp_tweaks.*`. The pin set stays in `--datadir` |
| `--network NET` | `network=` | `mainnet` |
| `--signet-challenge HEX` | `signet_challenge=` | default global Signet challenge |
| `--signet-block-time SECS` | `signet_block_time=` | 600; requires a custom challenge |
| `--listen ADDR:PORT[=onion]` | `listen=` | repeatable P2P bind. One bind with a specific IP and nonzero port can be marked `=onion` |
| `--no-listen` / `--listen=0` | `listen=0` / `no_listen=` | bind a loopback default; **off** = no clearnet P2P socket |
| `--listen-onion` | `listen_onion=` | **off** — publish a Tor P2P service via `ADD_ONION` (`{datadir}/onion/p2p.priv`); needs `--tor-control` and `--max-inbound` > 0 |
| `--no-discover` | `no_discover=` | discover **on**; flag off = no home-IP self-announce; P2P/wallet onions still listed |
| `--discover-from-peers` | `discover_from_peers=` | **off** — with no clearnet `--external-ip`, announce to outbound clearnet peers the IP each one reports reaching us at, at the listen port. Never to inbound peers, never over Tor, I2P, CJDNS or `--proxy`. Needs discover on and a non-loopback `--listen`; a loopback bind ignores it with a warning. `--no-discover` has no effect and nothing is logged |
| `--only-net NET` | `only_net=` | all nets; repeatable `ipv4` / `ipv6` / `onion` / `i2p` / `cjdns` |
| `--cjdns-reachable` | `cjdns_reachable=` | **off** — `fc00::/8` is unroutable until set; `--only-net=cjdns` requires it |
| `--connect ADDR` | `connect=` (repeatable) | seeds; `IP:port`, Tor v3 `.onion:port`, or `{52}.b32.i2p:port` |
| `--trust-peer ADDR` | `trustpeer=` | unset. One address, the same grammar as `--connect`. That address is the only dial target: no DNS or fixed seeds, no `--seed-node`, no peers-file dials, P2P listen off, `max-inbound` 0. A missing value, a second address, a different `--connect`, `--seed-node`, `--listen`, `--listen-onion`, or `--max-inbound` greater than 0 is a start error before the store opens. The same address also given as `--connect` is accepted. `addnode` / `addconnection` of any other address fails and names this peer. Consensus checks still run. Warn-and-apply versus warn-and-do-not-apply is the [`COMPAT.md`](../../COMPAT.md) row. A signet block that does not parse is warn-and-apply from that session. `--proxy` or `--onion` does not turn on isolated local-tx broadcast while this flag is set, so this node's own transactions are announced on that one session and no other peer is dialed. Bitcoin Core will not serve its active chain's headers to a peer that lacks the `download` permission while Core's tip has less work than Core's minimum chain work. Core answers `getheaders` with an empty `headers` message so the peer is not treated as unresponsive ([v31.1, `net_processing.cpp` around the `MinimumChainWork` check](https://github.com/bitcoin/bitcoin/blob/9be056a8a72b624dae9623b2f7bded92c2a21c91/src/net_processing.cpp#L4412-L4421)). From Core's side this node is inbound, so the Core operator grants `-whitelist=download@ADDR` (narrow) or `-whitelist=noban@ADDR` (`noban` includes `download`; this repo's `explicit_noban_implies_download` test pins that). A synced mainnet Core whose tip is already above minimum chain work serves headers without this grant. The grant matters while that Core is catching up, and on signet or testnet while its tip is below its own minimum chain work. The sentence configures Core, not rbitcoin |
| `--proxy HOST:PORT` | `proxy=` | unset — SOCKS5 for all P2P outbound |
| `--onion HOST:PORT` | `onion=` | unset — SOCKS5 for onion destinations |
| `--proxy-randomize[=0\|1]` | `proxy_randomize=` | **on** — fresh SOCKS username per peer (Tor circuit isolation) |
| `--tor-control [HOST:PORT]` | `tor_control=` | unset — no control connection; omit ADDR → `127.0.0.1:9051`. Connecting and each command give up after 20 s; a reply line over 64 KiB or a reply over 1 MiB ends the start |
| `--tor-control-cookie PATH` | `tor_control_cookie=` | `/run/tor/control.authcookie` when `--tor-control` is set and password is unset |
| `--tor-control-password PASS` | `tor_control_password=` | unset — cookie AUTH unless set |
| `--i2p-sam [HOST:PORT]` | `i2p_sam=` | unset — no SAM; omit ADDR → `127.0.0.1:7656` |
| `--i2p-accept-incoming` | `i2p_accept_incoming=` | **off** — native SAM acceptance with persistent `{datadir}/i2p/p2p.priv`; works with `--listen=0` and requires positive inbound capacity |
| `--milestone HEIGHT` | `milestone=` | mainnet anchor at 966143; testnet3 anchor at 5128859; signet 0; testnet4 0; testnet5 0; explicit height is height-only |
| `--max-outbound N` | `max_outbound=` | 16 normal automatic full-relay peers; steady tip-follow can temporarily hold one extra for a missing network (see Outbound diversity below) |
| `--max-inbound N` | `max_inbound=` | 200 inbound sessions. Peers that relay transactions hold at most half; the rest are for block-relay-only peers. **0** = no inbound slots (outbound-only) |
| `--mempool-size-mb N` | `mempool_size_mb=` | **300** → 300e6 WU (`N × 1_000_000` weight, not MiB) |
| `--conf FILE` | | none |
| `--log-level LEVEL` | `log_level=` | `info` |
| `--api-log PATH` | `api_log=` | off — JSONL of Electrum / Esplora / RPC calls |
| `--asmap PATH` | `asmap=` | unset — try `{datadir}/ip_asn.dat` if present; else prefix groups |
| `--no-seeds` | `no_seeds=` | seeds on |
| `--sh-index` | `sh_index=` | **off** — Class B scripthash (address/history; Electrum/Esplora start without it) |
| `--block-filter-index` | `block_filter_index=` | **off** — BIP158 basic filters. Independent of `--sh-index`. IBD seals them when the flag is on from the start. A later enable still materializes after catch-up: the `rbtc-idx-wb` builder fills the gap from Class A in the background (`index: build from=… to=…`, progress every 10 s with `read=` `build=` `commit=` ms for that interval, `index: build done`). A caught-up chain seals new blocks on the confirm write thread. Follow, relay, and Electrum do not wait for it. With `--sp-tweaks` the same pass builds both indexes. Works with `--prune-seqsigwit`. `tip: accept` shows `bf_ns` and `bf_lag`. `NODE_COMPACT_FILTERS` is advertised once filters first reach the tip (`blockfilter: caught up …`). Peers that connected earlier do not learn the bit. RPC `getblockfilter` serves a sealed height, one block whose parent filter is already sealed, and a stale branch back to that sealed fork point. An unsealed best-chain gap is refused. `/rest/blockfilter/` and P2P serve heights the watermark covers. A stop past the watermark is silence |
| `--prune-seqsigwit` | `prune_seqsigwit=` | **off** — unpruned reads `seqsigwit.body`. On: witness for the last `--prune-seqsigwit-keep-heights` heights (default and floor 288) lives only in `store/seqsigwit.keep/{height}.ssw` plus a RAM cache. `seqsigwit.body` / `seqsigwit.loc` stay header-sized. Enabling the flag on an archive copies that window out of the stem and cuts the stem. Wire reconstruct below the watermark is refused unless that height is pinned. A pin stays until `unpinseqsigwit`, or until a reorg disconnects that block. This release does not publish a pin. A pinned height whose `store/seqsigwit.keep/{height}.ssw` is missing or torn fails open: restore that file, or remove the height from `store/seqsigwit.pins`, before starting. A torn `seqsigwit.pins` fails open. A missing `seqsigwit.pins` means there are no pins, and open then deletes keep files at or below the prune height. `listseqsigwitpins` lists those hashes, and `getblockchaininfo` reports `seqsigwit_pins`. A pin does not fill a silent-payment index: every unsealed height through the drop has to be pinned. Advertises `NETWORK_LIMITED`. `txout`, `input`, `txstat`, and block filters are not pruned. `--sp-tweaks` is allowed before taproot, and later once every height from that origin through the dropped range is sealed or still inside the keep window (`--prune-seqsigwit-keep-heights`, default 288). A restart whose watermark is still above the prune height, or whose chain has not dropped anything yet, repairs tweaks from the keep window. Enabling tweaks is refused when the index does not already cover every height that has been dropped or will be dropped. Turning this flag on after the tweak index is built is allowed when that index covers every height the cut will drop, and sealed rows keep being served from the index and txout. Startup reseals a tweak gap from the keep window before it advances the prune height |
| `--datadir-hdd` | `datadir_hdd=` | **off** — main datadir is rotating media. The node does not probe the device. On: each Class A body stem is its own pwrite wave. The write thread holds the spindle across those pwrites. Spend annotate does not. The spend delta checkpoint's folds do not take it. `tx.head` insert starts after annotate. Lookup and load wait before each bulk read. Script threads, RPC, scripthash extract, and the index builder do not. Off keeps one shared wave and overlaps the head insert. When `--store-read-budget` is omitted or `0`, this also selects 1 API store read |
| `--prune-seqsigwit-keep-heights N` | `prune_seqsigwit_keep_heights=` | `288`. Floor 288. No maximum. Omitting the flag is 288, including on a later start, and that is how extra heights leave an already-cut stem. A value above 20160 logs a warning only when this start also sets `--prune-seqsigwit`. The value is still stored either way. Startup only. Growing it does not restore witness already dropped. Lowering it, or omitting a wider value, drops the extra heights at the next start only when that cut is allowed. If an existing tweak index still needs witness the cut would drop and the stem still names rows, startup refuses and leaves the stem. If the stem is already cut and the index still covers the recorded prune height, startup seals the rows through the new drop when that gap fits the startup repair, then advances. A larger gap refuses the advance and those files stay. Raise the keep until the index covers the drop and start again. A lost `seqsigwit.prune` after the stem is cut records the highest unbroken run of window files at or below the tip. A gap does not keep a lower run, and a missing tip file does not either. The shorter keep does not delete below that floor until this check allows the advance. The decoded RAM cache stays at most 288 heights. |
| `--prune-seqsigwit-ram-threshold-bytes N` | `prune_seqsigwit_ram_threshold_bytes=` | `268435456` (256 MiB). `0` keeps nothing in RAM: every height, including tiny IBD blocks, is read from its file |
| `--electrum-max-subs N` | `electrum_max_subs=` | **10000** — `blockchain.scripthash.subscribe` per Electrum connection (>= 1). Wallets subscribe every receive/change address up to their gap limit. |
| `--electrum-idle-timeout SECS` | `electrum_idle_timeout=` | **600** — an Electrum connection that sends no request for SECS is closed (1 to 86400). Pushes to it do not count, so a wallet that subscribes and waits must ping within SECS. Writes to a client that stops reading still stall out at 120 s. NixOS `services.rbitcoin.electrum.idleTimeout` (null omits the flag) |
| `--electrum-max-sp-subs N` | `electrum_max_sp_subs=` | **16** — `blockchain.silentpayments.subscribe` addresses per Electrum connection (>= 1). One address is one Silent Payments wallet. Each scans every new block, and each subscribe may scan the chain from its start. |
| `--electrum-max-conn-per-source N` | `electrum_max_conn_per_source=` | **16** — concurrent Electrum connections one source address may hold: IPv4 `/32`, IPv6 `/64`. **0** turns the cap off. Loopback peers and `--wallet-trusted-proxy` addresses are exempt, so a local reverse proxy must enforce its own per-client limit. More than 16 wallets behind one NAT or CGNAT address share the cap; raise it for such a network. |
| `--max-sh-creates N` | `max_sh_creates=` | **10000**: unpaged SH join above N creates is refused (503 / JSON-RPC error), and so is one above `N * 3 * 10 / 13` outputs paying the script or with one transaction paying it of more outputs than that. **0** is unlimited. A page of a script with no more creates than the page limit still returns, in either order. Any other page, including the first page of a script above the cap, and a height window, take the cap and, above it, are refused (with `--sh-spend-index`, answered from the index or refused with its cause). |
| `--heavy-sh-creates N` | `heavy_sh_creates=` | **10000**: an unpaged SH join above N waits until no other such join runs, across every Electrum and Esplora client. **0** turns the wait off. Matters once `--max-sh-creates` is raised above it. NixOS `services.rbitcoin.heavyShCreates` (null omits the flag) |
| `--utxos-limit N` | `utxos_limit=` | **500** (Blockstream electrs' default): an Esplora `/utxo` answered from the spend index (a script above `--max-sh-creates`) with more than N unspent outputs at the view, before or after the mempool overlay, is 400 `Too many unspent transaction outputs (>N). Contact support to raise limits.`; how many the script held at an earlier block does not count (unlike electrs, see [`COMPAT.md`](../../COMPAT.md)); with `--sh-totals` the kept totals decide before the lists are read. With `--sh-unspent`, a read that only the script's whole history answers (no kept set yet, a reorg below both kept sets, a marker that proves nothing at the view) is 503 `scripthash totals not yet kept, seeding` with `Retry-After: 60` at once and queues the script ahead of every other; only an `?asof=` more than 144 blocks back folds the whole history, under the heavy turn. NixOS `services.rbitcoin.utxosLimit` (null omits the flag) |
| `--sh-totals` | `sh_totals=` | **off**: keep the chain stats of scripts above `--max-sh-creates` in `store/scripthash.totals`, so Esplora `/address` and `/scripthash` stats answer instead of 503. One background thread seeds every script the spend index tracks above the cap at the `--sh-spend-backfill-throttle` read budget, fewest creates first, in passes that begin at most every 10 min (a script whose seed fails waits for the next), folding the creates and the spend lists a window at a time; then the totals move per block. A read of a script without kept totals queues it (at most 64 queued, each once) and is 503 `scripthash totals not yet kept, seeding` with `Retry-After: 60`; queued scripts are seeded before the pass goes on, and the pass's current seed stops for them. When the scripts without totals have more creates together than one sequential read of every output of the chain costs, they are seeded in one shared pass instead: every output and each spend slot of their coins read once, resumable across restarts (`store/scripthash.totals.pass/`, removed when the pass ends; its runs take 12 bytes per funding or spending transaction of those scripts), started over when a reorg replaces its anchor block. The log line `sh-totals: shared pass` and `/progress` `sh_spend_index.totals` (`kept`, and `pass` with `scripts`, `done`, `total`, `percent`, `eta_secs`, `merging`) show where it is. During the pass a queued script is seeded on its own between chunks, unless it is a pass script whose creates would read more than the rest of the pass. A script whose spend history is not complete is 503 `scripthash spend index: building`. At most 65536 scripts. Needs `--sh-index` and `--sh-spend-index` |
| `--sh-spend-index` | `sh_spend_index=` | **off**: keep, for each script above `--max-sh-creates`, the transactions that spend its outputs, in `store/scripthash_spend.*`. See [Scripthash spend index](#scripthash-spend-index). Needs `--sh-index` and `--max-sh-creates` above 0 |
| `--sp-tweaks` | `sp_tweaks=` | **off** — thin BIP-352 tweak index (`sp_tweaks.*`). IBD seals it from the taproot origin when the flag is on from the start. A later enable still materializes after catch-up on `rbtc-idx-wb` (with block filters, one read of Class A). New tips are sealed on the confirm write thread once the watermark has caught the chain. Heights not yet sealed are served by the naive walk. With `--prune-seqsigwit`, a later enable is allowed before taproot, and after taproot once every height from that origin through the dropped range is sealed or still inside the keep window (`--prune-seqsigwit-keep-heights`, default 288). It is refused when the watermark does not already cover every height that has been dropped or will be dropped. Prune can be turned on after the index is built when that watermark already covers every height the cut will drop. Confirm then seals tweaks from the wire block even when the filter watermark is behind. Omitting this flag while the index files exist and `--prune-seqsigwit` is on logs how many blocks remain before the index cannot be enabled again. A caught-up index has the keep depth (default 288). The error that refuses a first enable over a short index says to delete `store/sp_tweaks.idx` and `store/sp_tweaks.body`, to catch the index up without `--prune-seqsigwit` and then turn prune on, or to raise `--prune-seqsigwit-keep-heights` until the index covers the drop. An interrupted cut, while the witness stem still names rows, says to restart with a wider keep or to delete those index files. A proposed advance on a stem that is already cut, when the witness that the index still covers is on disk, says to raise `--prune-seqsigwit-keep-heights` until the index covers the drop, or to delete those index files. Raising the keep does not bring back witness the recorded prune height already dropped. Once the index is at or below that recorded height, the error says only to delete the index. An unpruned node logs a tweak enable failure and still starts. With prune on, a silent-payment scan and `blockchain.tweaks.subscribe` read the sealed index. An unsealed tip still in the keep window is built from that window. A height the index does not cover is an error. Neither falls through to the witness walk. Unpruned, a later enable still backfills on `rbtc-idx-wb` from `seqsigwit.body` |
| `--sp-tweaks-dust SATS` | `sp_tweaks_dust=` | **1000** — omit served P2TR outs with `value <= SATS` (`0` = serve all; **545** matches Cake electrs at its 546 floor) |
| `--electrum-listen [ADDR]` | `electrum_listen=` | disabled; omit ADDR → `127.0.0.1:50001`. Address/scripthash methods need `--sh-index` |
| `--esplora-listen [ADDR\|PATH]` | `esplora_listen=` | disabled (Esplora REST); omit ADDR → `127.0.0.1:3000`; a filesystem path is unix HTTP (mode **0660**, dummy `Host: api` is fine). Address/scripthash methods need `--sh-index` |
| `--electrum-onion[=0\|1]` | `electrum_onion=` | **off** — `ADD_ONION` for Electrum. Needs `--tor-control` and `--electrum-listen` on `127.0.0.1` or `0.0.0.0` |
| `--esplora-onion[=0\|1]` | `esplora_onion=` | **off** — `ADD_ONION` for Esplora. Needs `--tor-control` and a TCP `--esplora-listen` on `127.0.0.1` or `0.0.0.0` |
| `--electrum-i2p[=0\|1]` | `electrum_i2p=` | **off** — I2P destination for Electrum (`{datadir}/i2p/electrum.priv`). Needs `--i2p-sam` and `--electrum-listen` on `127.0.0.1` or `0.0.0.0` |
| `--esplora-i2p[=0\|1]` | `esplora_i2p=` | **off** — I2P destination for Esplora (`{datadir}/i2p/esplora.priv`). Needs `--i2p-sam` and a TCP `--esplora-listen` on `127.0.0.1` or `0.0.0.0` |
| `--health-listen [ADDR]` | `health_listen=` | disabled; omit ADDR → `127.0.0.1:9332`. Unauthenticated `GET /healthz`, `/readyz`, and `/progress`, bound before the store opens ([Health probes and metrics](#health-probes-and-metrics)). A bind failure stops the node |
| `--metrics[=0\|1]` | `metrics=` | **off** — Prometheus `GET /metrics` on the health listener. Refused without `--health-listen` |
| `--esplora-max-inflight N` | `esplora_max_inflight=` | **256** — Esplora requests in flight across the whole listener (>= 1, at most tokio's semaphore limit). Accepted TCP is 8× that, and a further socket is closed. A socket that sends no headers is closed at the idle timeout. Further requests wait for a slot rather than being refused. The wait counts against the 120 s request timeout (**408**). One wallet rescan can fill it. Raise it for a busy public listener. |
| `--esplora-max-conn-per-source N` | `esplora_max_conn_per_source=` | **16** — concurrent Esplora connections one source address may hold: IPv4 `/32`, IPv6 `/64`. **0** turns the cap off. Loopback peers and `--wallet-trusted-proxy` addresses are exempt; unix listeners are not capped. More than 16 wallets behind one NAT or CGNAT address share the cap; raise it for such a network. |
| `--wallet-trusted-proxy ADDR` | `wallet_trusted_proxy=` | repeatable. IP address of a reverse proxy exempt from both wallet listeners' per-source cap (Electrum and Esplora). Loopback is already exempt. |
| `--esplora-min-drain-rate BYTES` | `esplora_min_drain_rate=` | **16384** — minimum average rate an Esplora response write must sustain, in bytes per second (>= 1). A write may stall for the request timeout. Its total stalled time must stay under that timeout plus bytes-written/rate, so a client that accepts a little before each no-progress deadline is still closed. Lower it for slow clients on large histories. Raise it on a busy public listener. |
| `--esplora-block-template` | `esplora_block_template=` | **off** — `GET /block-template` is 404; on = GBT JSON (same as RPC template mode) |
| `--rpc` | `rpc=` | **off** — unix JSON-RPC `{datadir}/rpc.sock` (mode 0600) |
| `--rpc-listen [ADDR]` | `rpc_listen=` | disabled — implies `--rpc`; omit ADDR → `127.0.0.1` and Core-matching RPC port |
| `--rest` | `rest=` | **off** — unauthenticated `/rest/` on the RPC listener. Own queue. Needs `--rpc` or `--rpc-listen` |
| `--rpc-token-file PATH` | `rpc_token_file=` | `{datadir}/rpc.token` (CSPRNG hex; TCP Bearer). Created mode 0600. An existing file must stay owner-only on Unix. Delete a wider file and start again. A new token is minted only when the file is gone or zero-length. chmod 0600 keeps a secret that may already have been readable. Windows has no mode bits |
| `--rpc-cookie-file PATH` | `rpc_cookie_file=` | disabled — existing Core `username:password` cookie (no trailing newline) enables TCP HTTP Basic alongside Bearer |
| `--rpc-cookie-perms owner\|group\|all` | `rpc_cookie_perms=` | **owner** — Unix mode ceiling. `group` is at most 0640. `all` is at most 0644. Windows ignores the flag. The node does not chmod the file. NixOS `services.rbitcoin.rpc.cookiePerms` |
| `--store-read-budget N` | `store_read_budget=` | omitted — concurrent API store reads across RPC, REST, Electrum, Esplora, and BlindBit. `N >= 1` is that many and overrides `--datadir-hdd`. Omitted or `0` is 1 when `--datadir-hdd` is set, otherwise one less than the core count, minimum 1. The surfaces you enable (RPC, REST, Electrum, and Esplora with BlindBit) are each sure of an even split of it when it has a permit for each (each split is at least 1), and a busy surface borrows idle permits up to one short of the budget, or all of it when it is the only surface on. A surface that is off reserves nothing. A freed permit goes first to a surface below its split, and when several surfaces are below their split they take freed permits in turn. A running read is never taken back, so a surface whose split a borrower holds waits for running reads to finish. On a 4-core node (budget 3) with all four surfaces on, each may hold 2, and a freed permit goes first to a surface holding none. With a budget of 1 every surface takes turns at the one permit. Waiters do not hold a blocking-pool thread. A permit stays held until that read finishes. A call that does not read the store, including `getblockcount`, does not take one. NixOS `services.rbitcoin.storeReadBudget` (null omits the flag) |
| `--rpc-work-queue N` | `rpc_work_queue=` | **16** in-flight HTTP RPC (Core `-rpcworkqueue`). One POST is one slot (array batches still run). Full permit is HTTP **503** `Work queue depth exceeded`. **0** is the default queue of 16. A call holds its work-queue slot while it waits for `--store-read-budget`. A long-poll does not hold either slot while it waits. A `getblocktemplate` without a `longpollid` is not a long-poll. After a long-poll, the next call in that POST waits for a work-queue slot. A POST that has not run a call is still HTTP 503 before the long-poll tip poll. The template build confirms the tip after the disk permit and does not wait on connect while it holds that permit. Transaction selection runs after that permit is dropped |
| `--rpc-client-version N` | `rpc_client_version=` | **190000** — integer `getnetworkinfo.version` reports (`1`–`1000000`). Adds no RPC. Bark captaind needs `310000` |
| `--min-relay-tx-fee BTC` | `min_relay_tx_fee=` | unset — Libre default 100 sat/kvB; `0` = no floor; garbage/negatives fail start |
| `--mempool-expiry HOURS` | `mempool_expiry=` | unset — hub default; min 1 |
| `--blocks-only` | `blocks_only=` | off |
| `--prefill-compact[=0\|1]` | `prefill_compact=` | **on** — extra BIP152 compact prefills (10 KiB cap); `=0` disables |
| `--peer-mempool-sync[=0\|1]` | `peer_mempool_sync=` | off. On: once tx relay is on, send BIP35 `mempool` once to each `--connect` or `--trust-peer` peer that relays transactions, and once more when tx relay returns after a pause (addrman, `addnode`-only, block-relay-only, feeler and inbound peers are never asked), so the node learns the peer's mempool after a restart. While that peer is the only tx source, each reply (then one request every 10 minutes) is compared with the pool, and a pooled tx the peer no longer has leaves after two `notfound` answers 120 s apart. That makes the peer trusted to evict txs, so name only a peer you control; a `notfound` from any other peer, or once a second peer relaying transactions is connected, removes nothing and drops the open asks; a pool loaded from disk keeps `/readyz` not ready until that first comparison settles, at most 15 minutes. The peer must grant `whitelist=mempool@<this node's address>` in its Core config, or Core disconnects this node. NixOS `services.rbitcoin.mempool.peerMempoolSync` |
| `--peer-mempool-max-mb N` | `peer_mempool_max_mb=` | **300** (Core's `-maxmempool` default). Set it to the peer's `-maxmempool`. A session keeps at most N × 1,000,000 / 584 reply entries waiting for the tx request tracker (584 bytes is the least a 64-bit Core counts per mempool transaction), 33 bytes each: 513,698 entries and 16,952,034 bytes at 300. Must be at least 1. NixOS `services.rbitcoin.mempool.peerMempoolMaxMb` (null omits the flag) |
| `--persist-mempool[=0\|1]` | `persist_mempool=` | on |
| `--trusted` | `trusted=` | off — inbound is not evicted/banned |
| `--always-relay` | `always_relay=` | off — always announce inbound txs |
| `--relay` | `relay=` | off — permit tx relay to inbound while `--blocks-only` |
| `--net-permission SPEC` | `net_permission=` | empty — repeatable CIDR grant (`noban@1.2.3.4`, `noban@::1`, `noban@2001:db8::/32`, bare IP, …) |
| `--net-permission-bind SPEC` | `net_permission_bind=` | empty — repeatable bind grant (`noban@127.0.0.1:8333`). `v1` (not Core) takes plain v1 P2P on that listener for a local wallet indexer: `v1,noban@127.0.0.1:8335`. It needs its own port, not the `--listen`, `--electrum-listen`, or `--esplora-listen` port, because those ports serve other protocols or can receive forwarded Tor traffic. The address must be loopback, RFC 1918, 100.64/10, or `fd00::/8`. Prefer loopback, since v1 is plaintext and another address is reachable from its whole network. With `--listen=0` the v1 bind is the only listener and keeps `--max-inbound`. A v1 grant left without its listener, or with `--max-inbound 0`, fails at start. `--net-permission` refuses `v1` |
| `--net-permission-relay[=0\|1]` | `net_permission_relay=` | **on** — implicit relay on a bare CIDR grant |
| `--net-permission-force-relay[=0\|1]` | `net_permission_force_relay=` | **off** — implicit forcerelay on a bare CIDR grant |
| `--limit-cluster-count N` | `limit_cluster_count=` | unset — hub default |
| `--limit-cluster-size KVB` | `limit_cluster_size=` | unset — hub default |
| `--peer-timeout SECS` | `peer_timeout=` | unset — net default; `0` is InitError |
| `--external-ip ENDPOINT` | `external_ip=` | empty — an IP or Tor v3 onion with an optional port. Use `[IPv6]:PORT` to specify an IPv6 port. CLI entries replace config-file entries for the same host in place and append entries for other hosts |
| `--seed-node HOST` | `seed_node=` | extra seeds (repeatable) |
| `--mock-time UNIX` | `mock_time=` | unset — wall clock; `0` allowed |
| `--max-tip-age SECS` | `max_tip_age=` | unset — hub relay-inhibited age (default 24h) |
| `--block-version N` | `block_version=` | unset — regtest only: the version of `generate*` blocks and templates in place of Core `ComputeBlockVersion`. Other networks refuse to start with it (Core ignores `-blockversion` there) |
| `--block-min-tx-fee BTC` | `block_min_tx_fee=` | unset — template min tx fee; garbage/negatives fail start |
| `--bytes-per-sigop N` | `bytes_per_sigop=` | 20 — policy size is `max(weight, sigops*N)/4` for feerate; `0` disables |
| `--block-reserved-sigops N` | `block_reserved_sigops=` | 400 — sigop budget held for coinbase/template overhead; admission and template selection allow a running cost of exactly 80_000 and reject one that would pass it; range 0–80000 |
| `--alert-notify CMD` | `alert_notify=` | unset — `%s` = warning; fires once |
| `--startup-notify CMD` | `startup_notify=` | unset |
| `--test-activation-height name@HEIGHT` | `test_activation_height=` | empty — buried deployment overlay: `segwit`, `bip34`, `dersig`, `cltv`, `csv`, `p2mr`. Refused on mainnet; other networks accept it, so a node using it may split from its peers. [SHRINCSnet](#shrincsnet) uses `p2mr@1850` |
| `--version-bits-params deployment:start:end[:min_activation_height]` | `version_bits_params=` | empty — Core `-vbparams`. Sets a BIP9 deployment's start time, timeout and `min_activation_height` (0 when omitted). A start of `-1` is always active and `-2` never active. The last value for a deployment wins. Refused on mainnet, as in Core; other networks accept it, so a node using it may split from its peers. States are cached in memory only, so the first template or `getdeploymentinfo` after start walks back to the first period at or after the start time. It reads 11 headers per period end, and every header of each period the deployment spent `STARTED`. Malformed values fail start with Core's errors |
| `--test bip94` | `test=bip94` | unset — regtest only. Enforces BIP94 as Core's `-test=bip94` does: a difficulty period's first block is at most 600 seconds before its parent, and a retarget starts from the period's first `nBits`. Another network or another option fails start |
| `--regtest-pow-bits BITS` | `regtest_pow_bits=` | unset — regtest only. Compact bits in hex (`0x1f7fffff`, `0x` optional). Without retargeting, a block at height >= 1 must carry them in place of `0x207fffff`, except a retarget height (a multiple of 144, as in Core), which keeps the parent's bits (including the pow limit), and a block more than 2 × spacing after its parent (block 1 on a real clock), which may still use the pow-limit bits. That sets the difficulty of a chain still at the pow limit: a chain already carrying harder bits keeps them, with or without the flag and whatever its value, so a new value needs a fresh chain. With `--regtest-block-time` or `--regtest-retarget-interval`, heights 1 through the first retarget height must carry them, on a new chain or an existing one, and later heights retarget. None of those exceptions applies. `generatetoaddress` returns an error when the target does not fit one nonce span. Refused on other networks, and for zero, negative or overflowing bits and bits not harder than the limit |
| `--regtest-block-time SECS` | `regtest_block_time=` | unset — regtest only. Turns on mainnet retargeting toward one block per SECS (600 when only the interval is set). Clears regtest's no-retarget and min-difficulty rules. Heights 1 through the first retarget height carry `--regtest-pow-bits`, or the ceiling bits when unset. A retarget holds the measured timespan between a quarter of SECS × interval, rounded down, and four times it (Core's arithmetic; a timespan that is not a multiple of 4 can rise more than 4x, 7x at 7 seconds). It stays between the floor, the smallest target whose hardest step stays above zero, and the ceiling, the largest target whose product with four timespans fits 256 bits. Refused for 0, on other networks, for SECS × interval under 4 seconds or past `u32::MAX`, and with `--regtest-pow-bits` easier than the ceiling or harder than the floor. Turned on over an existing chain, it applies to new blocks. Stored blocks are not checked again. Heights through the first retarget height expect the start bits, whatever bits the chain carries. Above it, a block keeps its parent's bits until the next retarget height, which brings them between the floor and the ceiling |
| `--regtest-retarget-interval N` | `regtest_retarget_interval=` | unset — regtest only. Blocks per retarget period (2016 when only the block time is set); at least 2. Also turns retargeting on |
| `--min-chain-work HEX` | `min_chain_work=` | Core's `nMinimumChainWork` on mainnet, testnet3, and testnet4. Unset on signet, testnet5, and regtest. This is the densify, relay, and wallet-listener work floor: Electrum and Esplora stay unbound until tip work reaches it (then bind automatically during tip-follow once any `--sh-index` readiness is also met). During initial block download, a `headers` message shorter than 2,000 that ends an outbound full-relay or block-relay peer's chain under the floor disconnects that peer (`outbound_insufficient_work_disconnect`). A full 2,000-header page does not. A later shorter fork does not drop a peer whose stored best-known header already meets the floor. Inbound peers, `--connect`, and `--trust-peer` stay. An `inv`, `block`, or `cmpctblock` does not replace that best-known header with less work or with unknown work. The work measured for the header is kept after it leaves the pending map (`best_known_moves_forward`) |
| `--check-blocks N` | `check_blocks=` | 6; `0` / negative = whole chain |
| `--ua-comment STR` | `ua_comment=` | empty — BIP14 subversion |
| `--max-run-secs N` | `max_run_secs=` | unset — process exit after N seconds |
| `--inhibit-suspend` | `inhibit_suspend=` | off |

Conf file: simple `key=value` lines (`#` comments). CLI overrides conf. Example:

```
network=signet
max_inbound=64
mempool_size_mb=100
```

### SHRINCSnet

[SHRINCSnet](https://shrincsnet.com/) is a custom signet for post-quantum
proposals. From height 1850 it runs HashCover: P2MR with `OP_CHECKSHRINCS*` in
tapscript, which this node checks. From height 1 it also runs the Delving
design's P2MR leaf versions 0xc2 and 0xc4 and its Tripwire. This node does not
check those. To it they are unknown leaf versions, valid as in Taproot, and its
mempool relays them.

```
network=signet
signet_challenge=512103e315631984f5d5cbe7e95fe0cf05e9807e90a951c63fa4c01935e59286fb612551ae
signet_block_time=150
test_activation_height=p2mr@1850
connect=shrincsnet.com:38333
```

`connect=` makes SHRINCSnet's public node the catch-up and outbound peer, as
Core's `-connect` does. On an empty address book, a `seed_node=` is asked
for addresses before catch-up picks its peers, and catch-up waits up to 180 s
for its first row. SHRINCSnet has one public node, so `connect=` is the
direct route to it.

Use `p2mr@1850`, not the `p2mr@1` of SHRINCSnet's own `bitcoin.conf`. Here one
height turns on both P2MR and `OP_CHECKSHRINCS*`. SHRINCSnet's node turns on
HashCover at a second, built-in height, 1850. Before it, that node leaves 0xc0
leaves and Taproot `OP_SUCCESS210`–`212` unchecked. This node leaves all witness
v2 spends unchecked before 1850, which only loosens what it accepts. The message
start is `2dae4e98`.

### P2P via system Tor SOCKS

`--proxy 127.0.0.1:9050` sends every P2P outbound through SOCKS5 CONNECT (system
`tor`, not Arti). DNS seeds are not resolved locally on that path — pass
`--connect ADDR` (or reuse a `peers` file). A `--connect` or `addnode` hostname
goes to the proxy by name (SOCKS5 address type 3), so the proxy, not the OS
resolver, looks it up. That name is the session key (`NetAddr::Name`).

`disconnectnode` takes the `addr` string `getpeerinfo` lists for the peer. The
process holds 1,024 distinct proxied names (`NameId::intern`). A further name is
refused: `too many distinct proxied host names this run; restart the node to
dial a new one`. A lookup of a name that was never dialed does not take a slot
(`NameId::get`). `--proxy-randomize` (default on) uses a fresh SOCKS username
per peer so Tor isolates circuits.

`--proxy` or `--onion` also turns on **isolated local-tx broadcast**, unless
`--trust-peer` is set (that session is the only announcement path):
`sendrawtransaction`, Electrum `transaction.broadcast`, and Esplora `POST /tx`
(and packages) are not INV'd on standing peers.

After mempool accept the node opens a short-lived SOCKS circuit (fresh isolation
credentials) and BIP324-handshakes one or two AddrMan peers. It offers the tx
with `inv`, sends `tx` when the peer asks with `getdata`, then `ping`, and
disconnects on the matching `pong`. Without that `pong` the send to that peer
counts as failed.

Each transaction draws its own peers, as Core's private broadcast does: a
network at random, then a peer in it at random, so two of your transactions do
not share recipients by rule. An IPv4/IPv6 peer is only reached through
`--proxy`, never directly: with `--onion` alone, only onion peers get the tx.
I2P and CJDNS peers are never used.

That handshake sends Bitcoin Core's private-broadcast VERSION, the same from
every sender: no service bits, time 0, no addresses, user agent
`/pynode:0.0.1/`, height 0, and relay off. It sends no `wtxidrelay` or
`sendaddrv2`, and it skips a peer whose own VERSION has relay off.

This is **not** Dandelion++. When a standing peer announces the tx, the node
asks for it, and once that peer sends the tx back the private broadcast is done.
Any one-shot sends still running finish first.

If that peer sends notfound, disconnects, or lets the ask expire, the next
standing peer who announced the tx is asked without waiting out the minute.

The node then announces the tx on its normal schedule, like any other, except to
the peer who sent it back. An inbound peer still waits 30 seconds, counted from
the end of the private broadcast. Until that broadcast ends, the tx stays in the
mempool and is not INV'd, even if the one-shot failed. Confirmation can still
arrive in a block.

A tx that has not come back is sent again in another round to two peers drawn at
random, 2 to 3.5 minutes after the last round, up to 1,000 rounds.

A round can reach a peer from an earlier round. A tx already in a block is not
sent again.

`--onion HOST:PORT` stores a separate SOCKS endpoint for onion destinations.
`--only-net onion` (repeatable with `ipv4`/`ipv6`/`i2p`/`cjdns`) filters dial
and learn; onion requires `--proxy` or `--onion`. `--connect foo.onion:8333` is
a start error when the v3 checksum is invalid.

`{datadir}/peers` is written as `rbitcoin-peers-v3` (v1 and v2 still load). A
0.9.x binary does not know that header, starts with an empty book, and its next
save replaces the file. Copy `peers` before rolling back.

`--listen=0` / `--no-listen` disables the regular P2P bind. `--listen-onion`
uses an explicit `=onion` bind when supplied. Otherwise it opens a dedicated
marked listener on `127.0.0.1`. With automatic P2P listening this uses the
network's default P2P port plus one (8334 on mainnet). Check that the port is
free before upgrading.

If it is occupied, the node stops at startup and names the address. If RPC,
Electrum, Esplora, health, or SV2 is configured to overlap that TCP socket, the
startup error names both listeners. A wildcard that includes IPv4 loopback
overlaps the Tor socket even on systems that allow both binds.

Set an ordinary `--listen ADDR:PORT` to keep ordinary P2P listening. The OS then
picks a free Tor port. To choose both ports, supply both the ordinary bind and
`--listen ADDR:PORT=onion`. An explicit `=onion` bind by itself serves Tor only.
With `--no-listen`, the OS picks a free port for the implicit Tor listener.

Tor's `ADD_ONION` exposes the network default P2P port (8333 / signet 38333 /
…). The key is saved at `{datadir}/onion/p2p.priv` (0600). This needs
`--tor-control` and `--max-inbound` > 0. `--no-discover` still gossips that
onion via `addrv2` and lists it in `getnetworkinfo.localaddresses`; it does not
gossip `--external-ip`. `--max-inbound 0` refuses inbound slots and cannot be
combined with `--listen-onion`.

A self-announce carries only the address of the link's own network. The onion
goes to `.onion` peers and to outbound dials through `--proxy`. The native onion
also goes to peers on the marked Tor listener. The I2P destination goes to
regular I2P peers once native incoming acceptance is ready, including with
`--listen=0`.

A clearnet `--external-ip` goes to direct clearnet peers, preferring the link's
own IP family (IPv4 or IPv6) before falling back to the other, and an `fc00::/8`
address (`--external-ip` or the CJDNS listen) only to CJDNS peers.

An explicit port overrides the default for the same host. With
`--discover-from-peers` and no clearnet `--external-ip`, a direct outbound
clearnet peer is told the IP it reports reaching us at, with the listen port. If
an external onion may share a loopback listener, inbound peers there receive no
self-announcement.

Neither a `getaddr` reply nor `addrv2` relay passes on the node's own onions
(P2P and wallet), recognized P2P I2P destinations, CJDNS or `--external-ip`
addresses when a peer gossips them back, nor the last eight peer-reported
addresses it announced (each at the listen port only). I2P filtering covers
currently owned transient P2P destinations and, when SAM is configured, a valid
saved persistent P2P identity even with incoming disabled. With SAM disabled,
that saved identity is not loaded for filtering.

With discovery and P2P listening enabled, rbitcoin announces the first
configured external onion ahead of its built-in onion on eligible Tor
connections, including inbound peers on the marked listener. An external address
without a port uses the P2P listen port. With Tor-only listening, a portless
onion uses the network's default P2P port.

`=onion` marks the local TCP destination for Tor forwarding. `--listen-onion`
uses the marked bind when configured. For same-host Tor, use
`listen=127.0.0.1:8334=onion`. On a container bridge, a forwarder with source IP
`10.0.3.1` could connect to a node using `listen=10.0.3.2:8334=onion`.

Restrict access to the marked listener to the Tor forwarder. For a non-loopback
bind, enforce this restriction with a firewall or network policy. Native P2P I2P
uses SAM streams directly and does not use a TCP callback listener.

Source-IP permission rules skip the marked listener. Bind grants apply to an
explicit `=onion` listener when configured. The automatic Tor listener receives
no bind grants. Inbound peers on the marked listener do not trigger IP
discouragement or eviction group cooldowns. Every listener enforces existing
refusals for the exact TCP source IP. Only ordinary listeners enforce eviction
group cooldowns at admission.

Inbound loopback skips source-IP grants, including
`noban,relay,download@127.0.0.1`, when an onion `--external-ip` has no explicit
`=onion` bind. A `--net-permission-bind` on that loopback port keeps them, and
it applies them to every inbound peer on that listener, including a forwarded
onion peer. Put the wallet grant on a listener the forwarder does not use. An
onion `--external-ip` with no explicit `=onion` bind also withholds
self-announcements from that loopback peer.

Before upgrading, check where any separately managed Tor service forwards P2P
traffic. Peers forwarded to ordinary loopback can receive the source-IP grants
intended for local peers if rbitcoin has no configured external onion. As part
of the upgrade, move that forward to an explicit `=onion` listener and keep
wallet grants on a separate ordinary listener.

Unfinished handshakes on the marked listener use the shared `--max-inbound`
limit and the normal handshake timeout. So do loopback handshakes on the other
P2P listeners with an onion `--external-ip` and no explicit `=onion` bind: every
forwarded peer arrives from the forwarder's address. A `v1` wallet bind keeps
the per-IP limit.

Those peers also skip the ten-minute netgroup wait after an inbound eviction, as
on the marked listener. Other TCP sources allow up to eight unfinished
handshakes per IP.

On NixOS, set the Tor listener beside the module-managed P2P listener. It needs
`listenOnion`, or an onion `externalIp` for a hidden service you run yourself:

```nix
services.rbitcoin.p2p.listenOnion = true;
services.rbitcoin.p2p.onionListen = "127.0.0.1:8334";
```

The module refuses a `v1` bind on that port and never opens it in the firewall.

`--tor-control [HOST:PORT]` talks to **system tor** (SAFECOOKIE/COOKIE or
password). Omit ADDR for `127.0.0.1:9051`. Failed AUTH is a start error. Unset:
no control socket.

With `--electrum-onion`, the node `ADD_ONION`s the Electrum TCP port to
`127.0.0.1:<bound>` and logs `….onion:port`. The private key is
`{datadir}/onion/electrum.priv` (0600). `server.features.hosts` is `{
"<id>.onion": { "tcp_port": N } }` with no `ssl_port`. With `--esplora-onion`,
the same control port `ADD_ONION`s Esplora (`{datadir}/onion/esplora.priv`);
REST is on that TCP port (`http://….onion:<port>`). Without the switch a wallet
service stays off Tor (no Electrum onion: `server.features.hosts` is `{}`).

Tor forwards to `127.0.0.1:<port>`, so a switch whose listener is bound
elsewhere, or is a unix socket, is a start error.
`getnetworkinfo.localaddresses` lists the onion hostnames even with
`--no-discover`. Sparrow: `tcp://<id>.onion:50001` (plain TCP; no in-binary
TLS). JSON-RPC stays off the onion (`rpc.sock` / `--rpc-listen` only). Cookie
path differs by distro; pass `--tor-control-cookie` rather than globbing.

If tor restarts or closes the control connection, the node stops announcing the
P2P onion (as Core's `RemoveLocal`) and leaves its onions out of
`getnetworkinfo.localaddresses`, but still treats them as its own addresses.

It reconnects after 1 s, then 1.5 times longer each try up to 600 s, logs in
again and re-adds every onion from its key file, so the addresses do not change.
An Electrum or Esplora onion asked for while tor is away is added on reconnect;
only a refusal from tor (or a bad key file) is an error.

`--i2p-sam [HOST:PORT]` talks to **system i2pd** SAM v3 (not SOCKS, not Arti).
Omit ADDR for `127.0.0.1:7656`. Native P2P uses SAM 3.1 and destination port 0
only, aligned with the Bitcoin Core reference below. Wallet forwarding retains
SAM 3.1–3.3 negotiation.

The client answers control keepalives during setup and session use. Failure
diagnostics retain result codes without raw router replies, which can contain
private keys. Tunnel length stays at the router's setting (three hops on stock
i2pd).

Without SAM, I2P rows can load from the peer book but are not dialed.
`--only-net i2p` without `--i2p-sam` is a start error.

`--i2p-accept-incoming` is opt-in. It persists `{datadir}/i2p/p2p.priv` (0600)
and accepts P2P streams directly through SAM. It works with `--listen=0` and
needs no ordinary or marked Tor TCP listener. Explicit incoming with
`--max-inbound 0` is rejected.

Accepted peers use authenticated I2P local and remote destinations for
admission, permissions and ordinary peer RPC; the SAM router's loopback address
does not grant them local permissions. I2P catch-up peers also appear in
ordinary peer RPC before and after the Bitcoin handshake, with logical endpoints
and permissions. Connection totals count each reported catch-up peer once. RPC
ping and disconnect reach that same connection, and traffic counters include its
actual wire messages.

Eligible catch-up peers receive the persistent self-announcement through
readiness loss and restoration, just as ordinary I2P peers do. Detailed
synchronization, in-flight-block, fee and compact-block fields keep their
existing default or unknown values; they are not full IBD telemetry. The
existing persistent key is retained. The P2P session requests three inbound and
three outbound tunnels; normal outgoing I2P connections use that same
destination while incoming is enabled.

Incoming setup and recovery run in the background, leaving ordinary RPC
available while the router is absent or setting up a session. The persistent
`{52}.b32.i2p:0` appears in `getnetworkinfo.localaddresses` and eligible ADDRV2
self-announcements only after the accept path is registered. This is independent
of ordinary TCP listening and `--no-discover`.

On readiness loss the address is withdrawn but remains recognized as own,
including in recycled gossip. Recovery restores the same destination while
`i2p/p2p.priv` remains available and unchanged. If that file is missing when a
persistent SAM session is created, rbitcoin generates and saves a new
destination, following [Bitcoin Core's missing-file
behavior](https://github.com/bitcoin/bitcoin/blob/cc27c50e87f348c154512a15f53cd552d4cd8844/src/i2p.cpp#L432-L448).
Other key-file read or parse errors fail that recovery attempt without replacing
the file.

A failed data socket checks control health; it does not by itself rotate the
session. Incoming retries wait one second, then one second longer per failure up
to 300 seconds, and reset after an accepted connection. Waiting for an incoming
peer is normal.

The `:0` above is the I2P destination port, not the SAM TCP port. SAM 3.1 has no
source/destination port fields. [Bitcoin Core's referenced
implementation](https://github.com/bitcoin/bitcoin/blob/cc27c50e87f348c154512a15f53cd552d4cd8844/src/i2p.cpp#L222-L232)
negotiates SAM 3.1 and refuses nonzero I2P destination ports.

rbitcoin follows that P2P policy: a nonzero peer port is rejected before
contacting SAM, and `STREAM CONNECT` requests use SAM's default port 0. A bare
valid `.b32.i2p` peer target also defaults to port 0, following [Core's
network-specific default-port
selection](https://github.com/bitcoin/bitcoin/blob/cc27c50e87f348c154512a15f53cd552d4cd8844/src/net.cpp#L3565-L3574).
TCP, Tor and ordinary DNS targets retain the Bitcoin network's default port.

With incoming disabled, each outgoing I2P connection owns a separate transient
session with one inbound and one outbound tunnel. Its control session stays
alive through the Bitcoin handshake and peer lifetime, and closes on connection
failure, cancellation or disconnect. These transient destinations are not
advertised as listening services.

P2P SAM setup is lazy, so an unavailable router does not block ordinary RPC
startup. With SAM configured, a valid saved persistent P2P identity remains
excluded from learned addresses, GETADDR replies and relayed gossip even when
incoming is disabled. It is not registered or advertised in that mode.

If the saved file cannot be read or parsed, outgoing-only startup warns with its
path and the cause, preserves the file, and continues without filtering that
saved identity. Incoming-enabled startup refuses that file; it never silently
replaces the destination.

`--electrum-i2p` and `--esplora-i2p` retain their separate persistent
destinations and `STREAM FORWARD` paths (`i2p/electrum.priv`,
`i2p/esplora.priv`). They need `--i2p-sam`, not `--i2p-accept-incoming`, and the
same `127.0.0.1` reach as the onion switches. Wallet sessions retain their
existing recovery rule: rebuild the same destination and any forward, with the
wait growing from 1 to 300 seconds and resetting after 300 seconds of uptime.

NixOS: `services.rbitcoin.i2p.sam` / `i2p.acceptIncoming`; the unit
`After`/`Wants` `i2pd.service` when SAM is set. Do not start i2pd from this
module.

`--cjdns-reachable` treats BIP155 `fc00::/8` as the kernel CJDNS overlay: dial
with ordinary TCP (OS routing), advertise a `--listen` on that IPv6, keep tagged
rows in `peers` v2. Off (default): do not dial CJDNS; do not treat `fc00::/8` as
advertisable. `--only-net=cjdns` without the flag is a start error.

`--listen [fc00:…]:port` binds that address when the OS has it; no cjdns daemon
in-process and no TUN in CI. NixOS: `cjdns.reachable`; `After`/`Wants`
`cjdns.service`. Do not start a cjdns router from this module.

`--datadir` holds the node root (`store/`, `mempool/`, `peers`, `network`,
`rpc.token`, `rpc.sock`). Use one `--datadir` per network: the node never adds a
per-network subdirectory. `network` is one line, the network name and its P2P
message start (`signet 0a03cf40`), written on the first start. A custom
`--signet-challenge` has its own message start.

Once the file exists, a start on another network, or on another signet
challenge, refuses with `Wrong datadir for network?` before the store opens,
before any peer, and before RPC serves. A datadir with no `network` file, or an
empty one, adopts the network of the next start that passes the stored-genesis
check, and logs `datadir: no network marker in …; adopting …`. A fresh datadir
logs the same line on its first start.

Every signet shares one genesis block, so the first start after upgrading
chooses the signet for a datadir from before this file: start a signet datadir
once with its original `--signet-challenge`. If it is started with another
challenge first, that challenge is recorded and the original one is refused from
then on. After a listener binds,
`{datadir}/run/{health,p2p,electrum,esplora,rpc}.addr` is that socket (the
kernel port when the configured port is 0).

Omit `--datadir-cold` and the append-only files live there too. Set it to put
those files on another volume. The confirm pin path does not read them. The
files are `seqsigwit.body`, `seqsigwit.loc`, `txstat.*`, and `input.*`. Sizes
are the dated census in [`SCHEMA.md`](../../SCHEMA.md). Optional `blockfilter.*`
and `sp_tweaks.*` are created on that same volume when the indexes are enabled.
Reconstruct / `getrawtransaction` / block serve read `seqsigwit` and `input`.
Fee history and `getblockstats` read `txstat`. Filter and tweak serve read their
own indexes.

```
--datadir /mnt/nvme/rbtc --datadir-cold /mnt/hdd/rbtc-cold
# hot:  /mnt/nvme/rbtc/store/txout.body  (pin set, heads, Class C, scripthash)
# cold: /mnt/hdd/rbtc-cold/store/seqsigwit.body
#       /mnt/hdd/rbtc-cold/store/seqsigwit.loc
#       /mnt/hdd/rbtc-cold/store/txstat.body
#       /mnt/hdd/rbtc-cold/store/input.body
#       /mnt/hdd/rbtc-cold/store/blockfilter.body   # if the index exists
#       /mnt/hdd/rbtc-cold/store/sp_tweaks.body     # if the index exists
```

A hot-store sidecar `seqsigwit.reloc` records the split. Opening without
`--datadir-cold` then refuses. Do not leave a cold file in both places.

`--prune-seqsigwit` is not this split. It writes `{store}/seqsigwit.prune` (the
pruneheight) and keeps the 288-height window at
`{store}/seqsigwit.keep/{height}.ssw` on the **hot** store. The witness stem
(`seqsigwit.body`, `seqsigwit.loc`, and its off/ovf) stays a header, including
when those files sit on `--datadir-cold`. Enabling the flag on an archive copies
the kept heights out and cuts the stem. It does not delete `txstat`, `input`,
block filters, or tweaks.

A datadir that already has the prune sidecar refuses to start unless the flag is
set again (`datadir is pruned-seqsigwit; restart with --prune-seqsigwit
enabled`). Disconnect at or below that pruneheight fails closed. Moving an
existing datadir is operator `mv` (or copy+remove cross-device):

```
mkdir -p /mnt/hdd/rbtc-cold/store
mv /mnt/nvme/rbtc/store/seqsigwit.body /mnt/nvme/rbtc/store/seqsigwit.loc \
   /mnt/nvme/rbtc/store/seqsigwit.off /mnt/nvme/rbtc/store/seqsigwit.loc.ovf \
   /mnt/nvme/rbtc/store/txstat.body /mnt/nvme/rbtc/store/txstat.ovf \
   /mnt/nvme/rbtc/store/txstat.blk \
   /mnt/nvme/rbtc/store/input.loc /mnt/nvme/rbtc/store/input.off \
   /mnt/nvme/rbtc/store/input.body \
   /mnt/hdd/rbtc-cold/store/
# only when those indexes already exist:
mv /mnt/nvme/rbtc/store/blockfilter.idx /mnt/nvme/rbtc/store/blockfilter.body \
   /mnt/nvme/rbtc/store/sp_tweaks.idx /mnt/nvme/rbtc/store/sp_tweaks.body \
   /mnt/hdd/rbtc-cold/store/
```

**Advanced** IO/perf tunables may still use `RBITCOIN_*` (see below); they are
**not required** for normal signet/mainnet sync or tip follow.

## Scripthash census (read-only)

`rbitcoin-node sh-census --datadir PATH [--datadir-cold PATH] [--min-creates N] [--count-spends] [--walk-unstamped] [--large-key-spends [--group-creates N]]`
reads the scripthash index under `PATH/store` and prints, one `name value` per
line on stdout: keys by head mode (inline, slab, extent), the sum of their
creates, keys with more than `--min-creates` creates (default the
`--max-sh-creates` default), a power-of-two histogram (`creates_from_2^i`
counts keys with `2^i` up to `2^(i+1)-1` creates), and the size of every
`scripthash*` file. `--count-spends` adds the spend edges of `input.body`
(inputs with a parent), the upper bound of the rows a per-script spend list
holds; `--datadir-cold` names where the `input.*` files live when they are
on the cold volume.

An extent list whose last page has no stamped count (written by a build that
did not stamp it, and not appended to since) is reported apart as
`keys_extent_unstamped` and left out of `creates`, the histogram and the keys
above `--min-creates`. `--walk-unstamped` counts each such list instead by
following its pages from the first to the last and summing their entry
counts: `keys_extent_walked` and `walked_pages` say how many lists and pages
that took, and the walked keys join the other counts. The walk reads the
list's pages in 256 KiB windows, so a contiguous extent costs one read per
64 pages.

`--large-key-spends` bounds the spend postings of every key above
`--min-creates`. It loads each such key's create list and counts the inputs
of strong transactions, through the same stamp as `--count-spends`, whose
parent transaction is one of those creates: `large_key <creates>
<edges_upper> <spend_txs_upper>`, one line per key from the smallest, then
the sums `large_spend_edges_upper` and `large_spend_txs_upper`.
`spend_txs_upper` counts each spending transaction once per key. Both are
upper bounds, not exact counts: the parent output an input spends can pay
another script than the key's. Lists are loaded in groups of at most
`--group-creates` creates (default 67108864), 8 bytes per create plus a
bitmap of one bit per create fk up to the largest one in the group, and
each group is one more pass over `input.body`. A list that does not read
prints `unknown`; a Class A rewrite under a pass prints `large_spends
unknown` and no per-key numbers. The keys carry no scripthash: the main
heads store only values.

It never opens the store. It takes no lock, creates and writes no file, and
maps nothing: every file is opened read-only and read with `pread`, in reads
of at most 1 MiB. So it can run beside a node that keeps writing, under a
read-only mount, as any user that can read the files.

What a concurrent writer can do, and what the census does about it:

| Writer | Census |
|---|---|
| rewrites a head word (a key appends) | each block of head words is read twice; a word that differs, or decodes to no mode, counts in `unknown` |
| moves an extent's last page | the head word is read again after its page; a changed word or a page that is no extent page counts in `unknown`. An extent page with no stamped count counts in `keys_extent_unstamped`, outside `creates`. With `--walk-unstamped` a walk that does not decode, does not end at the last page, or sees the head word change counts in `unknown` |
| seals the ingest into a segment, promotes segments into the L1, or removes a segment | the overflow pass is repeated when an overflow file appears or goes during it, or when it starts between the two steps of a seal or a promotion (the newer file's mtime is not past the older one's), up to 5 passes; `overflow_unstable true` when none was clean. A segment gone before it opens counts in `segments_vanished` |
| appends Class A | the spend scan stops at the stamp it takes first, the smaller of `class_a.synced` and the logical `input.loc` rows (both printed) |
| rewrites Class A below the stamp (a reorg) | each window of 1024 creates is checked against its `input.off` checkpoint and the last window's rows are read again at the end; a mismatch prints `spends unknown` instead of numbers |

`spends_edges_strong` reads `strong_tx.body`, which can lag the node's memory
near the tip. Main shards without a `.packed` commit (a build in progress)
are not read and are counted in `unsealed_shards`.

Memory is fixed whatever the store size: two 1 MiB buffers for a head file,
four for the spend scan (`input.loc`, `input.off`, `input.body`,
`strong_tx.body`), one 4 KiB page, the 256 KiB walk window, 33 histogram counters, and the list of
`scripthash*` file names with their sizes. Progress lines go to stderr: one
per main shard, per overflow file and pass, per 1000 walked lists, and per
GiB of `input.body`.

## Scripthash spend index

`rbitcoin-node --sh-index --sh-spend-index [--sh-spend-backfill-read-kib-s N]`

For each script with more creates than a threshold, the node keeps the
transactions that spend the script's outputs: a second scripthash table,
`store/scripthash_spend.{body,head,ovf}`, and the tracked scripts in
`store/scripthash_spend.keys`. The threshold is `--max-sh-creates` when the
index is first built and stays with the index.

A tracked script has a height `live_from`. Its live list holds the
best-chain transactions spending its outputs at heights above `live_from`.
Spends at or below it are the script's history.

- **First start with the flag:** the index starts empty and the node runs
  normally. After `node: catch-up complete` a thread of its own scans the
  scripthash heads for scripts above the threshold, at
  `--sh-spend-backfill-read-kib-s` (default 1024) of disk reads averaged
  from its start, and names each one's script. The budget holds the disk
  reads of the scan's thread (`read_bytes` of `/proc/thread-self/io`, which
  the kernel counts where a read goes to the device, for a `pread` and a
  page fault alike), so a read the page cache answers costs nothing; while
  it names and tracks a script it holds the whole process's `read_bytes`
  instead, because those reads can run on IO worker threads. Without
  `/proc/thread-self/io` it holds the bytes the scan asks of the files,
  page cache hits included. Blocks keep connecting meanwhile.
  The scan reads the sealed main shards (`store/scripthash.head/NN.val`)
  in runs of 8 MiB of head words. After each run the scripts found in it
  are tracked from the scripthash watermark of that moment, and the
  position after the run is written with them: the keys file first, then
  `store/scripthash_spend.scan`, both synced. A restart continues at that
  position and logs
  `sh-spend-index: scan resumes at=shard NN slot S shards=… at_bytes=… of …`
  (`at=overflow` once the main shards are read); a scan without a readable
  position file logs `sh-spend-index: scan starts shards=… at_bytes=0 of …`
  and reads from the first shard, keeping the scripts already tracked. A
  position file that does not read, was written for another threshold, or
  names a shard sealed again since starts the scan over. The overflow
  layers (`store/scripthash.ovf`) change with every block and are read
  whole at the end, again until a pass reads every head word the same
  twice and the listing does not change under it; then the scan logs
  `sh-spend-index: scan done keys_above=… threshold=… shared_lists=… added=… live_from=… read_bytes=… charged_bytes=… slept_ms=… elapsed_ms=…`
  (counts of this run: `read_bytes` the bytes asked of the files,
  `charged_bytes` the disk reads the budget held, `slept_ms` the time slept
  for it) and removes the position file. The scan is done only when every
  key above the threshold is named and tracked.
  The scan names a key by its head word: the output scripts of the first
  create on the key's list whose scripthash the scripthash table reads from
  that word (the same 16-byte key in an ingest or segment record; the same
  slot of a main shard or the overflow L1, whose 64-bit tag two scripts can
  share). It reads the word again at naming time, so a list that moved to a
  larger slab or grew a page since the census is read at its new place.
  `shared_lists` counts keys named with more than one script, which share
  one list. A head word that differs between two reads is read again; in a
  main shard, a word that reads the same and does not decode or whose list
  does not read is read again three times. An overflow key that a seal or
  a promotion moved before it was named makes the scan read the overflow
  layers again (`sh-spend-index: a key moved in the overflow layers during
  naming; reading them again (pass N)`). Anything else stops the scan with
  an error that turns the index off until the next start, which builds it
  again from an empty keys file
  (`sh-spend-index: scan: …; the index is off until the next start rebuilds it`):
  a main-shard word that stays broken, a main shard with a `.val` and no
  pack commit, a list that does not read under the word the census read, a
  create without a transaction body, a create that pays no script with the
  key's word behind a record that still holds the key, and overflow keys
  that keep moving for 50 passes.
  A keys file written by a scan that named keys from their create lists
  (`SHSPKEY2`, `SHSPKEY1`) reads as a scan not done: the start removes
  `store/scripthash_spend.scan` and `store/scripthash_spend.unresolved`
  and the scan runs again from the first shard, keeping every tracked
  script, its `live_from` and its history; tracked scripts with a complete
  history are read from the index throughout. The keys file is written as
  `SHSPKEY4` at the scan's first checkpoint.
- **Sibling sweep:** a keys file older than `SHSPKEY4` with a complete
  history has scripts whose history was filled without tracking the
  scripts that share their head word. Such a file reads with the sibling
  sweep pending, and the first backfill round after the scan runs it
  before any history: one read of every output of the chain in fk order,
  as the history pass reads `txout.body`, through the highest connected
  fk when it started, at `--sh-spend-backfill-read-kib-s`. Each output
  script that is not tracked and reads a tracked script's head word is
  tracked from the scripthash watermark, and its history is filled by the
  next round. It reads `txout.body` up to the end of that fk and 2 bytes
  of `create.loc` per create; its first line names that sum and its time
  at the read budget:
  `sh-spend-index: sibling sweep scripts=… next_fk=… last_fk=… bytes=… read_kib_s=… eta_s=…`,
  its last
  `sh-spend-index: sibling sweep done creates=… tracked=… next_fk=… last_fk=… read_bytes=… slept_ms=… elapsed_ms=…`
  (`stopped` for a shutdown). The position goes to the keys file every 64
  chunks of 65,536 creates and at a stop, and the next start goes on from
  there. `ready` stays false until the sweep ends; tracked scripts keep
  being served throughout, and the progress phase is `sweep`.
- **Per block:** after the write-behind appends a block's creates, every
  script the block paid that is not tracked and now has more creates than
  the threshold is tracked from that block (`sh-spend-index: script … crossed
  … creates at height …`). Then the block's spends of tracked scripts are
  appended. A disconnect removes them from the live lists, removes the block's
  spends of scripts tracked from the block or above from their histories,
  and lowers every `live_from` at or above the block.
- **History backfill:** after the scan, the same thread fills each tracked
  script's history list: its spending transactions at or below
  `live_from`, at `--sh-spend-backfill-read-kib-s`. A round takes the
  tracked scripts whose history is not complete and picks one of two
  paths. Per script, fewest creates first, each script read as an unpaged
  join reads it, when their creates at 3 pages of 4 KiB each come to less
  than one sequential pass; otherwise one sequential pass for all of them.
  The pass reads `txout.body` once in fk order, hashes every output
  script, and for each output paying one of its scripts reads the spend
  slot (spend delta first, `spent.body` where a fold wrote, `spent.ovf`
  for a multi-spender slot). It keeps each spender in the best chain at or
  below the script's `live_from` of that moment, and sorts them through
  run files of 12 bytes per spender in `store/scripthash_spend.pass/`.
  After the last create it merges the runs script by script into the
  history lists, each spender checked again against the `live_from` of
  that moment, so a disconnect during the backfill cannot leave a spend
  above `live_from` in a history. The pass is resumable: its state file
  moves after each synced run, and a restart reads again from the first
  create whose spenders were only in memory; in the merge, a script
  already complete is skipped and any other is emptied and filled again.
  The pass covers the scripts pending when it started; scripts tracked
  later go in a later round, a round every 60 s. Each per-script history
  logs
  `sh-spend-index: history of script … done live_from=… creates=… spenders=… read_bytes=… slept_ms=… elapsed_ms=…`
  (the script in digest order, as `/scripthash/:hash` takes it; so does the
  crossing line),
  the pass one line per run and
  `sh-spend-index: history pass done creates=… outs=… edges=… runs=… run_bytes=… scripts_done=… spenders=… read_bytes=… slept_ms=… elapsed_ms=…`.
- **Progress without RPC:** the background thread logs
  `sh-spend-index: progress phase=… scan_done=… tracked=… history_done=… history_pending=… pass_next_fk=… pass_last_fk=… pass_runs=… pass_merging=… at_bytes=… of … (…%) proc_read_kib_s=…`
  when its phase changes (`scan`, `sweep`, `script`, `pass`, `merge`, `wait` between
  rounds) and every 10 minutes within a phase. The history fields are the
  `getindexinfo` ones; `pass=none` stands for the four pass fields when no
  pass is under way. In the pass read `at_bytes` is the bytes of
  `txout.body` plus `spent.body` up to the end of the last create read, of
  those up to its last create; in the sweep, the bytes it reads up to the
  end of the last create read, of those up to its last fk. In the merge `at_bytes` gives way to
  `scripts_done=… of … (…%) eta_s=…`: the tracked scripts with a complete
  history of all tracked, and the remaining time at the merge's rate since
  it began (`unknown` before it is 60 s old). Outside the pass, the merge
  and the scan it is `none`.
  `proc_read_kib_s` is the whole process's disk read rate from
  `/proc/self/io` since the last line of the same phase, block connects and
  clients included; `unknown` on a phase's first line and where the counter
  is missing.
- **Scan progress:** in the scan the `at_bytes` field is replaced by
  `slots=… of … (…%) run_s=… eta_s=… slept_ms=… counted_bytes=… charged_bytes=… thread_read_bytes=… thread_rchar=…`.
  `slots` counts 8-byte head words before the census position (the
  `scan resumes` line's `at_bytes` divided by 8 at a restart): the `.val`
  slots of the main shards, then the overflow head files in 8-byte steps.
  The position moves after every 1 MiB chunk of head words, but the line
  is logged at the first chunk of a run and then at the first chunk after
  each 10 minutes, so it comes later by up to the time one chunk spends
  under the read budget (its slot values are read too). A restart counts
  from the last written position. `run_s` is the time since this run
  started and `eta_s` the seconds still to go at this run's slot rate,
  `unknown` for the first 60 seconds of a run: its first chunks come from
  the page cache before the budget sleeps. `slept_ms` is the time slept for the read budget,
  `counted_bytes` the bytes the scan asked of the files (each chunk of head
  words twice, page cache hits included), `charged_bytes` the bytes the
  budget holds, and `thread_read_bytes` / `thread_rchar` the scan thread's
  disk reads and read syscall bytes in this run (`unknown` without
  `/proc/thread-self/io`).
- **Newest pages above the cap:** a script whose history is complete
  answers the Esplora `/address` and `/scripthash` pages (`/txs`,
  `/txs/chain`, `/txs/summary`) above `--max-sh-creates` from its lists:
  the newest creates and the newest spenders, not every output's spend
  slot. The lists must hold every block up to at most 8 blocks below the
  page's view (the write-behind lag, a short `?asof=`); those blocks are
  read from the block. Every Electrum call keeps the cap. A read the lists
  cannot answer is 503 `text/plain` with a fixed body (the contract is in
  `COMPAT.md`, section "scripthash spend index"):
  `scripthash spend index: building` with `Retry-After: 60` for a script
  not tracked yet or whose history is not complete,
  `scripthash spend index: view too far ahead` with `Retry-After: 10` for
  a farther view, and `scripthash spend index: page read budget exceeded`
  without `Retry-After` for a page that read more than
  `--max-sh-creates × 3` store pages of 4 KiB (30000 at the default), what
  a join at the cap reads at 3 pages per create. The pages are counted on
  the request's thread from before the spend lists are read; the page
  checks them after each block of the gap, after each read of the lists,
  before each spending transaction's inputs are read, and once more when
  it is built. A page reads the create list and the spend lists by fk
  range from the first transaction of the cursor's block (newest first:
  of the block above it), a few store pages at a time, never the whole
  list. A cursor that is not
  the script's history is 422 `after_txid not found` first.
  Above `--heavy-sh-creates` creates plus spending transactions a page
  takes the heavy turn. Pages with `?order=asc` (oldest first) are read
  the same way from the oldest end, and refused the same way. A page with
  `?offset=K` (`/txs/chain`) first walks the create list and the spend
  lists together by fk, from the end the page starts at, up to the block
  that holds row `K`; the walk reads only the lists (heights and strong
  bits are in memory) and is counted against the same budget. The page is
  then read from that block. Each such page logs
  `sh-spend-index: reader page creates=… spenders=… rows=… reads=… read_bytes=… pages=… elapsed_ms=… order=asc|desc budget_pages=… budget=…`:
  the reads the request handed the kernel on its thread (`pages` are the
  4 KiB pages they touch, from the page cache or the disk; `budget_pages`
  the pages counted against `budget`, including the gap's blocks;
  `creates` the script's creates, `spenders` its list entries plus the
  gap's spending transactions). The same page
  through the join, under the cap or with it raised, logs the same numbers
  at DEBUG in the `query` category (`rbitcoin-cli logging '["query"]'`):
  `sh-page: join page creates=… rows=… reads=… read_bytes=… pages=… elapsed_ms=…`.
- **`/utxo` and stats above the cap:** the same script answers Esplora
  `/utxo` and the `/address` and `/scripthash` stats from its lists, under
  the same gap and heavy turn, and with the same 503 bodies: each output's spender is taken
  from the script's spending transactions, not from its spend slot. They
  read every create and spending transaction, so their cost grows with
  the script and their bound is on entries: above
  `--max-sh-creates × 3 × 10 / 13` creates plus spending transactions
  (23076 at the default) they stay 503
  `scripthash spend index: page read budget exceeded`, before the lists
  are read. Each
  such read logs
  `sh-spend-index: reader join outs=… spenders=… reads=… read_bytes=… pages=… elapsed_ms=… budget_pages=… budget=…`.
  `--utxos-limit N` (conf `utxos_limit=`, default 500, as Blockstream
  electrs) answers such a `/utxo` with 400
  `Too many unspent transaction outputs (>N). Contact support to raise limits.`
  when it holds more than N unspent outputs, before or after the mempool
  is laid over it; with `--sh-totals` holding the script, its kept totals
  decide before the lists are read. Electrum keeps the cap.
- **Restart:** the keys file is written before the scripthash `include_hwm`
  moves, and a replayed block adds nothing twice. After each flush of the
  spend table, `store/scripthash_spend.applied` holds the height through
  which the lists hold every block; a start takes the lower of it and the
  recovered scripthash watermark.
- **Catch-up of the live lists:** when the applied height is behind the
  scripthash watermark or unknown (a run without the flag, a store without
  `scripthash_spend.applied`, the Class A tail backfill of a Direct start,
  the rebuild of a degraded scripthash index), the node empties every live
  list and applies the spends of each block from the lowest `live_from` up
  through the watermark again, holding the scripthash appender, and logs
  `sh-spend-index: live lists rebuilt applied_was=… through=… from=… blocks=… scripts=… postings=… elapsed_ms=…`.
  It runs when the index opens, after a path that moves the watermark to the
  tip, and before a block the write-behind applies above a gap. The
  histories come from the spend slots and stay as they are. A script that
  crossed the threshold in one of those blocks is tracked when a later
  block pays it. The `getindexinfo` per-block counters include the blocks
  applied again.
- **Errors:** an error in this index never stops the chain or the create
  index. The index turns off for the rest of the run with a WARN line naming
  the error, `getindexinfo` shows `disabled_reason`, and the keys file is
  removed. The next start then builds the index from scratch, as on its first
  start: the scan reads every scripthash head again at the read budget (the
  scan's INFO line gives its bytes and time), and every live list starts
  again at the new `live_from`.
- **Turning it off:** start without the flag and delete
  `store/scripthash_spend.*`. Nothing else reads these files.

`getindexinfo "scripthashspendindex"`:

| Field | Meaning |
|---|---|
| `synced` | the scan ended, the write-behind is at the tip, and the index is on |
| `best_block_height` | the scripthash watermark |
| `threshold` | scripts with more creates are tracked |
| `scan_done` | the scan for scripts already above the threshold ended |
| `tracked_scripts` | scripts tracked |
| `disk_bytes` | allocated bytes of `store/scripthash_spend.*` (the file lengths on Windows) |
| `blocks` | blocks the index saw since the start |
| `scripts_counted` | untracked scripts whose create count was read after an append |
| `crossings` | scripts tracked by a block since the start |
| `postings` | spending transactions appended since the start |
| `count_ms`, `rows_ms`, `append_ms` | time in those counts, in reading the blocks' spends, and in appending them |
| `history_done` | tracked scripts whose history is complete |
| `history_pending` | tracked scripts whose history is not |
| `history_pass` | the sequential pass under way, else `null`: its `scripts`, the `next_fk` it reads, its `last_fk`, its `runs` on disk, and `merging` once it has read its last create |
| `history_scripts_run`, `history_postings`, `history_read_bytes`, `history_ms` | since the start: histories completed, spending transactions appended to them, the process's disk reads during the backfill, and its time, sleeps included |
| `disabled_reason` | why the index is off, or `null` |

## Scripthash spend backfill probe (dry run)

`rbitcoin-node --sh-index --sh-spend-backfill-probe RANK:N[/K][@SKIP][:random] [--sh-spend-backfill-probe ...] [--sh-spend-backfill-read-kib-s N] [--sh-spend-backfill-pause-ms N]`

After `node: catch-up complete`, a thread of its own runs the read loop of the
spend backfill for scripts above `--max-sh-creates`, writing nothing, and logs
one INFO line per probe window. It measures what that backfill would read before it
exists:

1. One census pass, as `sh-census --walk-unstamped`, lists every key above
   `--max-sh-creates` and sorts them by creates. Rank 1 has the fewest. This
   pass reads every scripthash head file once and is not paced; its line
   gives its own `elapsed_ms`.
2. For each probe, the key at `RANK` is resolved to its script: the one output
   script hash common to its first creates whose list in the scripthash table
   starts with the listed creates.
3. The first `N` strong creates of that script, oldest first, are read in
   waves of 4096, as an unpaged join reads them: each create's outputs
   paying the script, then their spend slots through the spend delta and
   `spent.body`, the multi-spender list, and the strong check.

Which creates a probe reads:

| Form | Reads |
|---|---|
| `RANK:N` | the first `N` creates |
| `RANK:N@SKIP` | `N` creates after the first `SKIP` |
| `RANK:N/K` | `K` windows of `N/K` creates: the script's strong creates are cut into `K` equal segments, and window `i` (from 0) reads from the start of segment `i`, never past its end. `K` is 1 to `N` |
| `RANK:N/K@SKIP` | the same windows, each starting `SKIP` creates into its segment |

`RANK:N/K@SKIP` beside `RANK:N/K` reads windows next to the first set
rather than on it, so the second probe does not find the first one's pages
in the page cache. Each probe loads the script's whole create list once
(8 bytes per create in memory, read without the budget).

Each window is its own pass with its own pacing and its own line. A
`:random` suffix (`RANK:N/K:random`) sets `POSIX_FADV_RANDOM` on
`create.loc`, `txout.body` and `spent.body` for the probe, so a read brings
in only the pages it asks for, and sets the default back afterwards. The
advice holds for the open file, so the node's own reads of these files run
without read-ahead while the probe runs. Where `posix_fadvise` does not
exist (anything but Linux), `:random` reads with the default read-ahead,
logs that once, and the line says `fadvise=unsupported`.

The loop is paced by the process's disk reads (`read_bytes` of
`/proc/self/io`): after each wave it sleeps until the bytes read since its
start, over the time since its start, are at most `--sh-spend-backfill-read-kib-s`
(default 1024), then for `--sh-spend-backfill-pause-ms` (default 0). Reads of
the node beside it count as well, so it only errs slow. Without
`/proc/self/io` only the pause applies.

The probe line:

| Field | Meaning |
|---|---|
| `rank`, `of` | the rank asked for and the keys ranked |
| `window`, `skip` | the window and the probe's window count (`2/10`), and the strong creates before it |
| `fadvise` | `normal`, `random`, or `unsupported` (asked for `:random` where it does not exist) |
| `key_creates` | the key's creates as the census counted them |
| `strong_creates`, `creates` | the script's strong creates at the pinned view, and those read |
| `outs`, `spent_outs`, `spenders` | outputs paying the script, those spent, and their strong spenders |
| `backend` | the read backend of the node (`RBITCOIN_IO`, default io_uring where available) |
| `read_kib_s`, `pause_ms`, `elapsed_ms`, `slept_ms` | the pacing and the time it took |
| `read_bytes`, `rchar`, `syscr` | `/proc/self/io` differences over the probe, the whole process |
| `pages_per_create`, `pages_per_s` | `read_bytes` in 4 KiB pages, per create read and per second |

With io_uring, reads the kernel completes in its own workers do not show in
`rchar` and `syscr`; `read_bytes` counts them. A probe the rank does not reach,
or whose script does not resolve, logs `failed` with the reason. A node shutdown
stops the loop before its next wave.

## Scripthash extra-outputs probe (dry run)

`rbitcoin-node --sh-index --sh-outputs-probe [--sh-spend-backfill-read-kib-s N] [--sh-spend-backfill-pause-ms N]`

A script's create count counts each transaction paying it once; an unpaged
read counts every output paying it against an outputs bound derived from
`--max-sh-creates` (`N * 3 * 10 / 13`). A
transaction that pays a script several times adds one create and several
outputs, so a script at or below the cap in creates can be above it in
outputs, and the census, which counts creates, does not list it.

After `node: catch-up complete`, on the probe thread and after any
`--sh-spend-backfill-probe`, the probe reads every output of the chain once,
in fk order, in chunks of 65536 creates, as the sibling sweep of the spend
index reads them, paced the same way. For each transaction it keeps, per
script the transaction pays more than once, the outputs beyond the first.
After the last create it reads the create count of every script it kept,
pacing every 4096 reads. It writes nothing and logs one line:

| Field | Meaning |
|---|---|
| `done`, `stopped` | it read every create, or a shutdown stopped it; the counts cover what it read |
| `cap` | `--max-sh-creates` |
| `last_fk`, `creates`, `outputs` | the highest connected fk at its start, and the creates and outputs read |
| `entries`, `extra` | scripts some transaction pays more than once, and their outputs beyond the first in each such transaction |
| `capacity`, `table_bytes` | the map's capacity at the end, and the bytes of its table: one 36-byte slot and one control byte per bucket, without a fixed tail of at most 16 bytes |
| `over_cap`, `over_cap_max_outputs` | scripts at or below the cap in creates and above it in outputs, and the most outputs one of them has |
| `read_bytes`, `slept_ms`, `elapsed_ms` | `/proc/self/io` read bytes of the process over the run (`unknown` without it), and the time |

The map holds at most one entry per two outputs read. Its memory is the
reason for the probe: the line gives it before anything keeps such a map.

## Logging

Operational logs go to **stderr** with UTC timestamps:

```
2026-07-15T03:04:26.725Z INFO  rbitcoin-node starting version=… network=mainnet …
```

| Control | Values |
|---------|--------|
| `--log-level LEVEL` | `error` `warn` `info` `debug` `trace` `off` |
| `RBITCOIN_LOG` / `RUST_LOG` | advanced fallback if CLI omits `--log-level` |

Default: **info**. CLI wins over env.

DEBUG and TRACE lines belong to a category (`mempool`, `p2p`, `ibd`, …). At
`debug` or `trace` every category starts on. Below that every one starts off.
Turn one on for a while without a restart, then put it back:

```bash
rbitcoin-cli logging '["mempool"]'
rbitcoin-cli logging '[]' '["mempool"]'
```

A TRACE line also needs `--log-level trace`. The change does not survive a
restart. Names and rules: [`docs/rpc.md`](../rpc.md) (`logging`).

### Tip-follow (every block)

After IBD, each accepted tip extension logs one **info** line:

```
tip: best=<hash> height=<n> version=<v> tx=<n> date=<unix>
```

Emitted from the tip-follow / wire accept path (`ChainHub::connect_at`). IBD
bulk confirm does **not** spam this line per block — use the periodic IBD status
below. Core functional tests still grep `UpdateTip: …` via the debug.log map
([`docs/core-functional.md`](../core-functional.md)).

### Tip-follow status lines (after catch-up + tip SH ready)

| Line | Level | Use |
|------|-------|-----|
| `tip: perf` | DEBUG | One JSON object every ~5s: follow peers, blocks this window, mempool accept/reject + wall µs, inv/getdata/announce, Esplora/Electrum req counts + avg/max µs, historical block serve (`serve_n`, `serve_bytes`, `serve_tx`, `serve_avg_us`, `serve_max_us`), and SV2 (`sv2_checks`, `sv2_builds`, `sv2_build_avg_us`, `sv2_build_max_us`; zeros without `--sv2-tp-listen`) |
| `tip: accept` | DEBUG | One JSON object per accepted tip block: `_ns` timings for wall/load/script/class_a/class_c/spend/strong/tip/lookup/structural/drain/mp_strip/pres/bf, `bf_lag`, `sh_lag`, and an `sh` object (not emitted on reject) |
| `tip: best=` | INFO | New best hash/height after connect |
| `tip: slow connect` | INFO | Only for a tip-follow connect of at least 3 s (`SLOW_CONNECT_LOG`): `height=` `hash=` `total_ms=` `script_ms=` `write_ms=` `sh_collect_ms=` `strip_ms=` `compact_ms=` `other_ms=`. `write_ms` excludes the scripthash collect; `compact_ms` is the pool compaction inside the strip and already counted in `strip_ms`; `other_ms` is lookup, load, the mempool intersect and waits. One line per block, nothing per transaction |
| `mempool: slow compact on accept` | INFO | Only when an accept compacts the pool first and that takes at least 3 s (`SLOW_ACCEPT_COMPACT_LOG`): `ms=` `live=` `rebuilt=`. The accept holds the pool write lock for that time, and reads wait on it. `rebuilt=true` means the compaction fell back to reloading the graph |
| `mempool: compact rebuilds the pool graph from disk` | WARN | A pool compaction whose store rewrite failed, or whose live rows were not the graph's entries, reloads the graph from the store instead of renumbering its slots. The reason follows the colon. Not expected in normal operation |
| `cmpct reconstruct` | INFO | Per compact reconstruct: fill sources (`prefill`/`mempool`/`extra`/`orphan`) and `fetched=` `blocktxn` count/bytes. `fetched=0/0` means no getblocktxn round-trip. Getdata fallback: `getdata missing=` |
| `node: tip=…` | DEBUG | Same height change plus `follow_live` (use `tip: best=` at info) |
| `txrelay: getdata wtx` | TRACE | One line per peer `MSG_WTX` getdata (counts are on `tip: perf`) |
| `txrelay: received tx` | TRACE | One inbound tx |
| `p2p: headers sync` | INFO | Headers path that meets min-work (or a noban peer) |
| `p2p: ignore low-work headers` | INFO | Headers announcement below `--min-chain-work` |
| `outbound peer headers chain has insufficient work` | INFO | Outbound full-relay or block-relay peer dropped during initial block download. The `headers` message ended that peer's chain under `--min-chain-work` |
| `p2p: header … missing pow proof` | INFO | Unrequested header without anti-DoS POW |
| `p2p: accept dropped … (prev not found)` | INFO | Unrequested block whose parent is unknown |
| `p2p: initial getheaders` | INFO | First getheaders after connect |
| `p2p: headers sync timeout` | INFO | Headers-sync peer stalled (`disconnect` or `keep`) |
| `p2p: session … closed` | DEBUG | Clean session end. Unexpected end stays **WARN** `p2p: session … ended` |

Requires **tip mode** (`node: catch-up complete … tip tracking`). During IBD use
`ibd: progress` at INFO; enable the DEBUG detail with `--log-level debug` (every
category on) or with the runtime `logging` RPC (`logging include ["ibd"]`,
`["store"]`).

Each JSON line has `ts` (unix milliseconds). A full IBD is every `ibd: perf`
compact line; the full line is the slower diagnostic sample.

### IBD status lines

| Line | Level | Category | Cadence | Use |
|------|-------|----------|---------|-----|
| `ibd: progress` | INFO | — | ~5s | Tip rate, `loadq`/`scriptq`/`writeq`, `txs=` (Class A create count), horizon, tip ETA, **`bq soft=n/win RAM=`** (in-RAM body queue. Soft densify: under ~100 MiB free ahead, over that only ~1 min confirm window, at/over 1 GiB assign-stop holes within that window and not past fetched_hi) |
| `ibd: confirm waiting on the unproven lead` | INFO | — | ~30s while confirm is held | Cap height, matched height, header-walk height, and either walk work as a percent of minimum chain work, `clock behind`, or `no anchor`. `bytes` means the byte lead stopped confirm before the height cap |
| `ibd: perf {json}` | DEBUG | `ibd` | ~5s | Compact headline: `dominant`, confirm pace, queues, BQ/hole/peers, `load`/`script`/`write`, `class_c`, `tip_flush_wait`, `spend`, RSS |
| `ibd: perf_full {json}` | DEBUG | `ibd` | ~30s or slow | Full `IbdPerfSample`: every retained stage timer, RSS split, `work`/`owned`/`conf_pipe`. Zeros are included; `load_ms` is pin+assemble only |
| `store: spend delta gen=` | INFO | — | per checkpoint | Compact checkpoint summary: `gen`, `since_ms`, new/dense bytes, carried, segments, written, `notes_ram`, `total_ms` |
| `store: spend delta … timing` | DEBUG | `store` | per checkpoint | Detailed checkpoint timing, plus `bytes`, `live`, `spent_body`, the lifetime counters, and `written_per_body_permille` |
| `store: spend delta open` | INFO | — | once, at open | `segments`, `bytes`, `live`, `spent_body`, `written`, `records`, `idx`, `folded`, `fold_records`, `notes_ram` |

Default INFO is `ibd: progress` plus the compact spend checkpoint line.
`--log-level debug` adds the compact/full JSON and the DEBUG checkpoint detail.
`logging exclude ["ibd"]` hides the perf lines while leaving INFO intact.
`logging exclude ["store"]` hides the checkpoint detail. `tip: accept` is the
same kind of JSON line at DEBUG; `tip: best` stays INFO. Pipeline roles:
[`docs/concurrency.md`](../concurrency.md). Head files:
[`docs/heads.md`](../heads.md).

`pin_txid%` is stamp `txid→create_fk` from the load-batch skeleton vs leftover
`tx.head` (IBD skeleton path should stay at 100%). `pin_hit%` is load outs
adopt/plan reuse — this-window range-fills are `pin_new` only.

**Tip hole / peer hygiene:** `hole=` on the progress line is the fetch gap from
tip+1 to the next in-hand body (confirmed, still on the BQ, or already taken
onto loadq). Peer speed is one EWMA of all received bytes while that peer has
block getdata in flight.

Tip+1 getdata races up to 4 peers ranked by expected drain time
(`(queue+1)/EWMA`), not by inflight count, only once the body queue meets any
of: a quarter of the ~1 min confirm window in blocks, a quarter of the
configured assign-stop (default 1 GiB, `RBITCOIN_BLOCK_QUEUE_BYTES` /
`RBITCOIN_BLOCK_QUEUE_GB`), or 1000 blocks.

The count is the queue's total blocks and bytes, so gaps count. The ~100 MiB
free floor still only limits how far densify looks.

Below all three, the gap is the frontier: tip+1 gets one peer and densify keeps
filling ahead.

Later contiguous holes in a real tip hole get one racer until tip+1 is in hand.

A hole owner still serving other getdata (densify FIFO) is dropped from that
hash so a peer that can start the hole can race, once it has held the hash ≥5s
and a free peer's expected drain time is at most half the owner's. A hole owner
with no qualifying rx is dropped when a sibling is pulling. A solo owner that
has held the hash ≥30s is dropped when another peer exists.

Getdata cannot be cancelled, so a dropped owner keeps the request, still counts
toward its in-flight queue and toward that hash's race cap, and is never asked
for that hash again. A hash is sent to at most its cap of peers (4 on tip+1, 1
on a later hole in the gap), including peers dropped from the race who still owe
it.

When `hole=` is 0, at most one extra racer is added on the first later gap in
the 32-window, and only if that owner is missing, has held the hash ≥30s, or ≤
pack-median/4.

Densify default is 32 in-flight hashes per peer (half of the 64-block per-peer
ceiling; none while a quarter-full tip hole is open, so getdata queues can drain
for tip+1); 64 only for an EWMA outlier at ≥ 2× pack median.

WARN `ibd: peer[…] stalled` is 30s without a requested block, decode-fail, or
NotFound after the last getdata write. Time with an empty window, and time a new
getdata spends queued before that write, does not count. A later getdata write
starts a new 30s even when older hashes are still outstanding.

A `--connect` (or `--trust-peer`) peer that stalls is not disconnected, as in
Core. When another connected peer could fetch its blocks, INFO `ibd: Pausing block
downloads from stalling manual peer=… for 120 seconds` hands its block getdata
to the other peers, and it is sent none for two minutes on the node clock. With
no such peer (a sole `--connect` or `--trust-peer`, or every other peer paused),
it keeps its getdata and is not paused. The check runs again after another 30s.

When no peer is left taking block requests (the others disconnected or are
paused), every paused peer resumes at once with INFO `ibd: Resuming block
downloads from manual peer=…: no other peer takes block requests`. Either way it
stays connected and still serves headers.

WARN `ibd: peer[…] relative-slow` is a quarter-median outlier (cluster gate
keeps a uniformly slow pack). Every IBD disconnect (stall, relative-slow, a
second missed header ask, off-path headers, an undecodable or mutated block, or
an outbound headers chain under `--min-chain-work`) hands that peer's block
getdata back to densify when it drops the peer (`apply_peer_dead`). Slow or
constrained uplinks: [Slow / constrained uplink
(IBD)](field-notes.md#slow--constrained-uplink-ibd).

**Create pins:** pipeline-local only (`batch_pin` / `BatchParents`). No process
pin FIFO. Header plans via ConfirmParentCache.

Just-confirmed **identity + full create outs** stay on in-flight until a later
lookup wave snapshots drain+fence past the pack height and load finishes that
wave's last in-flight read. Class A commit drops the decoded block and leaves
the outputs. Not a coins cache.

**Archive `tx.head` split:** `plan_batch … head_rd=` is parent **read** resolve
(`get_fk_by_txid_batch`, with `probe` / `idx` / `body` subtimers).
`class_a_commit … head=` is create **insert** (`head_insert_many`). Pipeline
pins stay on the plan (`batch_pin`); no process denserels seed.

**Archive head resolve:** streaming — **FdOnly** page-coalesced head probe +
**FdOnly** `create.loc` + **`txid.body`** identity via **io_uring or pread**
(deepest-cand-first). **Class A `txout` / `seqsigwit` / `spent` + `create.loc` /
`seqsigwit.loc`, `tx.head`, header head, SH head/body, and spenders are fd
pread/pwrite**. Full modality matrix:
[`docs/io-modality.md`](../io-modality.md).

## Health probes and metrics

`--health-listen [ADDR]` binds a small HTTP listener at the very start of
`rbitcoin-node`, before the store opens. RPC binds before a catch-up that may
wait for peers, so `stop`, `addnode`, and status calls remain available while it
waits. Otherwise it binds after catch-up and the scripthash materialize.

Electrum and Esplora bind only after catch-up finishes, tip work meets
`--min-chain-work`, and (with `--sh-index`) that index materializes. On mainnet
those can take minutes (a schema backfill) to hours (IBD). Because
`--startup-notify` runs when the node enters tip-follow, it can fire before
deferred Electrum or Esplora listeners bind whenever tip work is still below
`--min-chain-work` or `--sh-index` is still catching up. The health listener
answers through all of it. A configured listener that cannot bind stops the node
with exit 1 when its turn comes, so a busy RPC, Electrum, Esplora, or SV2 port
can end a run after catch-up.

| Route | Answer |
|-------|--------|
| `GET /healthz` | `200 ok` in every phase. The process is up and serving HTTP |
| `GET /readyz` | `200 ok` when the node follows the tip; otherwise `503 not ready: <reason>` |
| `GET /progress` | `200`, JSON: the phase, the long stage running now, and the last one to end ([Progress](#progress)) |
| `GET /metrics` | Prometheus text format with `--metrics`; 404 without it |

Other paths are 404 and other methods 405. Requests carry no body and no auth,
and time out after 5 s (408).

`/readyz` runs at most 4 checks at once and `/metrics` one render at a time.
Past that a request answers 503 at once (`not ready: busy`, `metrics: a scrape
is already running`) instead of queueing, and a timed-out check keeps its slot
until it returns. `/progress` reads in-memory counters under one short lock, so
it has no cap. A non-loopback bind logs a WARN: keep the port on loopback or a
probe-only network.

`/readyz` reports the first failing check, in this order:

| Reason | Meaning |
|--------|---------|
| `busy` | 4 checks are already running, so this one did not start |
| `opening` | Store open: schema migration, backfill, spend replay |
| `starting` | P2P, mempool, and proxy bring-up |
| `catch-up` | Initial block download |
| `indexing` | Tip-mode entry (scripthash materialize), follow peers, listeners |
| `stopping` | Shutdown flush |
| `electrum listener down` | The Electrum accept task stopped without a clean shutdown |
| `initial block download` | Same value as RPC `getblockchaininfo.initialblockdownload` (`--max-tip-age`, `--min-chain-work`). Latches off after the first exit, as in Core |
| `tip stale (last block Ns ago)` | The non-latching half of that check: the tip block is older than `--max-tip-age` (default 24h). This still fires after IBD has latched off, so a node that later loses every peer stops being ready |
| `tip N blocks behind headers` | `headers - blocks` is over 6 |
| `scripthash index N blocks behind tip` | With `--sh-index`, the index trails the tip by more than 6 (`sh_lag` on `tip: accept`) |

Point liveness at `/healthz` and readiness at `/readyz`. Never use `/readyz` for
liveness: a restart during a migration or IBD starts that work over.

```yaml
livenessProbe:
  httpGet: { path: /healthz, port: 9332 }
  periodSeconds: 10
readinessProbe:
  httpGet: { path: /readyz, port: 9332 }
  periodSeconds: 10
```

A k8s `httpGet` probe connects to the pod IP, so in a pod use `--health-listen
0.0.0.0:9332` and keep the port off any Service.

### Progress

`GET /progress` shows where a long stage is, at any `--log-level`. The INFO
progress lines for these stages count the same units. At `warn` this is the only
view.

```console
$ curl -s 127.0.0.1:9332/progress
{"done":731000000,"elapsed_secs":15120,"eta_secs":9328,"finished":{"done":64,"elapsed_secs":2210,"stage":"scripthash keys merge","total":64},"percent":61.84,"phase":"indexing","stage":"scripthash postings collect","total":1182000000}
```

`percent` is `null` only when the total is unknown, and rounds down, so it reads
100 only when the stage is done. `eta_secs` extrapolates this run's rate: a
stage resumed after a restart starts at the work already done (so `percent` does
not drop to 0) but times only what it does now. `eta_secs` is `null` until this
run has done some work and again at 100% (a stage can sit there while it flushes
or installs what it built).

`/progress` is the always-on human view of these numbers. `/metrics` (opt-in)
carries the same done and total for Prometheus.

When stages nest, the body shows the one begun last. `finished` is the stage
that ended most recently, with its numbers at the end, or `null` before any has
ended. `done` short of `total` means it stopped on an error or cancel. `done`
equal to `total` does not prove success, since a stage can still fail while it
flushes or installs, so check the log for an ERROR. With no stage running, the
body is the phase, `"stage":null`, and `finished`.

Every body also carries `sh_spend_index`: `null` without `--sh-spend-index` or
before the chain is open, else the spend index's state, the same object the
unix-socket Esplora route `GET /internal/sh-spend-index` answers, with the
fields `ready`, `phase`, `scan_done`, `tracked`, `history_done`,
`history_pending`, `done`, `total`, `percent`, `eta_secs`,
and `disabled_reason`.

`ready` turns true once the scan is done and every tracked script's history
is complete; from then on no read above `--max-sh-creates` answers
`scripthash spend index: building`. `phase` is `wait`, `scan`, `script`,
`pass` or `merge`. `done` and `total` are the scan's 8-byte head words, the
pass read's bytes, or in the merge the tracked scripts with a complete
history and all tracked, `null` in the other phases. `eta_secs` is `null` until
the phase's run is 60 s old; in the scan it is then the `eta_s` of the
scan's progress line (the rate of this run on the scan's clock), in the
pass and the merge the rest at its rate since the phase started.

| `stage` | `phase` | Unit of `done` / `total` | Matching INFO line |
|---------|---------|--------------------------|-------------------------------|
| `tx.head rebuild` | `opening` | Txids in sealed ranges, counted as each range seals | `tx.head rebuild progress` (prints only after every range seals) |
| `tx.head backfill` | `opening` | Bodies in `tx.head` after a crash left it behind Class A, starting at those already there | `tx.head lags Class A covered= n=` (start only) |
| `input backfill` | `opening` | Class A creates with input edges, including ones done before a restart | `input backfill progress` |
| `scripthash keys collect` | `indexing` | Class A creates scanned (pass 1) | `scripthash keys collect scanned=` |
| `scripthash keys merge` | `indexing` | Head shards sealed (a merge finishing key files an older build left starts at the shards that need no merge) | `scripthash keys merge shard=` (one line per shard) |
| `scripthash postings collect` | `indexing` | Class A creates scanned (pass 2) | `scripthash postings collect scanned=` |
| `scripthash pack` | `indexing` | Head shards packed and published | `scripthash unsorted pack shard= shards=` |
| `blockfilter build` | `starting`, `indexing`, `following` | Heights with a BIP158 filter, from 0; `total` follows the tip while it builds | `index: build next= tip=` (both indexes on one line) |
| `sp_tweaks build` | `starting`, `indexing`, `following` | Heights with BIP-352 tweaks, from the tweak origin (the taproot height by default); `total` follows the tip | `index: build next= tip=` |

Other work in these phases (for example spend replay at open, or the scripthash
catch-up after the build) has no stage yet and shows `"stage":null` while it
runs. The two index stages appear only while that index is at least 64 heights
behind the tip: the startup repair of a short restart gap (`starting`), or the
`rbtc-idx-wb` build after `--block-filter-index` or `--sp-tweaks` is turned on
later, which keeps running into `following`.

They count committed heights, so each ends once its index passes the tip.
Following the tip one block at a time registers no stage. The counters are per
process, which matters only when several nodes share one (tests).

`/readyz` still answers with the phase alone (`not ready: indexing`); poll
`/progress` for how far along it is. With `--metrics`, every running stage is
also on `/metrics` (below).

### Metrics

`--metrics` (needs `--health-listen`) adds `GET /metrics`. Gauges are values the
node already publishes on RPC, a log line, or `GET /progress`, under a name that
says which. Counters are the process-lifetime totals behind the 5s DEBUG `tip:
perf` line; that line still prints only the change since its previous sample.

A scrape runs on the blocking pool: chain reads (`best_header_height`, the tip
header, `in_ibd`, and scripthash lag with `--sh-index`), one peer snapshot and a
byte-total walk, and one mempool fold for `rbitcoin_mempool_bytes` (the same
fold as `getmempoolinfo`) plus the min-fee, weight cap, orphan count, and
unbroadcast count, and one short lock on the progress registry. NixOS:
`services.rbitcoin.health.enable` and `services.rbitcoin.metrics`
([setup](setup.md#nixos-service)).

| Metric | Type | Equals |
|--------|------|--------|
| `rbitcoin_build_info{version,network}` | gauge | `1`; version and `network=` from the startup line |
| `rbitcoin_phase{phase}` | gauge | `1` for the current `/readyz` phase, `0` for the others |
| `rbitcoin_ready` | gauge | `1` when `/readyz` is 200 |
| `rbitcoin_blocks` | gauge | `getblockchaininfo.blocks` |
| `rbitcoin_headers` | gauge | `getblockchaininfo.headers` |
| `rbitcoin_tip_time_seconds` | gauge | `getblockchaininfo.time` |
| `rbitcoin_initial_block_download` | gauge | `getblockchaininfo.initialblockdownload` |
| `rbitcoin_verification_progress` | gauge | `getblockchaininfo.verificationprogress` (`blocks/headers`) |
| `rbitcoin_tip_age_seconds` | gauge | Seconds since `getblockchaininfo.time` |
| `rbitcoin_difficulty` | gauge | `getblockchaininfo.difficulty` |
| `rbitcoin_connections{direction="in"\|"out"}` | gauge | `getnetworkinfo.connections_in` / `connections_out` |
| `rbitcoin_peers{network}` | gauge | Count of `getpeerinfo` rows for `ipv4`, `ipv6`, `onion`, `i2p`, `cjdns`, `not_publicly_routable` |
| `rbitcoin_peer_time_offset_seconds` | gauge | `getnetworkinfo.timeoffset` |
| `rbitcoin_network_receive_bytes_total` / `_transmit_bytes_total` | counter | `getnettotals.totalbytesrecv` / `totalbytessent` |
| `rbitcoin_mempool_transactions` | gauge | `getmempoolinfo.size` |
| `rbitcoin_mempool_bytes` | gauge | `getmempoolinfo.bytes` (virtual size) |
| `rbitcoin_mempool_min_fee_sat_per_vb` | gauge | Minimum mempool feerate in sat/vB. `getmempoolinfo.mempoolminfee` is BTC/kvB |
| `rbitcoin_mempool_max_weight` | gauge | Mempool weight cap. `getmempoolinfo.maxmempool` is that cap in virtual-size bytes (weight/4) |
| `rbitcoin_mempool_orphan_transactions` | gauge | `getmempoolinfo.orphanage.size` |
| `rbitcoin_mempool_unbroadcast_transactions` | gauge | `getmempoolinfo.unbroadcastcount` |
| `rbitcoin_scripthash_lag_blocks` | gauge | `tip: accept` JSON `sh_lag` (with `--sh-index`) |
| `rbitcoin_esplora_requests_total` / `_request_seconds_total` | counter | Lifetime sum of `tip: perf` JSON `esplora_n`, and of that handler's wall time in seconds. The DEBUG line is the last ~5s window (`esplora_avg_us` in microseconds) |
| `rbitcoin_electrum_requests_total` / `_request_seconds_total` | counter | Lifetime sum of `tip: perf` JSON `electrum_n`, and of that handler's wall time in seconds. The DEBUG line is the last ~5s window (`electrum_avg_us` in microseconds) |
| `rbitcoin_api_settle_waits_total` / `_wait_seconds_total` / `_gave_up_total` / `_refused_total` | counter | Esplora and Electrum reads that met a block connect, disconnect or reorg holding the pool: how many waited, for how long in total, how many holds outlasted the 5 s bound (one per hold, however many reads gave up), and how many read attempts the settle check refused as `chain view moved` (a bound reached, or a tip move during the read). An Electrum `get_balance` or `listunspent` a tip move refused pins once more on a new sample, so its refused attempt counts even when that read then answers. Each 5 s window with a wait or a refusal also logs one INFO `api: settle waits=` line. Once a read gives up on a hold, the other reads during that hold answer at once. Reads at a named block (`asof`) never wait |
| `rbitcoin_block_serve_total` / `_bytes_total` | counter | Lifetime sum of `tip: perf` JSON `serve_n` / `serve_bytes`. That line is the last ~5s window |
| `rbitcoin_sv2_fee_checks_total` | counter | Lifetime sum of `tip: perf` JSON `sv2_checks` (with `--sv2-tp-listen`): about one per SV2 session per `--sv2-tp-template-interval` |
| `rbitcoin_sv2_template_builds_total` / `_template_build_seconds_total` | counter | Lifetime sum of `tip: perf` JSON `sv2_builds`, and of the build wall time in seconds. Every template sent is a build; a fee check whose gain is under the delta builds one it does not send |
| `rbitcoin_mempool_accepts_total` / `_rejects_total` | counter | Lifetime sum of `tip: perf` JSON `accepts` / `rejects`. That line is the last ~5s window |
| `process_resident_memory_bytes` | gauge | Same RSS reading as `ibd: perf` JSON `rss_kb` and `tip: perf` JSON `rss.rss_kb`, in bytes (`rss_kb * 1024`). Linux and macOS |
| `process_start_time_seconds` | gauge | Unix time `rbitcoin-node` started |
| `rbitcoin_progress_done{stage}` / `_target{stage}` / `_start_time_seconds{stage}` | gauge | `GET /progress` `done` and `total`, and Unix time the stage began; one series per running stage name (the newest if two overlap). Absent while none runs |

Hub gauges appear once P2P has started. `/metrics` exposes peer and mempool
counts: do not publish it without a firewall.

```yaml
scrape_configs:
  - job_name: rbitcoin
    static_configs:
      - targets: ["127.0.0.1:9332"]
```

## Libre-relay-class policy (mempool + Electrum broadcast)

| Rule | Value |
|------|--------|
| Min relay | **0.1 sat/vB** (100 sat/kvB) |
| Dust | **not enforced** |
| Script templates | allow if consensus-valid (within weight/CPU) |
| RBF | **full RBF** (no BIP125 signaling required). An unconfirmed input is allowed only when it is a parent of a transaction this one replaces. Several of those may be replaced together |
| Annex | empty OK; non-empty only if first data byte after `0x50` is `0x00` |
| Cluster caps | 64 txs / 101 kvB (404 kWU) |
| Eviction | worst linearization **chunk** when over weight budget |
| Fee estimate | **10-minute inclusion** (cluster-chunk frontier + confirm-memory floor); see [`docs/mempool-fee-estimation.md`](../mempool-fee-estimation.md) |
| Compaction | DEAD slots reclaimed when wasteful (auto after confirm removes) |
| Slot table | **131 072** initial records (grows by doubling to 1 048 576); free-slot ensure **before** append |

Policy lives in `rbitcoin-consensus::policy` and is **never** applied on block
connect.

**Empty-headers lag — two different causes:**

| Symptom | Cause | Fix |
|---------|--------|-----|
| `known≈982k` while peers ~961k, absurd resume walk | False `prev_fk` / duplicate header edges | Prefer a **fresh datadir**; header rows are hash-unique on write |
| `tip=H` but tip **hash** is a short orphan sibling; peers ahead | Stale confirmed tip; most-work **explore + reorg** | Restart (invalid marks are process-local). v0.6.0: compact reconstruct could `accept` a merkle-mutated body and cache the header `BLOCK_FAILED`. Current builds merkle-check before `Ok` (`getdata`) and do not cache that hash invalid. After upgrade, reorg once bodies densify. |
| Stuck on tip+1: `prevout already spent` / many re-rejects of same block | Orphan Class C (second Class A+C copy at tip height) | Fixed on open: complement `repair_class_c_above_tip` + confirmed-strong **membership** |

**Every open:** the node (1) revalidates the last **N** confirmed heights
(`--check-blocks`, default **six**: header `prev_fk`/hash chain, Class A range
bounds, merkle from `txid.body`, those N runs all-strong; `0` walks from
genesis). A `spend_durable` marker widens any other window through every height
above durable-through, which after a kill during IBD can be tens of thousands of
blocks.

The walk logs `store: tip revalidate <lo>..=<tip>` and a progress line every 10
seconds, and may **shrink tip** or clear a bad body.

Then (2) one Class C complement repair (unstrong leftover 1s in fence holes / a
short suffix — not a walk of every create), logged as `rbitcoin: class_c repair
cleared=…`. Then (3) the confirmed hash → height map, logged as `query: height
index` when the walk starts at genesis. A failed window still logs `rbitcoin:
tip revalidate …`.

That is intentional `--check-blocks` + crash/race healing — not a full reindex.
Widespread mid-chain header graph poison still means a clean datadir.

**Mempool recovery:** `{datadir}/mempool/` is a private sidecar (not Class A),
schema **4** (each record keeps its accept time, so `getmempoolentry.time` and
`-mempoolexpiry` survive a restart). Leftover schema **1** (pre-packed
`fee‖weight‖bitcoin-serialize`), **2** or **3** converts to schema 4 on the next
open, and its records count their accept time from that open (Class A
untouched).

Wipe `{datadir}/mempool/` only if the sidecar is damaged or an unknown
schema/old 4k-slot table was left wedged — the next start recreates it empty and
redownloads unconfirmed txs. Do **not** wipe `store/` for mempool
slot/full/schema errors.

## P2P transport

- **BIP324 v2 only**, except a `--net-permission-bind v1@` listener, which also
  takes plain v1 from a local wallet indexer such as NBXplorer
  ([`wallets.md`](../wallets.md#btcpay-server)). Elsewhere plaintext v1 peers
  disconnect (`peer does not speak BIP324 v2`).
- **IBD `getdata` serve** reconstructs witness blocks from contiguous Class A
  spans (`txout.body` + `seqsigwit.body`), off the session reactor. Serve volume
  is on DEBUG `tip: perf` (`serve_n`, `serve_bytes`, `serve_tx`, `serve_avg_us`, `serve_max_us`), not a
  per-block line. Host throughput probe:
  `python3 scripts/ibd-serve-bench.py 127.0.0.1:8333` (needs `cryptography`
  and a BIP324 client; see [`TESTING.md`](../../TESTING.md) § P2P serve bench).
- **Discovery** queries Core DNS seeds for `NETWORK|WITNESS|P2P_V2`
  (`x809.<seed>` first; the bare seed name only if that returns nothing).
  Learned `addr` / `addrv2` is ingested only when the row advertises `P2P_V2`
  (plus `NETWORK` or `NETWORK_LIMITED`).

  Each peer, IBD or tip-follow, has
  Core's address token bucket: one address at connect, then one per 10 s, up
  to 1000. Addresses past it are dropped before the book and relay, and
  `getpeerinfo` counts them in `addr_rate_limited` (`addr_processed` counts
  the rest). A peer with the `addr` whitelist permission is not limited. Dial ranking omits known-v1
  (`INCOMPATIBLE`) addresses while any better candidate remains. Seed host
  list lives in `dns_seeds()` (`crates/rbitcoin-net/src/seeds.rs`).

  As in Core's `ThreadDNSAddressSeed`, the DNS seeds are asked at start only
  when the `peers` file left the book empty. With a known book the node dials
  it first and waits 11 s (5 min once the book has 1,000 rows, checked every
  11 s). If two outbound full-relay peers, IBD or tip-follow, are up by then,
  the DNS seeds are skipped. Otherwise all of them are asked and the answers
  join the book.

  Core asks three at a time and checks again between batches.

  Next, each reachable network with no address in the book
  gets Core's fixed seeds for it (`crates/rbitcoin-net/seeds/`, from Core's
  `contrib/seeds`; refresh with `scripts/core-fixed-seeds.sh COMMIT`). A
  warm `peers` file or a DNS answer for IPv4 and IPv6 leaves only the empty
  overlays to fill.

  `--onion` alone keeps IPv4 and IPv6 reachable and
  dialed direct, as in Core. `--only-net onion` adds only onion seeds.
  `--proxy` takes the SOCKS addr-fetch path above and adds no fixed seeds,
  unless `--only-net` leaves no IPv4 or IPv6: then it asks no seed hostname
  and adds the fixed seeds of the overlays it can reach.
  As in Core, it asks no seed with `--connect` or on a custom signet.
  Regtest has no seed in this node, so start-up does not wait for one.
- **Outbound diversity:** normal automatic filling gives fresh candidates
  from missing IPv4, IPv6, onion, I2P and CJDNS networks independent
  opportunities within the available slots. If several missing networks
  compete for one slot, one is drawn at random. Full-relay and manual outbound
  peers represent a network; inbound and block-only peers do not. Pending
  dials temporarily hold their opportunity. Tiers, cooldown, configured
  reachability and `--only-net` still apply; unavailable networks reserve
  no normal slots. In steady tip-follow, once the normal automatic full-relay
  table is healthy and full, a five-minute-mean exponential timer permits
  one temporary extra full-relay connection to an eligible missing network.
  The default normal target stays **16**. Configured targets below 16,
  `--connect`, `--trust-peer` and `--trusted` do not use temporary extras.
  At most **target + 1** automatic full-relay sessions/dials coexist,
  including a disconnecting surplus until it drains. Normal refill has
  priority; the temporary allowance is also shared with stale-tip rotation.
  Failed setup or handshake never justifies removing a healthy old peer.
  Every 45 seconds, successful surplus pruning protects manual peers and
  sole full-relay/manual network representatives, plus peers with an active
  headers request. It selects the least recent useful block announcer,
  ties against the newer peer, and defers if that candidate is at most
  30 seconds old or has blocks in flight. If no safe victim exists, the
  single surplus stays and no further extra is opened.
  Attempts retain address cooldown and routing permissions. Missing peers
  are a best-effort objective: no availability deadline or incoming peer
  is guaranteed. IBD uses the shared candidate selection but keeps its
  separate dial waves and scheduler; this periodic full-table maintenance
  applies only to tip-follow. Live IBD and tip-follow peers also prefer unused
  **netgroups**. With a Core `ip_asn.dat` (DecodeAsmap format) the group is
  **ASN**. Without a file it is IPv4 `/16` or IPv6 `/32`. Place Core’s map at
  `{datadir}/ip_asn.dat` or pass `--asmap PATH` (relative paths are under
  datadir). A missing or invalid file logs a warning and falls back to prefix
  groups. The node still starts. `--connect` is operator-pinned and skips the
  filter. We do not ship a mainnet map. Core publishes maps from the same
  `ip_asn.dat` used by `bitcoind -asmap`.
- **Genesis `--connect` after a failed first catch-up.** If that attempt
  accepts no blocks and the tip is still height 0, the process enters
  tip-follow instead of staying in IBD. The peer that appears later is a
  follow session: `getheaders`, then at most 16 blocks in flight, confirmed
  on the tip index path. The stagnant-tip loop does not start the IBD
  scheduler again.

  A catch-up that finishes is unchanged, and a non-zero tip
  that has not finished catch-up stays in IBD. This is for a peer you expect
  to show up with a short chain. A fresh mainnet or signet datadir pointed at
  a full node stays on this slower path for the rest of the process whenever
  the first dial accepts nothing.
- Tx inv/getdata/tx relay is **off during IBD**; enabled in tip mode after catch-up.
- **BIP152 compact blocks v2:** `sendcmpct` high-bandwidth. Mempool/orphan/`extra_compact` short-id fill +
  `getblocktxn` / `blocktxn`. Full witness getdata fallback. We also **serve** `getblocktxn`.
  Outbound extra prefill (beyond coinbase) is **on** unless `--prefill-compact=0`.
  Generate / `submitblock` / full-block NewPoWValid pack txs that were not in the
  live mempool (`try_read` only; skip packing if the mempool lock is busy).
- **BIP339 wtxidrelay:** sent when peer version ≥70016; mutual negotiation uses `MSG_WTX`.
- Session **misbehavior score** (threshold 100) disconnects peers that spam bad compact payloads.
- Package accept: `ActiveMempool::accept_package` via RPC `submitpackage` or
  Esplora `POST /txs/package` (all-or-nothing; min-relay waiver is a
  child-with-parents ancestor tree). No P2P package command (BIP331 is not in
  rust-bitcoin 0.32).
