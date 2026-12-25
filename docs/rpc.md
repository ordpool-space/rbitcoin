# Core-class JSON-RPC (rbitcoin)

`params` may be a JSON **array** (positional) or **object** (Core named
keys such as `blockhash`, `verbosity`, `txid`, `hexstring`). Missing
required keys are `-32602`; unknown named keys are `-8`.

rbitcoin serves a **documented subset** of Bitcoin Core JSON-RPC over plain HTTP. A new method is documented in this file in the same change. This is **not** full Core parity: no wallet, no `createrawtransaction` / `signrawtransactionwithkey` / `createmultisig` / `sendtoaddress` (those live only on the Core-functional test proxy, backed by Esplora).

`decoderawtransaction` / `decodescript` / `validateaddress` are a **node subset** (table below). Official Core dialect scripts (`rpc_decodescript.py`, `rpc_validateaddress.py`, `rpc_invalid_address_message.py`) stay inventory `rpc-dialect`; the functional harness does not intercept those names. `getblocktemplate` / `getmininginfo` are a miner-backend (no stratum).

Address history is **Electrum / Esplora** with `--sh-index`.

## `getnetworkinfo.version`

`version` defaults to the integer **190000**, Bitcoin Core 0.19.0's `CLIENT_VERSION` (`10000 * 19` in Core's 0.x packing). Typed RPC clients compare this field when they choose a response shape. Below 190000, `bitcoincore-rpc`'s `get_blockchain_info` requires the pre-0.19 `bip9_softforks` map and a `softforks` array, then returns `UnexpectedStructure` on our object.

At 190000 it deserializes the modern object (`softforks` may be absent; `warnings` may be a string or an array).

190000 is an RPC shape floor:

- `subversion` stays `/rbitcoin:<semver>/`, plus any `--ua-comment`.
  That string is the software version.
- `protocolversion` stays **70016**, the same integer on the P2P
  `VERSION` message. Peers negotiate with that, with service flags, and
  with the handshake messages. They do not read this field.
- The floor is not derived from the crate semver. Packing `0.7.99` with
  Core's post-22 formula yields 799, which sits under every client
  gate. Packing a later rbitcoin `19.0` or `22.0` the same way would
  collide with a real Core `CLIENT_VERSION`.

The default stops at 0.19. A higher integer tells those clients that
later Core RPC is present, including descriptor-wallet calls from 0.21
(`210000`). It does not change what this node serves or what peers
accept.

`--rpc-client-version N` (conf `rpc_client_version=`, `1` through
`1000000`) sets only the reported integer. Leave the default unless a
client refuses to start below a newer floor. Bark's captaind requires
`310000` because Core 31 added the `getmempoolentry` chunk fields, which
this node already returns.

## `getpeerinfo.network`

A connection accepted on an implicit native Tor listener or an explicit
`=onion` listener reports `onion` as soon as it appears in `getpeerinfo`,
including before VERSION. For these forwarded Tor connections, `addr` and
`addrbind` report the TCP source and listening endpoint.

IP peers use Bitcoin Core's connection classes. Private and loopback IPs
and SOCKS-resolved names with no known IP report `not_publicly_routable`.
Address gossip filters additional ranges, such as `100::/64`, which reports
`ipv6` in `getpeerinfo`.

Native I2P peers report `i2p`, including inbound, ordinary outbound and
catch-up connections before and after the Bitcoin handshake. `addr` is
the remote I2P destination and `addrbind` is this connection's local I2P
destination, each rendered as `{52}.b32.i2p:0`. The SAM router's loopback
socket is not the peer identity. P2P uses native `STREAM ACCEPT` and does
not share a Tor forwarding target or require a Bitcoin TCP listener.

A routable IPv6 address with a linked IPv4 address reports `ipv4` even if its embedded IPv4 is private. TCP peers from `fc00::/8` report `cjdns` if `--cjdns-reachable` is enabled, even when `--only-net` excludes CJDNS. Without that flag they report `not_publicly_routable`.

`--only-net` still limits outbound selection and address learning, and the reachability fields in `getnetworkinfo` reflect that policy. An existing peer's label identifies its connection network.

## Operator knobs

| Knob | Default | Meaning |
|------|---------|---------|
| `--rpc` / conf `rpc=` | **off** | Unix JSON-RPC `{datadir}/rpc.sock` (mode 0600; filesystem auth) |
| `--rpc-socket PATH` / conf `rpc_socket=` | **off** | Bind the unix socket at PATH (mode **0660**, group may connect) instead of `{datadir}/rpc.sock`. Implies `--rpc`. For a client running as another user, such as mempool's Node. |
| `--rpc-listen [ADDR]` / conf `rpc_listen=` | **off** | TCP JSON-RPC; omit ADDR → `127.0.0.1` and Core-matching port (8332 / 18332 / 48332 / 38332 / 18443; testnet5 18352). Implies `--rpc`. |
| `--rpc-token-file PATH` | `{datadir}/rpc.token` | CSPRNG hex token; TCP `Authorization: Bearer`. Created mode 0600. An existing file must be owner-only on Unix (group or world bits refuse startup). The node does not chmod it. Delete a wider file and start again: a new token is minted only when the file is gone or zero-length. chmod 0600 keeps a secret that may already have been readable. Windows has no mode bits |
| `--rpc-cookie-file PATH` / conf `rpc_cookie_file=` | **off** | Existing Core-format `username:password` file (no trailing newline) accepted as TCP HTTP Basic in addition to Bearer; it is never created or logged |
| `--rpc-cookie-perms owner\|group\|all` / conf `rpc_cookie_perms=` | **owner** | Widest Unix mode the cookie file may have. `owner` is 0600. `group` is at most 0640 (group read; group write refuses startup). `all` is at most 0644. The node never chmods the file. Windows has no mode bits, so the flag is ignored there. NixOS `services.rbitcoin.rpc.cookiePerms` (default unset, so the unit argv omits the flag) |
| `--sh-index` | **off** | Class B scripthash for Electrum/Esplora address history. RPC by height/hash/txid does not need it |
| `--block-filter-index` | **off** | BIP158 basic. IBD seals them when the flag is on from the start. A later enable still materializes after catch-up. `NODE_COMPACT_FILTERS` is advertised once filters first reach the tip (`getnetworkinfo` lists `COMPACT_FILTERS`), then for the life of the process. `getblockfilter` serves a sealed height, one block whose parent filter is already sealed, and a stale branch back to that sealed fork point. An unsealed best-chain gap is refused. `/rest/blockfilter/` and P2P still serve only heights the watermark covers. Independent of `--sh-index` |
| `--rpc-work-queue N` | **16** | In-flight HTTP RPC (Core `-rpcworkqueue`). One POST is one slot (a JSON-RPC array is still one slot). Full permit is HTTP **503** `Work queue depth exceeded`. **0** is the default queue of 16. The call holds that slot while it waits for a `--store-read-budget` permit. A call that does not read the store, including `getblockcount`, does not take that permit. `waitforblock`, `waitforblockheight`, `waitfornewblock`, and a `getblocktemplate` long-poll (a non-null `longpollid` in template mode; proposal mode does not wait) do not hold the work-queue slot or the disk permit while they wait. A `getblocktemplate` with no `longpollid` keeps the slot and takes it before any store read. The template build reads the tip with no disk permit, takes one permit, and reads the tip again without waiting on connect. It keeps that permit for the header reads only when both reads match, then drops it before transaction selection, so a block connect does not pin that permit and a store read can run during selection. After a long-poll, the next call in that POST waits for a work-queue slot. A POST that has not run a call is still HTTP 503, including a long-poll, and that 503 is before the tip poll. `--store-read-budget N` (`store_read_budget=`) overrides `--datadir-hdd`. Omitted or `0` is 1 on `--datadir-hdd`, otherwise one less than the core count, minimum 1 |
| `--rpc-client-version N` / conf `rpc_client_version=` | **190000** | Integer `getnetworkinfo.version` reports (`1`–`1000000`). Adds no RPC and changes no other field. Bark captaind needs `310000`. NixOS `services.rbitcoin.rpc.clientVersion`. See [getnetworkinfo.version](#getnetworkinfoversion). |
| `--rest` / conf `rest=` | **off** | Unauthenticated `/rest/` on the RPC listener. Own queue, same depth as `--rpc-work-queue`'s default. The body is read before that permit is taken, the queue permit stays held inside the blocking build until it returns (even if the client disconnects), and stays held on the request task during post-build budget adjustment until the response is handed off or the client disconnects. Built replies not yet written share a 64 MiB budget across all connections; a reply holds its bytes until it is written or its connection closes, and one larger than 64 MiB takes the whole budget. While the budget is spent, a new request is HTTP **503** `Work queue depth exceeded` before anything is built. Before building, each request reserves a size estimate from its route and cheap store/mempool metadata (never held while waiting for a store-read permit), grows the reservation before encoding if `mempool/contents.json`, `getutxos.json`, or `block/<hash>.json` expands past it, shrinks the built buffer off the async worker, and adjusts the reservation to the exact reply length (waiting up to 30 s if needed, then returning that 503). Core has no such budget. Without the flag those paths are 404. |

TLS is external (reverse proxy). Unix socket needs no HTTP header. TCP is Bearer-authenticated (`{datadir}/rpc.token`) and, only when `--rpc-cookie-file` is configured, also accepts Core cookie HTTP Basic.

Every JSON-RPC method, including `gettxoutsetinfo`, is behind this check. The Unix socket is filesystem-authenticated by its mode (0600, or 0660 with `--rpc-socket PATH`). `GET /rest/…` uses the same listener and is available only when `--rest` is set.

TCP `/rest/` skips Bearer, matching Core. Routes: `chaininfo.json`, `blockhashbyheight/<height>.<bin|hex|json>`, `headers/<count>/<hash>.*`, `block/<hash>.*`, `block/notxdetails/<hash>.*`, `tx/<txid>.*` (chain and mempool), `mempool/info.json`, `mempool/contents.json`, `getutxos.json` (confirmed spentness, plus the mempool overlay `gettxout` uses when the path includes `checkmempool`), `deploymentinfo.json`, and `blockfilter/basic/<hash>.*` when `--block-filter-index` is on and that height is sealed. A later height is “still in the process of being indexed”, not an empty filter.

No wallet routes. Broadcast and fees stay `POST /`.

TCP and the Unix socket each have a 256-connection cap, so TCP clients cannot lock out the local socket. A `401` reply closes its connection. Each HTTP header and request body must finish within 30 seconds; waiting for the next keep-alive request uses the same header deadline.

Expiry closes the connection and releases its slot. These read deadlines do not limit execution of a complete RPC request, including long-poll calls. A reply write that makes no progress for 30 seconds closes the connection too, and so does a reply whose writes spend longer blocked on the socket, in total, than 30 seconds plus one second per 16 KiB written.

The deadlines are fixed, with no operator knob. Each JSON-RPC body is one JSON value and a trailing newline. Object keys are `jsonrpc` (2.0 only), then `result`, then `error`, then `id`, and a key the response does not carry is omitted.

The Core-functional proxy still
speaks TestNode cookie + HTTP Basic on the public port and forwards Bearer
to the node. Mixed AuthServiceProxy `{args: […], maxfeerate: …}` is expanded
to a positional list in that proxy (`echo` mixed `{args, argN}` stays on the
node).

### curl example (unix socket, no HTTP auth)

```bash
# After node start with --rpc (binds {datadir}/rpc.sock, mode 0600)
curl --unix-socket datadir/rpc.sock --data-binary \
  '{"jsonrpc":"1.0","id":"1","method":"getblockcount","params":[]}' \
  -H 'content-type: application/json' http://rpc/
```

### curl example (TCP Bearer)

```bash
# After node start with --rpc-listen (default 127.0.0.1:8332 on mainnet)
TOKEN=$(cat datadir/rpc.token)
curl -H "Authorization: Bearer $TOKEN" --data-binary \
  '{"jsonrpc":"1.0","id":"1","method":"getblockcount","params":[]}' \
  -H 'content-type: application/json' http://127.0.0.1:8332/
```

### rbitcoin-cli

`--datadir` (default `./datadir`) prefers `{datadir}/rpc.sock`. `--rpc-socket PATH` talks to a node started with `--rpc-socket PATH`. TCP uses `--rpc-url host:port` (plain HTTP; no scheme).

An IP is a strict address (`10.0.0.1`, `[::1]`); leading zeros and hex forms are rejected. When the flag is omitted and no socket is present, the client uses `127.0.0.1` and the network RPC port. Bearer comes from `{datadir}/rpc.token` or `--rpc-token-file`.

Prints the JSON-RPC `result` (strings unquoted). `--stdin` reads extra arguments from standard input, one per line until EOF, appended after the command-line arguments (Core-compatible; for values that should not appear in the process list). `--rpcwait` retries a refused connection once a second until `--rpcwaittimeout N` seconds have passed (default 30, `0` for no limit).

`--rpcclienttimeout N` is how long one socket read or write may wait before the call fails: 900 seconds by default on TCP, no limit by default on the unix socket, `0` for no limit. The connect and the host name lookup are bounded too, by that timeout or by what is left of `--rpcwait`, whichever is shorter. A negative value is refused (Core reads it as no limit).

`--named` takes `name=value` arguments and sends them as a JSON object instead of a positional array. `--getinfo` prints a Core-style chain/network summary (no wallet section). Every option also takes Core's single dash: `-rpcwait`, `-named`, `-stdin`, `-getinfo`, `-datadir=PATH` or `-datadir PATH`, `-rpcclienttimeout=0`; `-help` and `-version` too, besides `-h` and `-V`.

Core options this client lacks (`-rpcport`, `-rpcuser`) are still refused as unknown. Unlike Core, options are read anywhere before `--`, so a parameter spelled like an option (`-named`) goes after `--`; a negative number (`-1`) stays a parameter. A switch takes no value: `-rpcwait=1` and Core's `-norpcwait` are refused.

```bash
rbitcoin-cli --datadir datadir getblockcount
rbitcoin-cli --network regtest --rpc-url 127.0.0.1:18443 getblockchaininfo
```

## shindex matrix

| Capability | `shindex=0` (default) | `shindex=1` |
|------------|----------------------|-------------|
| IBD, tip follow, P2P, mempool relay | Yes | Yes |
| Node JSON-RPC (by height/hash/txid) | Yes | Yes |
| Electrum / Esplora listen | Start; address methods fail closed (`scripthash index disabled`) | Yes after SH tip-ready |
| SH run enqueue / tip bulk | **Skip** | On |

Tip-follow readiness is **independent** of scripthash materialize. Electrum/Esplora
still wait for durable SH when shindex is on.

## Supported methods (Tier 1)

| Method | Notes |
|--------|-------|
| `help` / `getrpcinfo` / `uptime` / `stop` | Control |
| `logging` | `logging` is documented below. Details follow. |
| `echo` / `echojson` | `echo` / `echojson` are documented below. Details follow. |
| `getblockchaininfo` / `getblockcount` / `getbestblockhash` / `getblockhash` | `getblockchaininfo` / `getblockcount` / `getbestblockhash` / `getblockhash` are documented below. Details follow. |
| `getblockheader` / `getblock` (verbosity 0/1/2/3) | `getblockheader` / `getblock` (verbosity 0/1/2/3) are documented below. Details follow. |
| `getblockstats` | `getblockstats` is documented below. Details follow. |
| `getdifficulty` | From tip bits, 16 significant digits |
| `getnetworkinfo` / `getconnectioncount` / `getpeerinfo` | `getnetworkinfo` / `getconnectioncount` / `getpeerinfo` are documented below. Details follow. |
| `getnettotals` | `getnettotals` is documented below. Details follow. |
| `ping` | All networks. Queues a ping on each live session (`null`). |
| `getnodeaddresses` | `getnodeaddresses` is documented below. Details follow. |
| `addpeeraddress` | Hidden Core name. Inserts `{address,port}` into addrman RAM (does not rewrite `peers` per call), stamped at the node clock's call time. |
| `addnode` / `disconnectnode` / `addconnection` | `addnode` / `disconnectnode` / `addconnection` are documented below. Details follow. |
| `getblockfrompeer` | `getblockfrompeer` is documented below. Details follow. |
| `setban` / `listbanned` / `clearbanned` | `setban` / `listbanned` / `clearbanned` are documented below. Details follow. |
| `getmempoolinfo` / `getrawmempool` / `getmempoolentry` | `getmempoolinfo` / `getrawmempool` / `getmempoolentry` are documented below. Details follow. |
| `getorphantxs` | `getorphantxs` is documented below. Details follow. |
| `getrawtransaction` | `getrawtransaction` is documented below. Details follow. |
| `decoderawtransaction` | `decoderawtransaction` is documented below. Details follow. |
| `decodescript` | `decodescript` is documented below. Details follow. |
| `validateaddress` | `validateaddress` is documented below. Details follow. |
| `sendrawtransaction` / `testmempoolaccept` | `sendrawtransaction` / `testmempoolaccept` are documented below. Details follow. |
| `estimatesmartfee` | `estimatesmartfee` is documented below. Details follow. |

| `estimaterawfee` | Same 10-minute frontier product as `estimatesmartfee` (Core RPC name for harness scripts), except target 1, which keeps the 1-block quote and `blocks` 1 as Core's `estimateRawFee` does. Not Core historical `estimaterawfee` buckets. |
| `getnetworkhashps` | `getnetworkhashps` is documented below. Details follow. |
| `generatetoaddress` / `generatetodescriptor` / `generateblock` / `generate` | `generatetoaddress` / `generatetodescriptor` / `generateblock` / `generate` are documented below. Details follow. |
| `getblocktemplate` / `getmininginfo` | `getblocktemplate` / `getmininginfo` are documented below. Details follow. |
| `prioritisetransaction` / `getprioritisedtransactions` | `prioritisetransaction` / `getprioritisedtransactions` are documented below. Details follow. |
| `savemempool` / `importmempool` | `savemempool` / `importmempool` are documented below. Details follow. |
| `getmempoolcluster` | `getmempoolcluster` is documented below. Details follow. |
| `getmempoolancestors` / `getmempooldescendants` | `getmempoolancestors` / `getmempooldescendants` are documented below. Details follow. |
| `getmempoolfeeratediagram` | `getmempoolfeeratediagram` is documented below. Details follow. |
| `submitpackage` | `submitpackage` is documented below. Details follow. |
| `gettxspendingprevout` | `gettxspendingprevout` is documented below. Details follow. |
| `submitblock` | `submitblock` is documented below. Details follow. |
| `getblockfilter` | `getblockfilter` is documented below. Details follow. |
| `gettxout` | `gettxout` is documented below. Details follow. |
| `gettxoutsetinfo` | `gettxoutsetinfo` is documented below. Details follow. |
| `getindexinfo` | `getindexinfo` is documented below. Details follow. |
| `getchaintips` | `getchaintips` is documented below. Details follow. |
| `getdeploymentinfo` | `getdeploymentinfo` is documented below. Details follow. |
| `submitheader` | `submitheader` is documented below. Details follow. |
| `waitforblock` / `waitforblockheight` / `waitfornewblock` | `waitforblock` / `waitforblockheight` / `waitfornewblock` are documented below. Details follow. |
| `setmocktime` | **Regtest only.** `0` = wall clock. Generate timestamps and future-header checks use `NodeClock` (not a process `time()` hook). |
| `mockscheduler` | **Regtest / harness.** Advance the scheduler by `delta_seconds`; rebroadcast unbroadcast txs. |
| `invalidateblock` / `reconsiderblock` / `preciousblock` | `invalidateblock` / `reconsiderblock` / `preciousblock` are documented below. Details follow. |

### `logging`

`logging ( include exclude )`, Core-shaped. No arguments: each debug category → whether it is on. `include` turns names on, then `exclude` turns them off, in one atomic step.

A name in both ends up off. `"all"`, `"1"`, and `""` are every category, as in Core `GetLogCategory`. Every name is checked first: an unknown one is `-8` `unknown logging category NAME` and changes nothing (Core may have applied `include` already).

A category gates DEBUG lines. TRACE lines also need `--log-level trace`. INFO and above are never gated.

Process-local: a restart starts from `--log-level` (all on at `debug` / `trace`, all off below). Categories are rbitcoin's message prefixes, not Core's BCLog set: `api` (per-call `api:` lines, TRACE only), `electrum`, `i2p`, `ibd`, `mempool`, `node`, `p2p`, `query`, `store`, `sv2`, `tip`, `tor`, `txrelay`.

### `echo` / `echojson`

Testing RPC. `echojson` is the same method. Returns arguments as a positional array.

AuthServiceProxy `{args: [...], argN: ...}` is peeled only here. Mixed `submitpackage`/`sendrawtransaction`/`testmempoolaccept` `{args, maxfeerate}` is expanded in the Core-functional proxy, not on the node.

### `getblockchaininfo` / `getblockcount` / `getbestblockhash` / `getblockhash`

Chain tip. `getblockhash` reads `height` as Core `getInt<int>`: a value outside -2147483648 to 2147483647 is `-1` `JSON integer out of range`, and a negative height or one above the tip is `-8` `Block height out of range`. `getblockcount` / `getbestblockhash` wait for the in-flight tip-accept job (not the rest of a catch-up burst).

`headers` is the best known local header height, including IBD's accepted header walk during fresh sync and resume, plus `submitheader` / P2P header tips. It may lead `blocks`. Peer-advertised heights alone do not count.

`chainwork` is summed header work (regtest 2 per block). `bits` and `target` are the tip compact target. `difficulty` prints with 16 significant digits.

`size_on_disk` is a walk of `{datadir}/store` file lengths (plus `--datadir-cold` when split), reused for 30 seconds. A file added or grown in that window stays invisible until the next walk. `seqsigwit_keep_heights` is the configured witness keep depth (default 288).

`seqsigwit_pins` is how many heights are pinned. A pin lasts until unpin, or until a reorg disconnects that block. Under `--prune-seqsigwit`, `getblockfrompeer` pins a height.

A pinned height whose keep file is missing or torn fails open. A torn `seqsigwit.pins` fails open. A missing `seqsigwit.pins` means there are no pins.

`listseqsigwitpins` returns those block hashes in height order. `unpinseqsigwit` takes one argument: a 64-character block hash, or a decimal height when the argument is all digits and not 64 characters. A missing pin is `-5` `Seqsigwit pin not found`. Given a hash, only that block's pin is removed: if the height is pinned to another block by the time the unpin runs, that pin stays and the answer is the same `-5`.

`verificationprogress` is `blocks / headers` clamped to `[0, 1]` (`1.0` when `headers` is 0). `initialblockdownload` is the Core RPC name for **relay-inhibited**: `--min-chain-work` and `--max-tip-age` after densify/`enter_tip_mode`, not “still catching up”. `--prune-seqsigwit` sets `pruned: true` and `pruneheight` (omitted when off).

### `getblockheader` / `getblock` (verbosity 0/1/2/3)

Archive reconstruct. `getblockheader` includes `chainwork`, `target`, and `nextblockhash` when the next active block exists. Genesis omits `previousblockhash`.

A header that is stored but not on the active chain (reorg or `invalidateblock`) returns `confirmations: -1` and its own `previousblockhash`. `getblock` returns a Class A body for that hash the same way, or a held never-confirmed body. Verbosity 0/2 below `pruneheight` is `-1` `Block not available (pruned data)` (Core `RPC_MISC_ERROR`) when that height is not pinned.

Verbosity 1 (txids) stays. Every `getblock` verbosity >= 1 carries Core's `coinbase_tx` (`version`, `locktime`, `sequence`, `coinbase`, and `witness` when the coinbase has one). Below `pruneheight` verbosity 1 still answers (Core cannot) but omits `coinbase_tx` when that height is not pinned, because pruning drops the sequence, scriptSig, and witness it is made of.

Verbosity >= 2 adds a BTC `fee` to each non-coinbase, and verbosity >= 3 adds `vin[].prevout` (the `getrawtransaction` verbosity 2 object). Both come from the stored body's prevout edges, Core's undo data, so a block disconnected by a reorg or `invalidateblock` keeps them. A parent created in that block or an earlier block of its stale branch takes its height from the branch, walked at most 10,000 blocks down to the active chain.

A deeper branch is not placed: `getblock` verbosity >= 1 fails with `-1` `side header walk exceeded` before it reads undo, and `getrawtransaction` verbosity 2 with that `blockhash` fails with the `-32603` undo error. A held never-connected body has none, as Core. Stored edges or outputs that do not read fail the call with Core's `-32603` `Undo data expected but can't be read. This could be due to disk corruption or a conflict with a pruning event.`, as does `getrawtransaction` verbosity 2.

`confirmations`, `nextblockhash`, and the active check come from one sample of the tip, `confirmed[height]`, and the slot above it, read after the body. The block is reported active only if that sample still holds it and the next block is its child. Otherwise the answer is the disconnected-block object.

A failed read of the tip or that slot is `-32603`, not a disconnected block. `previousblockhash` is the header's own parent.

### `getblockstats`

All networks. Stamped `txstat` fee/size/weight/`n_in`. Size and count fields match Core: coinbase is left out of `ins`, fees, `total_size`, `total_weight`, and the segwit totals.

`utxo_increase` is every output minus those inputs. `utxo_increase_actual` drops outputs that do not enter the UTXO set (height 0, the two mainnet BIP30-repeat coinbases, unspendable scripts). `utxo_size_inc` is each output's serialized size plus Core v32.1's 40-byte `PER_UTXO_OVERHEAD` (outpoint, packed height and coinbase flag), minus the same for each spent prevout.

`utxo_size_inc_actual` adds only the outputs that enter the UTXO set. A stamped block reads every spent parent output for these two. A `stats` list that names neither skips those reads.

Unstamped leftover reconstructs then lazy-stamps. Reconstruct miss is `block body not in store`. Dummy `blk00000.dat` is shim-only so `rpc_getblockstats.py`'s rename-file needle stays Core-phrased.

Pruned unstamped height is `-1` Core pruned text (Core `RPC_MISC_ERROR`). `hash_or_height` is Core v32.1's `ParseHashOrHeight` (shared with `gettxoutsetinfo`). A named call with only `stats` reads it as null.

A non-null `stats` that is not an array is Core's `-3` `Wrong type passed` object, checked before `hash_or_height`. Stat names are a sorted, deduplicated set, as in Core. A known block off the best chain is `-1` `Block not available (not fully downloaded)`, even when its body is held.

Core answers for a stale block whose data it has. A final check of `confirmed[height]` runs after computing the stats. If that slot no longer holds the target block, the call fails with `-1` `block changed during getblockstats`.

### `getnetworkinfo` / `getconnectioncount` / `getpeerinfo`

BIP324 v2, plus v1 on a `v1@` listener (`transport_protocol_type` is `v1` or `v2` per peer). `getpeerinfo` is the live session table. `timeoffset` is the peer's VERSION time minus our clock when that VERSION was processed (`connected_at`, not `conntime`; `0` before handshake).

`getpeerinfo.version` is the peer's VERSION protocol version (`0` before VERSION). `conntime` is set once when the connection is created. `lastrecv` and `lastsend` are when a byte was last read from or written to the socket, BIP324 handshake bytes included.

`0` means never. `synced_headers` is the height of that peer's advertised best block when we know it, else `-1`. `synced_blocks` is that height when the hash is on our best chain, else `-1`.

`getnetworkinfo.timeoffset` is the median of outbound handshake-complete offsets (`0` if none). `mapped_as` is present when `--asmap` / `{datadir}/ip_asn.dat` mapped the peer (Core field; omitted without a map or ASN 0). `getnetworkinfo.version` defaults to `190000` (Core 0.19 client version; `--rpc-client-version` sets it; see [getnetworkinfo.version](#getnetworkinfoversion)).

`localservices` matches advertised `NETWORK|WITNESS|P2P_V2`, or `NETWORK_LIMITED|WITNESS|P2P_V2` under `--prune-seqsigwit`. `localaddresses` reports resolved `--external-ip` hosts and ports (`score` = Core `LOCAL_MANUAL`). External IP rows require discovery and a P2P listen port.

External onion rows appear regardless of discovery. An advertised onion does not mark onion reachable. `networks` has one row each for ipv4, ipv6, onion, i2p, and cjdns: `reachable` follows `--only-net`, a SOCKS proxy for onion, `--i2p-sam`, and `--cjdns-reachable`.

`proxy` is `--proxy` for ipv4 and ipv6 and `--onion` (else `--proxy`) for onion. i2p shows the `--i2p-sam` address with `proxy_randomize_credentials` false, even when `--only-net` leaves it unreachable. Cjdns dials direct, so it shows no proxy

### `getnettotals`

All networks. `totalbytesrecv` / `totalbytessent` count raw TCP bytes on every P2P socket since start, including closed ones. SOCKS5 and I2P SAM negotiation are not counted. `uploadtarget` is a Core-shaped stub (`target` 0).

### `getnodeaddresses`

A random sample of addrman (`count` rows, 1 when omitted, `count=0` → all). Optional `network` filter. `time` is the row's learned time (five days back when it has none), not the request time. `services` is always 0: the node does not store what each address offers.

### `addnode` / `disconnectnode` / `addconnection`

All networks. Hostnames resolve at dial (network default P2P port if omitted). `addnode add` and `--connect` retry until a live session.

`addnode onetry` dials once and errors if DNS fails. A blank `addnode` node is `-8` for every command. `disconnectnode` takes a `nodeid` or the `addr` string `getpeerinfo` lists, including a proxied hostname (`disconnectnode`).

A string that does not parse is matched against that `addr` ignoring ASCII case. With `--trust-peer`, `addnode` / `addconnection` of any other address fails and names the trusted peer

### `getblockfrompeer`

All networks. `getblockfrompeer "blockhash" peer_id` asks one live session (`getpeerinfo.id`) for a block whose header is known and whose body is not. Returns `{}` once the ask is queued; that session's heartbeat, which runs about every 50 ms, sends the `getdata`, and the body arrives later. The ask can wait past one heartbeat while catch-up owns the chain or the session's in-flight budget is full (see below). The body is a block that session requested, so it takes the normal receive path: consensus checks, side-branch hold, or reject. Requesting it does not mark it valid.

Errors are Core's, all `-1`: `Block header missing` (unknown hash), `Block already downloaded` (whatever `getblock` would serve: active chain, archived, or held side-branch body; no `getdata`), `Peer does not exist` (unknown, negative, handshaking, or disconnecting id), `Pre-SegWit peer` (no `NODE_WITNESS`), and `Peer not fully connected` (no writer yet, or a session the catch-up engine drives, whose asks no heartbeat would send). Rbitcoin's own limits are also `-1` (`Too many block requests queued for this peer`, `Too many seqsigwit restores pending`), and a stored body no longer on the active chain is `-8` `Block is not on the active chain`. Any connection type may be asked: inbound, outbound, block-relay-only, or onion.

Repeating the call is idempotent: a hash already queued or in flight on that session is not asked again and is not refused, and at most 16 other asks wait per session (`Too many block requests queued for this peer`). Asks share the session's 16-body in-flight budget; the rest wait for a later heartbeat. While catch-up owns the chain the asks stay queued and go out on the first heartbeat after it; an operator ask whose compact-block fallback catch-up holds back is queued again the same way. A body in flight from another session moves to this one, as in Core: queueing the call removes older unsent asks on other sessions, and once this session sends `getdata` the other session drops it from its blocks in flight and download window, so its stall timer no longer counts it and a body it still sends is unrequested. If the peer leaves before answering, its ask is released and the block stays as it was: a block with only a header stays `Block not available (not fully downloaded)` in `getblock`, and a pruned active-chain height whose restore did not finish still returns its metadata at verbosity 1 and `Block not available (pruned data)` at verbosity 0 or 2; a peer that answers `notfound` releases the ask too, so the call can be repeated at once, on that peer or another (a `notfound` that answers an earlier `getdata` for the same hash, the operator's or the header path's, leaves the newer ask in flight). The exception is a session with more than 1024 distinct full-block `getdata`s unanswered at once, counting ones whose ask has since moved to another session: it stops counting them, so a `notfound` there no longer releases the ask, and repeating the call on that session sends nothing new; the block-download timeout or the session's end releases it; a peer that stalls on the body hits the normal block-download timeout.

The ask is the operator's pick, so it stays in flight when new headers move the node's header path elsewhere; a call for a body the header path already has in flight on that session sends no second `getdata` and makes that ask the operator's pick; a body only half-received as a compact block is asked for in full, without taking more of the in-flight budget, and is not asked for again when the partial expires. A full-block fallback for an unsolicited compact block is recorded as an ask and may briefly exceed the 16-body budget; it still counts toward it and carries the download timeout.

Under `--prune-seqsigwit` the call is how a height is pinned (`listseqsigwitpins`, `unpinseqsigwit`), and `peer_id` is checked before any pin or fetch. An already-pinned block, or a side-branch block whose body is held in RAM, is `Block already downloaded`. A best-chain height in the keep window (above `pruneheight`) whose keep file is on disk is pinned: no `getdata`, and `{}` once `seqsigwit.pins` is durable. A best-chain height at or below `pruneheight` is fetched, even though its block is connected: `{}` once the `getdata` is queued. A repeat naming the same peer while that ask is queued or in flight queues nothing; naming another peer queues the ask there and moves the restore to it, and if that peer's queue is full the restore stays where it was. At most 1024 restores wait at once (`Too many seqsigwit restores pending`); restores whose ask has ended make room first. Only a body that peer was asked for is used; a copy it sends unasked, or one from another peer, is a duplicate. It is checked against the stored block (txids, outputs, merkle root, and witness commitment); then its scriptSig and witness are written to `seqsigwit.keep/{height}.ssw`, the directory is synced, and the height is pinned. A restore that fails stays with that peer, and the next call asks again. Once a restore pins the height it is no longer reserved, so a later body cannot pin the height again after `unpinseqsigwit`; a restore of that height asked after its unpin is a new request and stays (an unpin of another height does not count). A restore asked before an unpin of its height writes nothing, even when its body arrives after the unpin; ask again. It is not confirmed or connected again, and the tip, spentness, and `pruneheight` do not move. A body that does not match writes nothing. A block with a stored body that is no longer on the active chain is `-8` `Block is not on the active chain`, and a block with only a header is fetched and not pinned. Pins are written on the tip-accept thread, or on the confirm-write thread during IBD.

### `getmempoolinfo` / `getrawmempool` / `getmempoolentry`

MempoolHub. `getrawmempool` lists a maintained pool, including while peer relay is off, and lists under `-blocksonly`. An empty pool is listed before maintenance.

A nonempty pool before maintenance makes all three return `-10`, because confirmed transactions may still be in it. So do `getmempoolancestors`, `getmempooldescendants`, `getmempoolcluster`, `getmempoolfeeratediagram` and `gettxspendingprevout`. `getrawtransaction` and REST `/tx` then ask the chain before the pool.

`getrawmempool false true` returns Core's `mempool_sequence`: the number the pool gives its next change. It starts at 1 when the node starts and advances on every add and every removal, a mined block included.

The txids and the sequence come from one read of the pool. Transactions loaded from disk at start take no number. The reasons for recent removals are on Esplora `GET /mempool/removed`.

`generate` on `-blocksonly` mines that pool. Before maintenance it mines the coinbase only. `maxmempool` is the virtual-size byte cap (`--mempool-size-mb` weight budget / 4), the same unit as `bytes`.

The `rbitcoin_mempool_max_weight` metric stays weight. `fullrbf` is `true` (Libre always replaces). `maxdatacarriersize` is the number 100000, Core 32.1's default cap.

Libre does not enforce a datacarrier cap, and that default does not bind a standard-weight transaction either. Core prints 0 only for `-datacarrier=0`. `limitclustercount` / `limitclustersize` are the live cluster caps (count and vbytes).

Fee amounts are 8-decimal BTC. `ancestorcount` / `descendantcount` (and size/fee sums) walk the cluster graph. `vsize_adjusted` and deprecated `vsize` are sigop-adjusted virtual sizes.

`vsize_bip141` is `ceil(weight / 4)`. `ancestorsize`, `descendantsize` and `chunkweight` are sigop-adjusted (Core `GetAdjustedWeight`, `--bytes-per-sigop`). `weight` is raw.

Verbose `fees.{base,modified,ancestor,descendant,chunk}` and `chunkweight` include `prioritisetransaction` deltas. Top-level `ancestorfees` / `descendantfees` stay base satoshis. `unbroadcastcount` / `unbroadcast` track `sendrawtransaction` txs until a peer getdata's them.

Entries carry Core's `bip125-replaceable`: `true` when the tx or an in-mempool ancestor has an input sequence at or below `0xfffffffd`. Full RBF replaces an opt-out tx anyway. `orphanage.{size,bytes}` is the parked missing-parent side pool (vsize).

`permitbaremultisig` is always `true` (Libre has no Core `IsStandard` bare-multisig gate; `--permitbaremultisig` is not a node flag).

### `getorphantxs`

Hidden operator dump. Verbosity 0 txids, 1 details + `from` peer ids, 2 + hex. Details include `vsize_bip141` and its deprecated alias `vsize`.

No adjusted size is available for orphans. Not listed by `help` / `getrpcinfo`. Counts-only `getmempoolinfo.orphanage` is not a substitute.

### `getrawtransaction`

Class A + mempool. Optional `blockhash` returns the tx only when that block contains it: verbose results set `in_active_chain` (`true` on the active chain, `false` when the stored block still holds the tx). An unpruned block that does not contain it, including a mempool tx, is `-5` `No such transaction found in the provided block. Use gettransaction for wallet transactions.`.

A pruned block is `-1` `Block not available` before membership is checked. An unknown block hash is `-5` `Block hash not found` and does not fall back to a txid hit. With no `blockhash`, `in_active_chain` is absent and mempool or confirmed lookup still succeeds.

Verbose objects share `tx_to_json` with `decoderawtransaction` / `getblock` verbosity 2 (`scriptSig`, `scriptPubKey.type`, `scriptPubKey.desc`). A mempool verbose result adds `vsize_adjusted` from mempool policy. `vsize` stays BIP141.

Confirmed and archive-only results omit `vsize_adjusted`. A verbose result for an active block carries `confirmations`, `blockhash`, `blocktime`, and `time`. The same call for an inactive block keeps `blockhash`, sets `confirmations` to `0`, and omits `time` and `blocktime`.

Integer verbosity `2` on a confirmed non-coinbase adds a BTC `fee` and `vin[].prevout` (`generated`, `height`, `value`, `scriptPubKey` with `asm`, `hex`, `type`, and `desc`). Verbosity `1` / `true` omits `fee` and `prevout`. A coinbase at verbosity `2` omits `fee` and has no prevout on the coinbase input.

A mempool tx at verbosity `2` omits both. With `blockhash` naming a disconnected block, a parent from that block's stale branch keeps its height. Stored prevouts that do not read are Core's `-32603` undo error.

An unknown txid is `-5` `No such mempool or blockchain transaction. Use gettransaction for wallet transactions.` Without a `blockhash`, a txid below `pruneheight` is `-5` `No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions.` (Core's no-txindex answer, not `-8`), unless the catch-up pool still has it: then the reply is that transaction with its block fields. The genesis coinbase txid is `-5` `The genesis block coinbase is not considered an ordinary transaction and cannot be retrieved` (Core).

REST `/rest/tx/` answers `404` `<txid> not found` for it, as Core (its txindex skips height 0). REST `/rest/tx/<txid>.json` answers `404` `<txid> not found` for a pruned tx, and `.hex`/`.bin` answer `404` with Core's no-txindex text, with the same exception.

### `decoderawtransaction`

All networks. Decode hex. Bytes are read as Core `DecodeHexTx`: the witness form (including a null tx: empty vin, flags 0) and the legacy form, each only when it consumes every byte.

When both decode, the witness form wins unless only the legacy form's scripts parse. `iswitness` `true` tries only the witness form and `false` only the legacy form. Flags 1 with an empty vin (superfluous witness record) and any other failure are `-22 TX decode failed`.

Every `asm` field in RPC JSON (`decodescript`, `decoderawtransaction`, verbose `getrawtransaction`, `getblock` verbosity 2 and 3, `gettxout`) is Core `ScriptToAsmStr`: a push of 4 bytes or fewer prints as a script number, a longer push as hex, a truncated push as `[error]`, and opcodes use Core `GetOpName` (`0`, `-1`, `1`..`16`, `OP_CHECKLOCKTIMEVERIFY`, `OP_UNKNOWN`). Only an input's `scriptSig.asm` names the sighash: a push that passes Core's STRICTENC signature check prints `[ALL]`, `[NONE|ANYONECANPAY]`, and so on in place of its last byte, unless the scriptSig is unspendable (a leading `OP_RETURN` or more than 10,000 bytes).

Coinbase vin is Core-shaped `{coinbase, sequence}`, with no `txid`/`vout`. No input prints `n`.

There is no top-level `hex`, as Core. `hash`, `size`, `vsize`, and `weight` come from Core's serialization, which writes the marker and flags only when some input has a witness, so a null tx is 10 bytes and its `hash` is its `txid`.

### `decodescript`

All networks. Core's object: `asm`, `desc`, Core-style `type`, and `address` when `Address::from_script` succeeds. No top-level `hex`, as Core.

`desc` is Core's inference with no keystore: `pk`, `multi`, `rawtr`, `addr`, else `raw`, with the BIP380 checksum. `p2sh` and `segwit` follow Core's `can_wrap`: a bare multisig, nonstandard, pubkey, pubkeyhash, P2WPKH, or P2WSH script with valid opcodes, no element over 520 bytes, no leading `OP_RETURN`, and no `OP_CHECKSIGADD` or `OP_SUCCESSx` gets `p2sh` (a script over 520 bytes still does). `segwit` (`asm`, `hex`, `type`, `address`, `desc`, `p2sh-segwit`) is P2WPKH for a pubkey or pubkeyhash script, else P2WSH, and is absent for P2WPKH, P2WSH, and any script with an uncompressed key.

`segwit.desc` is `wsh(multi(...))` for a multisig and `addr(...)` otherwise. Core infers other miniscript under `wsh(...)` and rbitcoin does not.

### `validateaddress`

All networks. Valid: `isvalid`, `address`, `scriptPubKey`, `isscript`, `iswitness`, plus `witness_version` / `witness_program` when segwit except pay-to-anchor. P2TR and P2A set `isscript` true. An unknown witness version (v2..v16 other than P2A) has no `isscript`, as Core.

A base58 address may carry leading and trailing whitespace (Core `DecodeBase58`). Bech32 may not. Invalid (parse fail or wrong chain): `{isvalid: false}` only — no `error` / `error_locations`.

### `sendrawtransaction` / `testmempoolaccept`

`sendrawtransaction` is live accept (RPC still admits under `-blocksonly`; serving-only refuse is IBD / tip-not-ready `relay disabled`). `testmempoolaccept` / `submitpackage` return `vsize_bip141` (raw `ceil(weight / 4)`) and `vsize_adjusted` (policy size). Deprecated `vsize` retains the adjusted value.

These size fields are omitted on rejected rows. `testmempoolaccept` is dry-run (`MempoolHub::test_accept_rows_async`: prepare + scripts + RBF/cluster checks; nothing enters the pool, so no commit / announce / RBF eviction / orphan park). Decoding tries the witness form only, as Core `DecodeHexTx` defaults.

Invalid hex or bytes are `-22`: `TX decode failed. Make sure the tx has at least one input.` from `sendrawtransaction`, and `TX decode failed: <hex> Make sure the tx has at least one input.` from `testmempoolaccept` and `submitpackage`. A transaction the active chain holds, its outputs spent or not, is `txn-already-known` from `testmempoolaccept`, alone or as a package member, and from every other admit (`submitpackage`, P2P, Esplora and Electrum). Core says `missing-inputs` once every output is spent, since its UTXO set no longer shows the tx.

`sendrawtransaction` of one with an output still in the UTXO set is `-27` `Transaction outputs already in utxo set` (after `maxburnamount`, before `version` and `maxfeerate`), and `-26` `txn-already-known` once those outputs are spent, including when the historical fee is over `maxfeerate` (Core says `-25` `bad-txns-inputs-missingorspent` there). A confirmed input that is not a coin (genesis, unspendable, or archive-only) is that same `-25`. A spend of an unspendable output that is still in the mempool is a script reject.

`testmempoolaccept` still reports `missing-inputs`. The genesis coinbase is not in the set. A live mempool duplicate is `txn-already-in-mempool` from `testmempoolaccept` and the txid from `sendrawtransaction`.

Archive-only after invalidate is not already-known. RPC-submit only: `maxfeerate` is Core **BTC/kvB**, a number or string (default **0.10**; `0` unlimited; `>= 1` is `-8`). It and `maxburnamount` parse like Core `AmountFromValue`: exponent forms such as `1e-05` are read, and a bad or negative amount is `-3`.

`sendrawtransaction` caps the base fee at that rate times BIP141 vsize, rounded up to a whole sat (Core `GetFee`). `testmempoolaccept` does the same over sigop-adjusted vsize. `submitpackage` compares each member's modified fee over its sigop-adjusted vsize with the rate, unrounded.

`sendrawtransaction` also takes the pre-0.19 boolean `allowhighfees` in that slot (`true` unlimited, `false` the default). Btcd `rpcclient` sends it because `/rbitcoin:` sorts below its `0.19.0` subversion check. sendraw over-cap is `-25` configured-max text. `testmempoolaccept` reject-reason stays `max-fee-exceeded`.

`maxburnamount` default **0**. As in Core, each output is checked alone: one that is unspendable (OP_RETURN or over 10,000 bytes) or whose script does not parse, worth more than the cap, is `-25`, as for `submitpackage`. nVersion outside 1–3 is `"version"`, as in Core. P2P relay admit does not apply these caps.

Multi-tx `testmempoolaccept` is sequential: earlier `allowed: true` rows stay (no abort-class blanking). A member that passes every check before scripts is a parent for a later one and counts toward its cluster. Once the walk is done, every member of a cluster over the cap is `too-large-cluster`, even one that failed its scripts or is over `maxfeerate`, as Core checks the cluster before scripts and `testmempoolaccept` asks `maxfeerate` after validation.

Outside such a cluster, a child of a member that is not allowed (scripts, `maxfeerate`) is `missing-inputs`. A member that fails earlier, such as one already in the mempool, keeps its reason and is not counted, and a later member that spends a pooled one joins its pool cluster.

### `estimatesmartfee`

**10-minute inclusion frontier** — not Core historical multi-horizon. Core's result shape: `{feerate, blocks}`, or `{errors, blocks}` with no `feerate` when there is no estimate. Like Core, `feerate` is at least `mempoolminfee`.

Target 1 answers as target 2 and reports `blocks` 2 until mempool flow is warm (flow fullness 1). Core's `estimateSmartFee` always treats 1 as 2. Optional `options.fee_rate_estimator` (`auto`, `block_policy`, `mempool_policy`) and `options.verbosity` are checked and do not change the feerate.

See [`mempool-fee-estimation.md`](./mempool-fee-estimation.md).

### `getnetworkhashps`

Core `GetNetworkHashPS`: `chainwork(end) − chainwork(start)` over `(maxTime − minTime)` in the lookup window. Default `nblocks` 120. `nblocks` `-1` uses `height % difficulty_adjustment_interval + 1`, or every block when that interval is 0 (a custom signet with a block time over two weeks). A window longer than the chain is capped to `height`. `height` `-1` (the default) is the tip. Genesis / zero dt → `0.0`.

As in Core, `nblocks` 0 or below `-1` is `-8` `Invalid nblocks. Must be a positive number or -1.`, and a `height` below `-1` or past the tip is `-8` `Block does not exist at specified height`. A number that is not an `int` is `-1` `JSON integer out of range`, and another JSON type is `-3` `Wrong type passed`; null or omitted is the default.

### `generatetoaddress` / `generatetodescriptor` / `generateblock` / `generate`

**Regtest, and signet whose challenge is exactly `OP_TRUE`.** Mine through `ChainHub::accept_block` (same confirm as P2P). The `OP_TRUE` signet path uses signet bits and an empty BIP325 solution. First generated block includes `select_block_template`, then `remove_for_block`. The header version is Core `BlockAssembler`'s: `--block-version` when set on regtest, else `ComputeBlockVersion` at the parent, so generated blocks signal every `STARTED` or `LOCKED_IN` deployment. Unlike the template, an override does not add a `LOCKED_IN` bit. Default regtest `testdummy` therefore locks in after 288 generated blocks and is active from height 432, as in Core.

`generatetodescriptor` accepts `raw(HEX)`, `addr(ADDRESS)`, or a bare address.

### `getblocktemplate` / `getmininginfo`

All networks. A maintained pool is served, including while peer relay is off. An empty pool is served before maintenance.

A nonempty pool before maintenance returns `-10`. `-blocksonly` returns a permanent error so a miner does not retry. Template from `select_block_template`.

`-blockmintxfee` skips whole chunks under the floor (Core chunk feerate). `rules` must include `segwit`, `signet` on signet, and `consensuscleanup` on testnet5 (`-8` `Support for 'consensuscleanup' rule requires explicit client support`: BIP 54 changes the coinbase a miner must build). A rule that is not a string is `-3`.

A `template_request` that is not an object is `-3` `Wrong type passed`, whatever the pool state; null counts as omitted. A proposal needs no rules. One without string `data` is `-3`. A mode other than `template` or `proposal` is `-8` `Invalid mode`.

The template has Core's `rules` (`csv`, `!segwit` and `taproot` once segwit is active, `!signet`, `!consensuscleanup` on testnet5, `testdummy` once active), `vbavailable`, `vbrequired` `0`, `coinbaseaux` `{}`, and `signet_challenge` on signet. Before segwit it has the legacy sigop and size limits and no `weightlimit`. `default_witness_commitment` is always present, as in Core 32.

`warnings` is the same string array as `getblockchaininfo` ([`COMPAT.md`](../COMPAT.md)). Proposal validates without connecting and returns Core reject needles (`bad-cb-missing`, `bad-cb-amount`, `bad-txns-premature-spend-of-coinbase`, `bad-txns-nonfinal` for BIP113 and BIP68, `bad-version`, `bad-diffbits`, `time-too-old`, …). `version` is `--block-version` when set (regtest only), else Core `ComputeBlockVersion`: `VERSIONBITS_TOP_BITS` plus the bit of every deployment that is `STARTED` or `LOCKED_IN`, with Core's start time, timeout and `min_activation_height` (state cached per period-end hash). By default regtest has `testdummy` (bit 28, start 0, no timeout, 144-block periods, 108 signals to lock in) and other networks have it never active. `--version-bits-params` changes that on any network but mainnet.

A locked-in `testdummy` sets bit 28 on an overridden version too. `longpollid` is Core's 64-hex tip followed by the mempool update counter, and waits until either changes. One whose first 64 characters are not a hash is `-8`.

A non-string one waits on the current tip. Stop during the wait is `-9` `Shutting down`. On mainnet a template needs a peer (`-9`) and a node out of IBD (`-10`).

A proposal of a connected block, or of one this process connected and then reorged off, is `duplicate`. Of an invalid block `duplicate-invalid`. And of any other known header `duplicate-inconclusive`.

The reorged-off mark is not kept across a restart. `getmininginfo.blockmintxfee` is 8-decimal BTC/kvB (`sat_btc_json`, same helper as mempool fees). `getmininginfo` reads the tip header once for `blocks`, `bestblockhash`, `bits`, and `target`.

Its `next` has the template's bits for the next block. `next` and `networkhashps` are read by height at or below that tip, so a connect above it keeps the sample. A disconnect during the reads, or a failed read, waits for the running tip job and starts the sample over, and 8 samples end in an error.

`currentblockweight` and `currentblocktx` are the reserved 8000 plus the transactions of the last block a template, `generate`, or `generateblock` assembled, recorded per block (`generateblock` counts as empty, as in Core). The Stratum v2 template provider does not set them.

### `prioritisetransaction` / `getprioritisedtransactions`

All networks. Local mining fee delta (sat). Dummy must be 0.

Selector re-chunks on modified fee, so a negative delta on a child leaves that child's parent in the template. The feerate announced to peers is base fee plus this delta. A full pool evicts on it too: a lifted transaction is not dropped for its low base fee.

### `savemempool` / `importmempool`

All networks. Core's `mempool.dat` bytes (`src/node/mempool_persist.cpp`). `savemempool` writes `{datadir}/mempool.dat` (version 2, fresh 8-byte XOR key) through `mempool.dat.new`, a sync and a rename, and returns `{"filename"}`.

Entries are the live pool in mining order with accept time and `prioritisetransaction` delta, then the deltas of txids not in the pool, then the unbroadcast set. Write failure is `-1` `Unable to dump mempool to disk`. `importmempool filepath (options)` reads a version 1 or 2 file and admits each entry through normal admission (no orphan parking), stamped with the current time unless `use_current_time` is `false`.

An entry older than `-mempoolexpiry` is skipped. `apply_fee_delta_priority` adds the file's deltas. `apply_unbroadcast_set` marks the listed txids that are now in the pool.

The options may also be top-level named parameters. A file that does not open or parse is `-1` `Unable to import mempool file, see debug.log for details.`. A catch-up pool is `-10`.

A large file can take minutes to admit: `rbitcoin-cli --rpcclienttimeout=0 importmempool PATH` waits for it over TCP. Differences from Core: the node keeps its own pool in `{datadir}/mempool/` and neither loads nor writes `mempool.dat` at startup or shutdown. There is no `-persistmempoolv1`.

An imported transaction is announced to peers like any other admit.

### `getmempoolcluster`

All networks. Cluster weight / chunks from the live graph (modified fees). Same chunks as mining selection.

Equal-feerate chunks stay separate, as in Core. Linearization differences: [`COMPAT.md`](../COMPAT.md) (Mempool structure). `clusterweight` and `chunkweight` are sigop-adjusted (Core).

The cluster size limit itself counts raw weight (`COMPAT.md`).

### `getmempoolancestors` / `getmempooldescendants`

All networks. Exclusive walks of the live cluster graph. `verbose` reuses `getmempoolentry` fields.

### `getmempoolfeeratediagram`

All networks. Core's cumulative diagram: `{weight: 0, fee: 0}`, then one point per mining chunk, each holding the running sum of sigop-adjusted weight and modified fee, so the last point is the whole pool. Chunks follow Core's chunk order: higher exact modified feerate first, then the smaller equal-feerate prefix in the cluster's linearization, then the smaller maximum txid. A chunk with a zero or negative modified fee (a deprioritised child) is included, after every chunk that pays.

### `submitpackage`

All networks. `MempoolHub::submit_package_rpc` admits each tx with trim deferred, then package-evaluates a remainder of two or more that failed static min relay, the dynamic mempool min fee, or missing inputs. The package path is a child-with-parents tree.

An in-mempool parent outside the remainder still supplies prevouts. When that remainder's combined fee meets the dynamic mempool min fee, those members skip individual floor checks. `fees.effective-feerate` / `effective-includes` for an individually admitted tx are that tx's modified fee and its own wtxid.

For a package-eval tx they are the remainder's summed modified fees and vsizes, in package order. One trim runs after the package. A tx that was admitted and then dropped is `mempool full`.

Package-admitted txs use the same relay-age clock as an individual admit. RPC `maxfeerate` / `maxburnamount` / `"version"` pre-checks. A member whose own feerate exceeds `maxfeerate`, including a parent that exists only in the package, is rejected (`max feerate exceeded`) and is not used to rescue the rest.

An individual admit still lists the transactions it replaced. A member whose txid is already in the mempool is read again after that trim, as Core `AcceptPackage` does: under another witness it is `{txid, other-wtxid}` (the live wtxid, Core `DIFFERENT_WITNESS`) and is not a failure. Gone, it is `mempool full`.

A 3-gen chain admits when fees/policy allow. A later member that failed missing-inputs and is not in a successful remainder stays `bad-txns-inputs-missingorspent`. `IsChildWithParentsTree` `-25` (`package topology disallowed. not child-with-parents or parents depend on each other.`) applies only when `RBITCOIN_RPC_PACKAGE_DIALECT` is on, after the `maxburnamount` check as in Core ([`env-knobs.md`](./env-knobs.md)).

`package_msg` / `tx-results` / `replaced-transactions`. `package_msg` is Core's bare reason, `unspent-dust` or `too-large-cluster`, when the package evaluation fails one of those rules (a child leaves its parent's ephemeral anchor unspent, or the package exceeds the cluster cap) and no member failed alone for another reason first. Otherwise it is `transaction failed` on any failed member.

Members are checked one at a time (scripts, TRUC, ephemeral, RBF, cluster cap), while Core checks the package as a whole (TRUC, feerate, package RBF, cluster cap, ephemeral, then scripts), so a package that fails several rules, or a script, may report a different reason than Core ([`COMPAT.md`](../COMPAT.md)). Esplora `POST /txs/package` runs this same `submitpackage` and answers its object. Electrum `broadcast_package` uses atomic `accept_package` (all-or-nothing; child-fail rollback).

### `gettxspendingprevout`

All networks. Live mempool spender of each `{txid,vout}`. `vout` is read as Core `getInt<int>`: a missing or null `vout` is `-3` `Missing vout`, a non-number is `-3`, a value outside -2147483648 to 2147483647 is `-1` `JSON integer out of range`, and a negative one is `-8` `Invalid parameter, vout cannot be negative`.

### `submitblock`

All networks. Bytes are read as Core `DecodeHexBlk` (also proposal `data`): each tx as Core's witness form, and bytes after the last tx are ignored. Like Core, a coinbase with a witness commitment and no witness first gets the 32-byte zero reserved value once segwit is active.

The parent's height comes from the connected chain, a header tip, or a walk of at most 10,000 stored headers. A parent past that walk is treated as before segwit, so the block is left as sent. Then Core `AcceptBlock`'s rules run against the parent, on the active chain or not: `ContextualCheckBlockHeader`, `CheckBlock`, and `ContextualCheckBlock` (finality at the parent's median time and height, BIP34, the witness commitment, weight).

A peer's block gets the same checks before it is held. A block that extends the tip is then sent as `cmpctblock` to peers that sent `sendcmpct` announce=1 and have the parent, before connect reads its inputs, as for a P2P block (Core `AcceptBlock` `NewPoWValidBlock`). A block whose parent the checks could not find ran no body rule, so it is not sent early: connect checks it. Then the same `ChainHub::accept_received_block` as a P2P `block` message: tip-extend, or hold by hash + most-work `accept_branch`. A consensus reject is a BIP22 reason string.

A client that disconnects before the answer does not cancel the submit.

A local store fault, including one reading the parent or tip header or a spent output, is RPC error `-25` (Core `state.IsError()`). A cancelled connect is `inconclusive`. Neither caches the block as invalid.

A `time-too-new` reject is not cached, as in Core (`BLOCK_TIME_FUTURE`): once the node clock is within two hours of the block time, the same block is checked again. A `time-too-old` reject is not cached either, so a second submit still answers `time-too-old`. A block that does not extend the tip uses that same clock, including under `setmocktime`, and the same BIP22 reason as a tip block (`time-too-new`, `time-too-old`, `bad-diffbits`).

`bad-diffbits` is remembered. A later submit of a block this node already holds, when that block still does not beat the tip, is `duplicate`. The first submit of an equal-work sibling stays `inconclusive`.

A block whose parent is marked invalid is `bad-prevblk` (Core `AcceptBlockHeader`), from a peer too. It is not kept, held, or marked, so `reconsiderblock` of the parent does not bring it back, and a submit after that reconsider connects it.

### `getblockfilter`

All networks. Requires `--block-filter-index`. `filtertype` `basic` only (anything else is `-5`).

Returns `filter` and `header` hex. `header` is in display (reversed) byte order, like block hashes and txids, matching Core. A sealed best-chain height uses the index. One block whose parent filter header is already sealed (genesis uses the zero prev-header) is built from the stored body.

A stale branch is rebuilt back to that sealed fork point, at most 10,000 stale blocks. A longer branch is -1 “Filter not found. Stale branch is deeper than 10000 blocks.” (Core stores every connected block's filter and has no such limit).

An unsealed best-chain gap is “Filter not found. Block filters are still in the process of being indexed.” Unknown hash is `-5` “Block not found”. A known block that never connected (a header alone, or a held side-branch body) is `-5` “Filter not found. Block was not connected to active chain.”, ahead of the indexing answer. Flag off is “Index is not enabled”. REST `/rest/blockfilter/` stays watermark-only (“still in the process of being indexed” past the watermark).

### `gettxout`

All networks. `n` is read as Core `getInt<uint32_t>`: a value outside 0 to 4294967295 is `-1` `JSON integer out of range`. Connected Class A + mempool.

`scriptPubKey` is the `getrawtransaction` object (`hex`, `asm`, Core `type`, `address` for a standard script, and `desc`). Default `include_mempool=true` returns `null` for a confirmed out spent by a live mempool tx. `include_mempool=false` still returns the confirmed coin.

A leftover still live in the hub (IBD / `-blocksonly`) uses the connected path, not `confirmations: 0`. A disconnected archive row is `null` (not tip+1 confirmations). A vout at or past the output count is `null`.

The genesis coinbase output is `null` (Core never adds it to the coins view). So is a confirmed unspendable output: a leading `OP_RETURN` (including the witness commitment) or a script over 10,000 bytes. A mempool output spent by another mempool tx is `null`.

An unspent mempool output is listed. REST `getutxos` follows. Both `gettxout` and REST `getutxos` pin one tip view and mempool settlement generation across membership, spentness, the mempool overlay, and the returned `bestblock` / `chaintipHash`, sampling up to 8 times if the tip, mempool settlement, or spend annotations are in flight, and failing with `-1` (HTTP `503` on REST) if they do not settle.

### `gettxoutsetinfo`

All networks. One pass over best-chain creates through the tip, or through `hash_or_height` (a best-chain height or block hash, positional or named). `hash_type` is `muhash` (default) or `none`.

`none` omits `muhash` from the result. `hash_serialized_3` is rejected (`'{hash_type}' is not a valid hash_type`), although it is Core's default. A Core caller that omits `hash_type` gets MuHash only.

The call reads every `spent.body` page a fold wrote that holds a scanned slot, and applies the delta value over it. A delta override does not split that read. It reads `txout.body` and `txid.body` in file order, in windows of at most 16 MiB.

A spent create that sits between live records is inside that window. There is no smaller gap cutoff. Only the 16 MiB span cap applies.

`seqsigwit.body` is not read. Each coin is serialized as it is found and then dropped. The MuHash multiply runs on an existing script-worker pool.

Only one scan is admitted at a time. A second call gets `gettxoutsetinfo already running` if the HTTP work queue admits it. With a full work queue it gets HTTP 503 `Work queue depth exceeded` first.

A disconnected call stops the scan, and a disconnect/reconnect during the scan (or a pending spend annotation at the selected height) fails with `block changed during scan` or `spend annotations pending`. The call can still be expensive: this node has no coinstats index. Same coins as `gettxout` with `include_mempool=false`: no genesis coinbase, no leading `OP_RETURN` or script over 10,000 bytes, immature coinbases included.

A spender above the selected height does not remove the coin. The two overwritten mainnet coinbases (heights 91722 and 91812) are omitted once the later BIP30-exception block is an ancestor. Returns `height`, `bestblock`, `txouts`, `bogosize`, `total_amount`, `transactions`, and `muhash` when the hash type is `muhash`.

`disk_size` is absent. A non-null `hash_type` or `use_index` of the wrong JSON type is Core's `-3` `Wrong type passed` object, naming every wrong position, before any value is checked. `use_index` is accepted and ignored once its type passes: there is no coinstats index here, so `false` changes nothing.

Core rejects `use_index=false` with a specific block (`-8`). `hash_or_height` goes through the same parser as `getblockstats`, with Core v32.1's `ParseHashOrHeight` and `ParseHashV` sentences. A known block off the best chain is `-32603` `Unable to read UTXO set`, Core's reply when its coinstatsindex has no entry for the block.

Core does answer for a stale block its index once connected.

### `getindexinfo`

All networks. Reports `txindex` synced at tip — we reconstruct by txid from Class A (no separate index flag). With `--block-filter-index`, also `basic block filter index`: `synced` once filters reach the tip, `best_block_height` the last filtered height.

With `--sh-index`, also `scripthashindex` (our name; Core has no such index): `best_block_height` is the last height an Electrum or Esplora history read sees now, and `synced` is true only when that height is the tip. While those reads are refused (the index is degraded or rebuilding, or a disconnect is rewriting its keys), or before any height is indexed (initial sync builds the index once it reaches the tip), it is `synced: false` at height `0`.

Without `--sh-index`, `getindexinfo "scripthashindex"` is `{}`.

### `getchaintips`

All networks. Active + archive `valid-fork` + held `valid-headers` + header-only (`submitheader` / P2P headers). Invalid body after a known header marks that branch `invalid`.

A tip at or above an invalidated block or a kept connect failure is `invalid`, and, as in Core, such a block is not listed when a tip builds on it (`SetBlockFailureFlags`). Side tips are not kept across a restart ([`COMPAT.md`](../COMPAT.md)).

### `getdeploymentinfo`

All networks. Buried deployments from `ChainParams` including `--test-activation-height`. `active` follows Core `DeploymentActiveAfter` (true for the *next* block). `hashstone` (the P2MR and leaf version 0xc2 drafts) has a row only where it has a height: regtest (1) or a `hashstone@H` overlay. Core leaves out a deployment that is not enabled.

A BIP9 deployment that can activate gets Core's `bip9` row: `status` and `status_next`, `since`, and, while it is started or locked in, `statistics` and the `signalling` string. A never-active deployment has no row, as in Core, so with default parameters only regtest lists `testdummy`. `blockhash` may name a stored block off the active chain, and its row is that block's own chain's state. A block more than 10,000 blocks above its fork point is `side header walk exceeded`, where Core answers. A `blockhash` that is not a string is `-3` `Wrong type passed`; null or omitted is the tip.

### `submitheader`

All networks. Same `ChainHub::ensure_header` as P2P `headers`. Hex may be an 80-byte header or a full block.

### `waitforblock` / `waitforblockheight` / `waitfornewblock`

All networks. The timeout is in milliseconds, 30 seconds when omitted and at most 120 seconds. Core waits without end at 0; here 0 waits the full 120 seconds. The reply is the tip, also when the wait runs out, so check its `hash` or `height`. A `blockhash` that is not 64 hex digits, with or without `0x`, is an error at once.

`waitfornewblock` takes Core's `current_tip` (position 1, or by name): the hash the caller last saw, parsed as a hash so hex case does not matter.

The call returns at once when the tip differs from it, which is what stops a block that arrived between two calls from being absorbed into the baseline. Omitted, the baseline is the tip when the call starts. `waitforblockheight` reads `height` as Core `getInt<int>`: a value outside i32 is `-1` `JSON integer out of range`, and a negative height returns the tip at once.

### `invalidateblock` / `reconsiderblock` / `preciousblock`

All networks. Disconnect/re-accept via `ChainHub`. Precious prefers equal-work siblings.

`invalidateblock` of a block that is not on the active chain marks it invalid and keeps its body. `reconsiderblock` clears that mark. A heavier child of the block can then become the tip.

`reconsiderblock` clears the marks on the block, its ancestors, and its descendants, as Core. Another rejected branch stays rejected, also when it shares an invalidated ancestor with the block. That holds for the branches the node still tracks (up to 64 fork tips, up to 128 header tips, held blocks, and the `preciousblock` one); an older one can be accepted again if a peer or `submitblock` extends it. `invalidateblock` of genesis returns null and changes nothing, as Core.

When a block of the next fork fails connect, `invalidateblock` marks it invalid, tries the next fork, and returns null, as Core.


## Manual bans (`setban` / `listbanned` / `clearbanned`)

`setban <subnet> <add|remove> (bantime) (absolute)` bans an IPv4/IPv6
address or CIDR subnet, or an onion (`.onion`) / I2P (`.b32.i2p`) identity,
which is banned as an identity on any port. A prefix wider than /8 (IPv4)
or /16 (IPv6) is refused.

- **Persistence.** Manual bans live in `{datadir}/banlist.json`, in Core's
  `banned_nets` shape. The file is rewritten on every change (a synced
  temporary file renamed over the old one, with the datadir synced after
  the rename, so a crash cannot leave an empty list behind) and reloaded
  at startup; entries whose time has run out are dropped on load. If the
  file exists at startup but cannot be read, the node starts with an
  empty in-memory list and does not write the file, so the unreadable
  file is never overwritten by a later change; while it cannot be
  loaded, `setban`, its `remove` form, and `clearbanned` fail with an
  error instead of reporting a change that would not be saved. If the
  datadir sync after a rename fails, the change still takes effect and
  the file on disk shows it, but the call reports an error; repeating
  the same command then retries the sync instead of failing as a
  duplicate.
- **Expiry.** `bantime` is seconds from now; omitted, 0, or negative
  means the default 86400 (24 hours). With `absolute` true, `bantime` is
  a unix time instead (an omitted one is 0), and one in the past is
  refused with `-8` ("Error: Absolute timestamp is in the past") rather
  than stored already expired; one equal to now is stored.
- **Enforcement and precedence.** Adding a ban disconnects every live
  session it matches, including a catch-up (IBD) session, which the sync
  loop drops on its next pass. A banned source is refused at inbound accept and a
  banned target is refused before an outbound dial, until the ban expires
  or is removed. A ban takes precedence over `addnode`, `--connect`, and
  `--trust-peer`: a banned peer is disconnected and refused even if it
  was added by hand or is trusted.
- **Loopback.** A manual ban matches loopback: `setban` can ban
  `127.0.0.1` or `::1`. This is Core parity (Core's own ban tests ban
  `127.0.0.0/24`) and differs from automatic discouragement, which never
  records a loopback peer.
- **Overlay identities.** An onion/I2P ban is enforced before an outbound
  dial to that identity and against live outbound sessions to it. An
  inbound connection from a Tor peer arrives through the local proxy and
  is seen as a loopback connection, so an onion ban cannot match it at
  accept; banning the proxy's loopback address instead would ban every
  Tor peer at once. A native inbound I2P connection is matched by its
  destination: a ban of that destination refuses it at accept, and a ban
  of `127.0.0.1` does not.
- **Hostnames.** A session dialed by hostname is matched against IP bans
  by the address the name resolves to when the node resolves it itself
  (a direct dial): the dial is refused before the handshake and a later
  ban disconnects the session. A name resolved by a proxy has no address
  known to the node, so an IP ban cannot match it.
- **Clearing.** `setban <subnet> remove` lifts one ban (`-30` when the
  target is not banned); `clearbanned` drops every manual ban and
  persists the empty list. `listbanned` lists manual bans only. Automatic
  discouragement for misbehavior is a separate in-memory set: these
  methods neither list nor clear it, and it is gone at restart.

## Permanent gaps (will not match Core)

| Method / area | Why |
|---------------|-----|
| Wallet RPC | No keystore |
| Stratum / pool | `getblocktemplate` / `getmininginfo` / `prioritisetransaction` are a cluster-chunk **selector** ([`COMPAT.md`](../COMPAT.md)). No stratum, no wallet keys. |
| Core `generate*` as a mining product | **Regtest harness only.** `submitblock` is the same receive path as P2P |
| `combinerawtransaction` / `createrawtransaction` / `signrawtransactionwithkey` / `createmultisig` / `deriveaddresses` | Not implemented (harness proxy only) |
| Decode Core dialect | Node `decodescript` `segwit.desc` infers no miniscript beyond `multi` (Core prints `wsh(<miniscript>)` where rbitcoin prints `addr(...)`); `validateaddress` omits `error_locations`. Official scripts stay `rpc-dialect`. |
| `scantxoutset` | No descriptor scan. Not implemented. Address history is Electrum/Esplora. |
| Address history via Core method names | Use Electrum/Esplora with `--sh-index` |
| Exact Core JSON field-for-field | Best-effort |
| Multi-user `rpcauth` / method whitelist | Future |

## Auth (current / future)

| Now | Future (not v1) |
|-----|-----------------|
| `{datadir}/rpc.sock` (filesystem) | TLS in-process / mTLS |
| `{datadir}/rpc.token` Bearer on TCP | multi-user tokens |
| TCP HTTP Basic from `--rpc-cookie-file` (operator-written; the node never creates it). The functional harness still uses its own cookie on the test proxy | `rpcallowip` |

## Related

- [`COMPAT.md`](../COMPAT.md) — product surface
- [`docs/operator/`](./operator/) — flags. Scripthash costs are [`docs/operator/storage.md`](./operator/storage.md)
- [`mempool-fee-estimation.md`](./mempool-fee-estimation.md) — fee product
- [`wallets.md`](./wallets.md) — which wallets use Electrum, Esplora, or this RPC
- [`lightning.md`](./lightning.md) — CLN, LDK, LND chain sources
