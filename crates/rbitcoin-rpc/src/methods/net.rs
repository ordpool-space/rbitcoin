use super::*;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

pub fn getnettotals(ctx: &RpcContext) -> Value {
    let bytes = ctx
        .peers
        .as_ref()
        .map(|h| h.byte_totals())
        .unwrap_or_default();
    let timemillis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    json!({
        "totalbytesrecv": bytes.recv,
        "totalbytessent": bytes.sent,
        "timemillis": timemillis,
        "uploadtarget": {
            "timeframe": 86400,
            "target": 0,
            "target_reached": false,
            "serve_historical_blocks": true,
            "bytes_left_in_cycle": 0,
            "time_left_in_cycle": 0,
        },
    })
}

/// Refill and stale-tip pass counts. Not an operator method: `help` omits it.
#[doc(hidden)]
pub fn outbound_pass(ctx: &RpcContext) -> Value {
    let counts = ctx
        .peers
        .as_ref()
        .map(|hub| hub.outbound_pass_counts())
        .unwrap_or_default();
    json!({
        "skipped_pinned": counts.skipped_pinned,
        "not_stagnant": counts.not_stagnant,
        "skipped_seeds_off": counts.skipped_seeds_off,
        "rotated": counts.rotated,
        "no_spare": counts.no_spare,
    })
}

pub fn getpeerinfo(ctx: &RpcContext, hub: &rbitcoin_net::PeerHub) -> Value {
    let chain = ctx.chain.as_deref();
    let rows: Vec<Value> = hub
        .snapshot()
        .into_iter()
        .map(|p| peerinfo_json(chain, p))
        .collect();
    json!(rows)
}

#[doc(hidden)]
pub fn peer_header_height(
    chain: &rbitcoin_net::ChainHub,
    hash: &bitcoin::BlockHash,
) -> Option<i64> {
    chain.header_height(hash).map(i64::from)
}

#[doc(hidden)]
pub fn peer_block_connected(chain: &rbitcoin_net::ChainHub, hash: &bitcoin::BlockHash) -> bool {
    chain.is_connected(hash)
}

#[doc(hidden)]
pub fn outbound_median_time_offset(rows: &[rbitcoin_net::PeerInfo]) -> i64 {
    rbitcoin_net::outbound_time_offset(rows)
}

pub fn peerinfo_json(chain: Option<&rbitcoin_net::ChainHub>, p: rbitcoin_net::PeerInfo) -> Value {
    let mut recv = serde_json::Map::new();
    for (k, v) in p.bytesrecv_per_msg {
        recv.insert(k, json!(v));
    }
    let mut sent = serde_json::Map::new();
    for (k, v) in p.bytessent_per_msg {
        sent.insert(k, json!(v));
    }
    let (synced_headers, synced_blocks) = match (p.best_known, chain) {
        (Some(h), Some(chain)) => {
            let height = peer_header_height(chain, &h).unwrap_or(-1);
            let blocks = if peer_block_connected(chain, &h) {
                height
            } else {
                -1
            };
            (height, blocks)
        }
        _ => (-1, -1),
    };
    let mut row = json!({
        "id": p.id,
        "addr": p.net.to_string(),
        "addrbind": p.addrbind.to_string(),
        "subver": p.subver,
        "inbound": p.inbound,
        "services": format!("{:016x}", p.services),
        "servicesnames": services_names(p.services),
        "version": p.version,
        "startingheight": p.startingheight,
        "lastsend": p.last_send,
        "lastrecv": p.last_recv,
        "conntime": p.conntime,
        "bytesrecv_per_msg": recv,
        "bytessent_per_msg": sent,
        "connection_type": p.conn_type.as_str(),
        "relaytxes": p.relay && !matches!(p.conn_type, rbitcoin_net::PeerConnType::BlockRelay),
        "transport_protocol_type": p.transport.as_str(),
        "network": p.network,
        "synced_headers": synced_headers,
        "synced_blocks": synced_blocks,
        "timeoffset": p.time_offset_secs,
        "bip152_hb_to": p.bip152_hb_to,
        "bip152_hb_from": p.bip152_hb_from,
        "last_block": p.last_block,
        "last_block_announcement": p.last_block_announcement,
        "last_transaction": p.last_transaction,
        "minfeefilter": sat_btc_json(p.minfeefilter_sat_kvb as i64),
        "bytesrecv": p.bytesrecv,
        "bytessent": p.bytessent,
        "last_inv_sequence": p.last_inv_sequence,
        "inv_to_send": p.inv_to_send,
        "addr_processed": p.addr_processed,
        "addr_rate_limited": p.addr_rate_limited,
        "inflight": p.inflight,
        "permissions": p.permissions,
    });
    if let Some(v) = p.pingtime {
        row["pingtime"] = json!(v);
    }
    if let Some(v) = p.minping {
        row["minping"] = json!(v);
    }
    if let Some(v) = p.pingwait {
        row["pingwait"] = json!(v);
    }
    if let Some(asn) = p.mapped_as {
        row["mapped_as"] = json!(asn);
    }
    row
}

pub fn ping(ctx: &RpcContext) -> Result<Value, Value> {
    if let Some(hub) = ctx.peers.as_ref() {
        hub.queue_pings();
    }
    Ok(Value::Null)
}

pub fn services_names(bits: u64) -> Vec<&'static str> {
    let mut n = Vec::new();
    if bits & 1 != 0 {
        n.push("NETWORK");
    }
    if bits & 8 != 0 {
        n.push("WITNESS");
    }
    if bits & 64 != 0 {
        n.push("COMPACT_FILTERS");
    }
    if bits & 0x400 != 0 {
        n.push("NETWORK_LIMITED");
    }
    if bits & 0x800 != 0 {
        n.push("P2P_V2");
    }
    n
}

pub fn require_peers(ctx: &RpcContext) -> Result<&rbitcoin_net::PeerHub, Value> {
    ctx.peers
        .as_deref()
        .ok_or_else(|| rpc_error(ERR_MISC, "P2P session table not attached"))
}

pub fn addnode(
    ctx: &RpcContext,
    hub: &rbitcoin_net::PeerHub,
    params: &RpcParams,
) -> Result<Value, Value> {
    let node = params.req_str(0, "node")?;
    let cmd = params.req_str(1, "command")?;
    let _v2 = params.opt_bool(2, "v2transport")?;
    let ready = hub.dial_ready().map_err(|e| rpc_error(ERR_MISC, e))?;
    if node.trim().is_empty() {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            "Error: Node address cannot be empty",
        ));
    }
    ready
        .addnode_host(node, cmd, ctx.network.default_p2p_port())
        .map_err(|e| rpc_error(ERR_MISC, e))?;
    Ok(Value::Null)
}

pub fn disconnectnode(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["address", "nodeid"])?;
    let hub = require_peers(ctx)?;
    // A peer already leaving keeps its row until its session returns, but
    // getpeerinfo no longer lists it. Miss it here too.
    let listed = hub.snapshot();
    let not_found = || {
        rpc_error(
            ERR_CLIENT_NODE_NOT_CONNECTED,
            "Node not found in connected nodes",
        )
    };
    if let Some(id) = params.opt_u64(1, "nodeid")? {
        if !listed.iter().any(|p| p.id == id) || !hub.disconnect_id(id) {
            return Err(not_found());
        }
        return Ok(Value::Null);
    }
    if let Some(a) = params.get(0, "address").and_then(|v| v.as_str()) {
        let addr = match rbitcoin_net::parse_peer_net(a) {
            Ok(addr) => addr,
            Err(e) => listed
                .iter()
                .map(|p| p.net)
                .find(|net| net.to_string().eq_ignore_ascii_case(a))
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, e.to_string()))?,
        };
        if !listed.iter().any(|p| p.net == addr) || !hub.disconnect_net(addr) {
            return Err(not_found());
        }
        return Ok(Value::Null);
    }
    Err(rpc_error(ERR_INVALID_PARAMS, "address or nodeid required"))
}

/// The end of an absolute `setban add`: the named timestamp itself,
/// with a timestamp in the past refused. (A missing bantime names 0,
/// which is always in the past.) Relative bantimes never reach here:
/// `ban_add_relative` measures them under the ban lock.
fn ban_until(now: u64, bantime: Option<i64>) -> Result<u64, Value> {
    let t = bantime.unwrap_or(0);
    if t < 0 || (t as u64) < now {
        return Err(rpc_error(
            ERR_INVALID_PARAMETER,
            "Error: Absolute timestamp is in the past",
        ));
    }
    Ok(t as u64)
}

/// Map a ban-list update failure to its RPC error: a duplicate `add` is
/// Core's -23; a ban file write failure is a plain misc error, and the
/// in-memory list is unchanged so the caller can retry. A directory
/// sync failure is also a misc error, but there the change did apply:
/// the message says so, and repeating the command retries the sync.
fn ban_update_error(e: rbitcoin_net::ban::BanUpdateError) -> Value {
    match e {
        rbitcoin_net::ban::BanUpdateError::AlreadyBanned(_) => {
            rpc_error(ERR_ALREADY_BANNED, "Error: IP/Subnet already banned")
        }
        rbitcoin_net::ban::BanUpdateError::Persist(e) => {
            rpc_error(ERR_MISC, format!("Error: Failed to write ban list: {e}"))
        }
        rbitcoin_net::ban::BanUpdateError::Unsynced(e) => rpc_error(
            ERR_MISC,
            format!("Error: Ban list written but its directory could not be synced: {e}"),
        ),
    }
}

pub fn setban(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["subnet", "command", "bantime", "absolute"])?;
    let hub = require_peers(ctx)?;
    let subnet = params.req_str(0, "subnet")?;
    let command = params.req_str(1, "command")?;
    let target = rbitcoin_net::parse_ban_target(subnet).map_err(|e| match e {
        rbitcoin_net::BanParseError::TooBroad => rpc_error(
            ERR_INVALID_PARAMETER,
            format!("Subnet is too broad: {subnet}"),
        ),
        rbitcoin_net::BanParseError::Invalid => {
            rpc_error(ERR_INVALID_IP_OR_SUBNET, "Error: Invalid IP/Subnet")
        }
    })?;
    match command {
        "add" => {
            // Core checks the ban list before the bantime: an exact
            // entry, or — for a bare host with no `/` — any subnet
            // covering it (`IsBanned(CNetAddr)`), is already banned. A
            // slashed target is an exact-key add even under a covering
            // subnet. Only a row still in force counts: a row expiring
            // exactly now is listed but no longer banned, and the add
            // below replaces it. `ban_add` re-checks coverage under the
            // ban lock, so these reads only keep Core's error order.
            let bare_host = !subnet.contains('/');
            let covered = bare_host
                && match &target {
                    rbitcoin_net::BanTarget::V4 { addr, .. } => {
                        hub.ip_banned(std::net::IpAddr::V4(*addr))
                    }
                    rbitcoin_net::BanTarget::V6 { addr, .. } => {
                        hub.ip_banned(std::net::IpAddr::V6(*addr))
                    }
                    _ => false,
                };
            let now = hub.now_secs();
            if covered
                || hub
                    .ban_list()
                    .1
                    .iter()
                    .any(|e| e.target == target && e.banned_until > now)
            {
                // A repeat of the very change whose directory sync
                // failed is not a duplicate: let it reach `ban_add`,
                // which retries the write.
                if !hub.ban_pending_retry(target) {
                    return Err(rpc_error(
                        ERR_ALREADY_BANNED,
                        "Error: IP/Subnet already banned",
                    ));
                }
            }
            let bantime = params.opt_i64(2, "bantime")?;
            let absolute = params.opt_bool(3, "absolute")?.unwrap_or(false);
            if absolute {
                // The past check and the timestamp both use this
                // sample; an absolute ban equal to now is stored.
                let until = ban_until(hub.now_secs(), bantime)?;
                hub.ban_add(target, until, bare_host)
                    .map_err(ban_update_error)?;
            } else {
                // A relative ban is measured from the moment the add
                // takes the ban lock, so it cannot be born expired
                // while waiting on an update ahead of it. A missing,
                // zero or negative bantime is the 24-hour default.
                let secs = match bantime {
                    Some(t) if t > 0 => t as u64,
                    _ => rbitcoin_net::ban::DEFAULT_BAN_SECS,
                };
                hub.ban_add_relative(target, secs, bare_host)
                    .map_err(ban_update_error)?;
            }
            Ok(Value::Null)
        }
        "remove" => {
            match hub.ban_remove(target).map_err(ban_update_error)? {
                // A repeated remove that repaired a pending directory
                // sync reports success: the removal it repeats had
                // already taken effect.
                rbitcoin_net::ban::RemovedBan::Removed(_)
                | rbitcoin_net::ban::RemovedBan::RepairedSync => Ok(Value::Null),
                rbitcoin_net::ban::RemovedBan::NotBanned => Err(rpc_error(
                    ERR_INVALID_IP_OR_SUBNET,
                    "Error: Unban failed. Requested address/subnet was not previously manually banned.",
                )),
            }
        }
        _ => Err(rpc_error(ERR_MISC, method_help("setban"))),
    }
}

pub fn listbanned(ctx: &RpcContext) -> Value {
    let Some(hub) = ctx.peers.as_ref() else {
        return json!([]);
    };
    // `time_remaining` is computed against the same clock sample the
    // list itself was swept with, not a second read.
    let (now, entries) = hub.ban_list();
    let rows: Vec<Value> = entries
        .into_iter()
        .map(|e| {
            json!({
                "address": e.target.to_string(),
                "ban_created": e.created,
                "banned_until": e.banned_until,
                "ban_duration": e.banned_until.saturating_sub(e.created),
                "time_remaining": e.banned_until.saturating_sub(now),
                "ban_reason": "manually added",
            })
        })
        .collect();
    json!(rows)
}

pub fn clearbanned(ctx: &RpcContext) -> Result<Value, Value> {
    let hub = require_peers(ctx)?;
    hub.ban_clear().map_err(ban_update_error)?;
    Ok(Value::Null)
}

pub fn addconnection(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["address", "connection_type", "v2transport"])?;
    let hub = require_peers(ctx)?;
    let address = params.req_str(0, "address")?;
    let typ_s = params.req_str(1, "connection_type")?;
    let _v2 = params.opt_bool(2, "v2transport")?.unwrap_or(true);
    let addr = rbitcoin_net::parse_peer_addr(address)
        .map_err(|e| rpc_error(ERR_INVALID_PARAMS, e.to_string()))?;
    let typ =
        rbitcoin_net::PeerConnType::parse(typ_s).map_err(|e| rpc_error(ERR_INVALID_PARAMS, e))?;
    hub.addconnection(addr, typ)
        .map_err(|e| rpc_error(ERR_MISC, e))?;
    Ok(json!({
        "address": address,
        "connection_type": typ.as_str(),
    }))
}

/// Node clock seconds: the live hub's (mock-aware) clock when attached, else
/// the wall clock.
fn node_now_secs(ctx: &RpcContext) -> u64 {
    if let Some(hub) = ctx.peers.as_ref() {
        return hub.now_secs();
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Core `addpeeraddress` (hidden): insert into addrman + durable peers file.
pub fn addpeeraddress(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["address", "port", "tried"])?;
    let address = params.req_str(0, "address")?;
    let port = params.req_u64(1, "port")?;
    let _tried = params.opt_bool(2, "tried")?;
    if port > u64::from(u16::MAX) {
        return Err(rpc_error(ERR_INVALID_PARAMS, "JSON integer out of range"));
    }
    let ip: std::net::IpAddr = address
        .parse()
        .map_err(|_| rpc_error(ERR_INVALID_PARAMETER, "Invalid IP address"))?;
    let addr = std::net::SocketAddr::new(ip, port as u16);
    let Some(am) = ctx.addrman.as_ref() else {
        return Err(rpc_error(ERR_MISC, "addrman not available"));
    };
    // RAM-only: do not rewrite peers on every call (p2p_getaddr_caching fills
    // via this RPC). The node still persists addrman on shutdown / catch-up.
    // The address is its own source, as in Core, and carries the call time.
    let now = node_now_secs(ctx);
    let last_seen = now.min(u64::from(u32::MAX)) as u32;
    let net = rbitcoin_net::NetAddr::from_socket(addr);
    let added = am
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .add_learned_addr_at(net, net, last_seen, 0, now, rbitcoin_net::MAX_ADDR_MAN);
    Ok(json!({ "success": added }))
}

/// Core `getnodeaddresses`: sample from addrman (`count=0` → all).
pub fn getnodeaddresses(ctx: &RpcContext, params: &RpcParams) -> Result<Value, Value> {
    params.reject_unknown(&["count", "network"])?;
    let count_raw = params.get(0, "count");
    let count: u64 = match count_raw {
        None | Some(Value::Null) => 1,
        Some(v) => {
            let n = json_i64(v)
                .ok_or_else(|| rpc_error(ERR_INVALID_PARAMS, "count must be an integer"))?;
            if n < 0 {
                return Err(rpc_error(
                    ERR_INVALID_PARAMETER,
                    "Address count out of range",
                ));
            }
            n as u64
        }
    };
    let network = params.opt_str(1, "network")?;
    if let Some(want) = network {
        if !matches!(want, "ipv4" | "ipv6" | "onion" | "i2p" | "cjdns") {
            return Err(rpc_error(
                ERR_INVALID_PARAMETER,
                format!("Network not recognized: {want}"),
            ));
        }
    }
    let Some(am) = ctx.addrman.as_ref() else {
        return Ok(json!([]));
    };
    let now = node_now_secs(ctx);
    let mut g = am.lock().unwrap_or_else(|e| e.into_inner());
    let mut rows = Vec::new();
    for e in g.entries() {
        let net = e.addr.network_label();
        if let Some(want) = network {
            if want != net {
                continue;
            }
        }
        rows.push(e);
        if count > 0 && (rows.len() as u64) >= count {
            break;
        }
    }
    let returned: Vec<rbitcoin_net::NetAddr> = rows.iter().map(|e| e.addr).collect();
    g.stamp_missing_seen_for(&returned, now);
    let services =
        rbitcoin_net::local_service_flags(ctx.query.prune_seqsigwit(), ctx.peers.as_deref())
            .to_u64();
    let mut out = Vec::with_capacity(rows.len());
    for e in rows {
        let net = e.addr.network_label();
        let last_seen = g.last_seen_of(&e.addr);
        out.push(json!({
            "time": rbitcoin_net::seeds::row_reply_time(last_seen, now),
            "services": services,
            "address": e.addr.host_str(),
            "port": e.addr.port(),
            "network": net,
        }));
    }
    Ok(Value::Array(out))
}

/// Live P2P sessions (Core `getconnectioncount`). Inbound + outbound.
/// Falls back to the outbound-follow counter when no PeerHub is attached.
pub fn connection_count(ctx: &RpcContext) -> u64 {
    if let Some(hub) = ctx.peers.as_ref() {
        hub.snapshot().len() as u64
    } else {
        ctx.connections.load(Ordering::Relaxed)
    }
}

pub fn localaddresses_json(ctx: &RpcContext) -> Value {
    let Some(hub) = ctx.peers.as_ref() else {
        return json!([]);
    };
    json!(hub
        .rpc_local_addresses()
        .into_iter()
        .map(|(address, port, score)| json!({
            "address": address,
            "port": port,
            "score": score,
        }))
        .collect::<Vec<_>>())
}

/// `getnetworkinfo.version`: Bitcoin Core 0.19.0 `CLIENT_VERSION`.
///
/// Typed clients compare this integer when they pick a response shape.
/// `bitcoincore-rpc` requires the pre-0.19 `bip9_softforks` map below
/// 190000 and then rejects our `getblockchaininfo`. This is an RPC shape
/// floor. P2P stays `protocolversion` 70016. The crate semver stays in
/// `subversion`. `--rpc-client-version` raises the reported integer for a
/// client that gates on a newer one, without changing any response shape.
pub const RPC_COMPAT_VERSION: u64 = 190_000;

/// `--rpc-client-version` / conf `rpc_client_version=`: 1 through 1000000.
pub fn parse_rpc_client_version(val: &str) -> Result<u64, String> {
    let n: u64 = val
        .parse()
        .map_err(|e| format!("rpc_client_version: {e}"))?;
    if !(1..=1_000_000).contains(&n) {
        return Err("rpc_client_version must be between 1 and 1000000".into());
    }
    Ok(n)
}

fn networks_json(ctx: &RpcContext) -> Value {
    let nets = rbitcoin_net::OnlyNet::ALL;
    let reach = match ctx.addrman.as_ref() {
        Some(am) => {
            let book = am.lock().unwrap_or_else(|e| e.into_inner());
            nets.map(|net| book.reachable(net))
        }
        None => nets.map(|net| rbitcoin_net::AddrMan::default().reachable(net)),
    };
    let proxies = ctx.peers.as_ref().map(|p| p.proxies()).unwrap_or_default();
    let rows: Vec<Value> = nets
        .into_iter()
        .zip(reach)
        .map(|(net, reachable)| {
            let proxy = proxies.proxy_for(net);
            json!({
                "name": net.label(),
                "limited": !reachable,
                "reachable": reachable,
                "proxy": proxy.map(|(addr, _)| addr.to_string()).unwrap_or_default(),
                "proxy_randomize_credentials": proxy.is_some_and(|(_, randomize)| randomize),
            })
        })
        .collect();
    json!(rows)
}

pub fn getnetworkinfo(ctx: &RpcContext) -> Value {
    let (cin, cout, timeoffset) = if let Some(hub) = ctx.peers.as_ref() {
        let rows = hub.snapshot();
        let (cin, cout) = rbitcoin_net::connection_counts(&rows);
        (cin, cout, outbound_median_time_offset(&rows))
    } else {
        (0, ctx.connections.load(Ordering::Relaxed), 0)
    };
    let flags =
        rbitcoin_net::local_service_flags(ctx.query.prune_seqsigwit(), ctx.peers.as_deref());
    let svc_bits = flags.to_u64();
    json!({
        "version": ctx.client_version,
        "subversion": ctx.subversion,
        "protocolversion": 70016,
        "localservices": format!("{svc_bits:016x}"),
        "localservicesnames": services_names(svc_bits),
        "localrelay": ctx.mempool.as_ref().is_none_or(|m| m.relay_enabled()),
        "timeoffset": timeoffset,
        "networkactive": true,
        "connections": cin + cout,
        "connections_in": cin,
        "connections_out": cout,
        "networks": networks_json(ctx),
        "relayfee": relay_fee_json(),
        "incrementalfee": relay_fee_json(),
        "localaddresses": localaddresses_json(ctx),
        "warnings": rpc_warnings(ctx),
    })
}
