#!/usr/bin/env python3
"""rbitcoin-node as the live node of the interop suite (bitcoin-consensus-spec
conformance/PROTOCOL.md section 5).

usage: interop_node.py --network N --datadir D --peer HOST:PORT --stop-at HASH --options JSON

Starts rbitcoin-node on an empty datadir, connected only to the peer, with the
scenario's test activation heights. rbitcoin dials BIP324 v2 only, so the runner
needs --v2transport. When the stop hash is on the active chain it prints the
stopped line for that block and exits 0. rbitcoin-node has no switch to stop
there, so with a stop hash below the peer's tip (PROTOCOL.md section 5) the
node passes it, and the active chain through it is what the runner compares
with bitcoind's. The line has no hash_serialized_3: rbitcoin keeps no UTXO set.

Environment: RBTC_NODE (rbitcoin-node), RBTC_STALL_SECS (seconds without tip
progress before giving up, default 120).
"""

import argparse
import atexit
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import time

NODE = os.environ["RBTC_NODE"]
STALL = float(os.environ.get("RBTC_STALL_SECS", "120"))

# Our regtest enforces the P2MR and OP_CHECKSHRINCS drafts from height 1
# (one deployment, p2mr). The spec's bitcoind is a release without them, where
# a witness v2 program and 0xd2..=0xd4 in a tapscript are unencumbered, so the
# node runs with p2mr out of reach. A scenario that names p2mr keeps its height.
P2MR_OFF = 4294967295


def activation_heights(network, options):
    heights = dict(options.get("testactivationheight", {}))
    if network == "regtest":
        heights.setdefault("p2mr", P2MR_OFF)
    return heights


def emit(obj):
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def fail(message, tip=None, height=None):
    ev = {"event": "error", "message": message}
    if tip is not None:
        ev["tip"] = tip
        ev["height"] = height
    emit(ev)
    sys.exit(1)


def active_height(rpc, block_hash):
    """The height of block_hash when it is on the active chain, else None."""
    try:
        hdr = rpc.call("getblockheader", block_hash)
    except RuntimeError:
        # An RPC error answer: the header is not known yet.
        return None
    return hdr["height"] if hdr.get("confirmations", -1) >= 1 else None


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Rpc:
    def __init__(self, port, token_path):
        self.port = port
        self.token_path = token_path
        self.auth = None
        self.id = 0
        self.conn = None

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def call(self, method, *params):
        if self.auth is None:
            with open(self.token_path) as token:
                self.auth = "Bearer " + token.read().strip()
        self.id += 1
        body = json.dumps({"jsonrpc": "2.0", "id": self.id, "method": method, "params": list(params)})
        headers = {"Authorization": self.auth, "Content-Type": "application/json"}
        for attempt in range(2):
            if self.conn is None:
                self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=60)
            try:
                self.conn.request("POST", "/", body, headers)
                data = self.conn.getresponse().read()
                break
            except (http.client.HTTPException, ConnectionError):
                self.close()
                if attempt:
                    raise
        obj = json.loads(data)
        if obj.get("error"):
            raise RuntimeError("%s: %s" % (method, obj["error"]))
        return obj["result"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--network", required=True)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--peer", required=True)
    ap.add_argument("--stop-at", required=True)
    ap.add_argument("--options", default="{}")
    a = ap.parse_args()
    options = json.loads(a.options or "{}")
    # As chain_harness.py: an option this wrapper does not apply is refused, not
    # dropped, so a scenario never runs under rules it did not ask for.
    unknown = set(options) - {"testactivationheight", "test", "vbparams"}
    if unknown:
        fail("unsupported options: %s" % ", ".join(sorted(unknown)))
    other = [t for t in options.get("test", []) if t != "bip94"]
    if other:
        fail("rbitcoin-node --test takes only bip94, not %s" % ", ".join(other))
    if options.get("vbparams"):
        fail("rbitcoin-node has no -vbparams")

    port = free_port()
    args = [NODE, "--network", a.network, "--datadir", a.datadir, "--connect", a.peer,
            "--no-listen", "--no-seeds", "--no-discover", "--rpc-listen", "127.0.0.1:%d" % port]
    for name, h in sorted(activation_heights(a.network, options).items()):
        args += ["--test-activation-height", "%s@%d" % (name, h)]
    for t in options.get("test", []):
        args += ["--test", t]
    env = dict(os.environ)
    env["RBITCOIN_RPC_WAIT_TIP_IDLE"] = "1"
    # On timeout the runner ends the wrapper's process group, including the node.
    with open(os.path.join(a.datadir, "node.log"), "wb") as log:
        proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, env=env)

    def reap():
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    atexit.register(reap)
    rpc = Rpc(port, os.path.join(a.datadir, "rpc.token"))

    def stop(code):
        try:
            rpc.call("stop")
        except Exception:  # noqa: BLE001
            pass
        finally:
            rpc.close()
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        return code

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(stop(1)))
    deadline = time.time() + 120
    while True:
        if proc.poll() is not None:
            fail("rbitcoin-node exited at start with %s (see %s/node.log)" % (proc.returncode, a.datadir))
        try:
            rpc.call("getblockcount")
            break
        except Exception:  # noqa: BLE001
            if time.time() > deadline:
                stop(1)
                fail("rbitcoin-node RPC did not come up")
            rpc.close()
            rpc.auth = None
            time.sleep(0.1)

    tip, height = None, -1
    last_change = time.time()
    while True:
        if proc.poll() is not None:
            fail("rbitcoin-node exited with %s (see %s/node.log)" % (proc.returncode, a.datadir), tip, height)
        try:
            best = rpc.call("getbestblockhash")
            h = rpc.call("getblockcount")
            # The stop hash joins the active chain only when the tip moves.
            at = active_height(rpc, a.stop_at) if best != tip else None
        except Exception as e:  # noqa: BLE001
            stop(1)
            fail("RPC failed: %s" % e, tip, height)
        if best != tip:
            tip, height = best, h
            last_change = time.time()
            emit({"event": "tip", "tip": tip, "height": height})
        if at is not None:
            emit({"event": "stopped", "tip": a.stop_at, "height": at})
            sys.exit(stop(0))
        if time.time() - last_change > STALL:
            stop(1)
            fail("no tip progress for %d s" % STALL, tip, height)
        time.sleep(0.25)


if __name__ == "__main__":
    main()
