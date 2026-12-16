#!/usr/bin/env python3
"""rbitcoin-node as the live node of the peer-sync suite (bitcoin-consensus-spec
conformance/PROTOCOL.md section 5.1).

usage: sync_node.py --network N --datadir D --peer HOST:PORT --options JSON

Starts rbitcoin-node on an empty datadir, connected only to the peer (the
runner, which serves blocks Core rejects as well as the chain), with the
scenario's test activation heights. Answers each request on standard input:

  {"op":"tip","id":n}  ->  {"event":"tip","id":n,"tip":hash,"height":n}
  {"op":"stop"}        ->  {"event":"stopped","tip":hash,"height":n}

The relay flag initialblockdownload can clear at genesis. With
RBITCOIN_RPC_WAIT_TIP_IDLE=received, getblockcount and getbestblockhash also wait
for the IBD coordinator to drain received blocks and for the tip-accept
lane to finish. A cancelled or timed-out read fails the check.
Standard input closing stops the node.

The runner starts this command in a process group of its own and signals the
whole group when it gives up on it, so rbitcoin-node needs no watchdog here.

Environment: RBTC_NODE (rbitcoin-node).
"""

import argparse
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import time

NODE = os.environ["RBTC_NODE"]
# Corpus timestamps are fixed. Keep old tips eligible for relay.
MAX_TIP_AGE = 2**62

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


def fail(message):
    emit({"event": "error", "message": message})
    sys.exit(1)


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
                self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=300)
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

    def tip(self):
        # Both RPCs wait for received work. Retry if the height changed between reads.
        while True:
            height = self.call("getblockcount")
            best = self.call("getbestblockhash")
            if self.call("getblockcount") == height:
                return best, height


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--network", required=True)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--peer", required=True)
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
            "--no-listen", "--no-seeds", "--no-discover", "--rpc-listen", "127.0.0.1:%d" % port,
            "--max-tip-age", str(MAX_TIP_AGE)]
    for name, h in sorted(activation_heights(a.network, options).items()):
        args += ["--test-activation-height", "%s@%d" % (name, h)]
    for t in options.get("test", []):
        args += ["--test", t]
    env = dict(os.environ)
    env["RBITCOIN_RPC_WAIT_TIP_IDLE"] = "received"
    log = open(os.path.join(a.datadir, "node.log"), "wb")
    proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, env=env)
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

    try:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            req = json.loads(line)
            if proc.poll() is not None:
                fail("rbitcoin-node exited with %s (see %s/node.log)" % (proc.returncode, a.datadir))
            if req.get("op") == "tip":
                # Keep the relay check. The synchronized reads in rpc.tip()
                # wait for the independent IBD writer even if this is already false.
                while rpc.call("getblockchaininfo")["initialblockdownload"]:
                    time.sleep(0.05)
                best, height = rpc.tip()
                emit({"event": "tip", "id": req["id"], "tip": best, "height": height})
            elif req.get("op") == "stop":
                best, height = rpc.tip()
                emit({"event": "stopped", "tip": best, "height": height})
                sys.exit(stop(0))
    except Exception as e:  # noqa: BLE001
        stop(1)
        fail("RPC failed: %s" % e)
    sys.exit(stop(1))


if __name__ == "__main__":
    main()
