"""RPC and process lifecycle tests for the live node wrappers."""

import http.client
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
with patch.dict(os.environ, RBTC_NODE="test-node"):
    import interop_node
    import sync_node


class RpcTest(unittest.TestCase):
    def test_reuse_and_reconnect(self):
        for node in (interop_node, sync_node):
            first, second = Mock(), Mock()
            first.getresponse.return_value.read.side_effect = [
                b'{"result":1}', b'{"result":2}', http.client.IncompleteRead(b"{"),
            ]
            second.getresponse.return_value.read.return_value = b'{"result":3}'
            with self.subTest(node=node), patch.object(http.client, "HTTPConnection", side_effect=[first, second]) as connect:
                rpc = node.Rpc(1234, "unused")
                rpc.auth = "Bearer test"
                self.assertEqual(rpc.call("getblockcount"), 1)
                self.assertEqual(rpc.call("getblockcount"), 2)
                self.assertEqual(connect.call_count, 1)
                first.close.assert_not_called()
                self.assertEqual(rpc.call("getblockcount"), 3)
                first.close.assert_called_once_with()
                self.assertEqual(connect.call_count, 2)
                self.assertEqual(first.request.call_args, second.request.call_args)

    def test_retry_only_once(self):
        for node in (interop_node, sync_node):
            first, second = Mock(), Mock()
            first.request.side_effect = BrokenPipeError
            second.request.side_effect = ConnectionResetError
            with self.subTest(node=node), patch.object(http.client, "HTTPConnection", side_effect=[first, second]):
                rpc = node.Rpc(1234, "unused")
                rpc.auth = "Bearer test"
                with self.assertRaises(ConnectionResetError):
                    rpc.call("getblockcount")
                first.close.assert_called_once_with()
                second.close.assert_called_once_with()

    def test_rpc_error_is_not_retried(self):
        for node in (interop_node, sync_node):
            with self.subTest(node=node), patch.object(http.client, "HTTPConnection") as connect:
                conn = connect.return_value
                conn.getresponse.return_value.read.return_value = b'{"error":"unknown block"}'
                rpc = node.Rpc(1234, "unused")
                rpc.auth = "Bearer test"
                with self.assertRaisesRegex(RuntimeError, "unknown block"):
                    rpc.call("getblockheader", "tip")
                conn.request.assert_called_once()


class ActivationHeightsTest(unittest.TestCase):
    def test_regtest_runs_with_p2mr_off(self):
        for node in (interop_node, sync_node):
            with self.subTest(node=node):
                self.assertEqual(node.activation_heights("regtest", {}), {"p2mr": 4294967295})
                self.assertEqual(
                    node.activation_heights("regtest", {"testactivationheight": {"segwit": 120}}),
                    {"segwit": 120, "p2mr": 4294967295},
                )

    def test_scenario_p2mr_height_wins(self):
        for node in (interop_node, sync_node):
            with self.subTest(node=node):
                options = {"testactivationheight": {"p2mr": 200}}
                self.assertEqual(node.activation_heights("regtest", options), {"p2mr": 200})

    def test_other_networks_unchanged(self):
        for node in (interop_node, sync_node):
            with self.subTest(node=node):
                self.assertEqual(node.activation_heights("signet", {}), {})

    def test_sync_node_passes_p2mr_off(self):
        with tempfile.TemporaryDirectory() as datadir, ExitStack() as stack:
            argv = ["sync_node.py", "--network", "regtest", "--peer", "test-peer", "--datadir", datadir]
            stack.enter_context(patch.object(sys, "argv", argv))
            stack.enter_context(patch.object(sys, "stdin", []))
            stack.enter_context(patch.object(sync_node.signal, "signal"))
            stack.enter_context(patch.object(sync_node, "free_port", return_value=1))
            spawn = stack.enter_context(patch.object(subprocess, "Popen"))
            # The node "exits at start", so main() stops right after the spawn.
            spawn.return_value.poll.return_value = 1
            stack.enter_context(patch.object(sync_node, "emit"))
            with self.assertRaises(SystemExit):
                sync_node.main()
            args = spawn.call_args.args[0]
            i = args.index("--test-activation-height")
            self.assertEqual(args[i + 1], "p2mr@4294967295")


class SyncProcessTest(unittest.TestCase):
    def test_peer_sync_requests_received_blocks_and_fails_on_writer_abort(self):
        with tempfile.TemporaryDirectory() as datadir, ExitStack() as stack:
            argv = ["sync_node.py", "--network", "regtest", "--peer", "test-peer", "--datadir", datadir]
            stack.enter_context(patch.object(sys, "argv", argv))
            stack.enter_context(patch.object(sys, "stdin", ['{"op":"tip","id":1}']))
            stack.enter_context(patch.object(sync_node.signal, "signal"))
            stack.enter_context(patch.object(sync_node, "free_port", return_value=1))
            spawn = stack.enter_context(patch.object(subprocess, "Popen"))
            spawn.return_value.poll.return_value = None
            emit = stack.enter_context(patch.object(sync_node, "emit"))
            stack.enter_context(patch.object(sync_node.Rpc, "call", side_effect=[
                0, {"initialblockdownload": False}, RuntimeError("confirm cancelled"), None,
            ]))
            with self.assertRaises(SystemExit) as exited:
                sync_node.main()
            self.assertEqual(spawn.call_args.kwargs["env"]["RBITCOIN_RPC_WAIT_TIP_IDLE"], "received")
            self.assertEqual(exited.exception.code, 1)
            emit.assert_called_once_with({"event": "error", "message": "RPC failed: confirm cancelled"})


class InteropProcessTest(unittest.TestCase):
    def test_children_share_the_runner_group_and_node_stops_cleanly(self):
        with tempfile.TemporaryDirectory() as datadir, ExitStack() as cleanup:
            groups = []
            children = []
            popen = subprocess.Popen

            def start(args, **kwargs):
                # Each real child waits for EOF. Preserve the group options the
                # wrapper passes so a detached helper is visible to the test.
                kwargs["stdin"] = subprocess.PIPE
                child = popen(["cat"], **kwargs)
                cleanup.enter_context(child)
                children.append(child)
                groups.append(os.getpgid(child.pid))
                return child

            def rpc(method, *params):
                if method == "stop":
                    children[0].stdin.close()
                    return None
                return {"getblockcount": 1, "getbestblockhash": "tip",
                        "getblockheader": {"height": 1, "confirmations": 1}}[method]

            argv = ["interop_node.py", "--network", "regtest", "--peer", "test-peer",
                    "--datadir", datadir, "--stop-at", "tip"]
            with ExitStack() as wrapper_exit:
                wrapper_exit.enter_context(patch.object(sys, "argv", argv))
                wrapper_exit.enter_context(patch.object(subprocess, "Popen", start))
                wrapper_exit.enter_context(patch.object(interop_node, "free_port", return_value=1))
                wrapper_exit.enter_context(patch.object(interop_node.Rpc, "call", side_effect=rpc))
                wrapper_exit.enter_context(patch.object(interop_node.signal, "signal"))
                wrapper_exit.enter_context(patch.object(interop_node.atexit, "register", wrapper_exit.callback))
                with self.assertRaises(SystemExit) as exited:
                    interop_node.main()
            self.assertEqual(exited.exception.code, 0)
            self.assertEqual(children[0].returncode, 0)
            self.assertEqual(set(groups), {os.getpgrp()})


if __name__ == "__main__":
    unittest.main()
