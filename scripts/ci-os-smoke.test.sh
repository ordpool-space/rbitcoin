#!/usr/bin/env bash
# Contract: PR OS smoke is store platform-diff tests (including mmap
# sealed fuse) + a few-block query confirm + node --smoke, not a packaged
# musl/Windows/Darwin snapshot. Does not invoke cargo.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/scripts/ci-os-smoke.sh"
PASS=0
FAIL=0
source "$ROOT/scripts/contract-assert.sh"


out="$(CI_OS_SMOKE_DRY_RUN=1 "$RUN")"
assert_ok "dry-run names store platform + query confirm + node --smoke" \
  grep -qx "smoke=store-platform+query-confirm+node-smoke" <<<"$out"
assert_ok "dry-run does not export deleted RBITCOIN_HEAD_SCALE" \
  test "$(grep -c 'RBITCOIN_HEAD_SCALE' <<<"$out" || true)" = "0"
assert_ok "dry-run lists TableFile advise tests" \
  grep -q "file::advise_tests" <<<"$out"
assert_ok "dry-run lists mmap sealed fuse roundtrip" \
  grep -q "fuse8_filter::no_false_negatives_and_roundtrip" <<<"$out"
assert_ok "dry-run lists seal publish remap" \
  grep -q "segmented_head::insert_roll_seal_lookup_roundtrip" <<<"$out"
assert_ok "dry-run lists mapped SH BDZ3 occ" \
  grep -q "bdz::compact_packed_fd_is_bdz3_and_matches_ram" <<<"$out"
assert_ok "dry-run lists the exact pread errno pin" \
  grep -q "pread_file_exact_reports_the_pread_errno" <<<"$out"
assert_ok "dry-run lists query connect-chain confirm" \
  grep -q "chain_view_pin_asof_reorg" <<<"$out"
assert_ok "dry-run lists query SH-cap confirm" \
  grep -q "sh_history_caps" <<<"$out"
assert_ok "dry-run has no skips off Windows" \
  grep -qx "skip=" <<<"$out"
assert_ok "dry-run lists SH RAM / mem_available probes" \
  grep -q "sorted_run::mem_available" <<<"$out"
assert_ok "dry-run lists Darwin vm page math" \
  grep -q "sorted_run::darwin_vm" <<<"$out"
assert_ok "dry-run lists the default IO session per OS" \
  grep -q "bulk_io::unset_io_env_opens_a_session" <<<"$out"
assert_ok "only Windows lists the default session kind test" \
  test "$(grep -c 'uring_session::default_kind_follows_os' <<<"$out" || true)" = "0"
assert_ok "dry-run lists pool session tests" \
  grep -q "uring_session::pool_" <<<"$out"
assert_ok "only Windows lists the exclusive listen bind" \
  grep -qx "net=" <<<"$out"

out="$(CI_OS_SMOKE_DRY_RUN=1 CI_OS_SMOKE_UNAME=MINGW64_NT-10.0-20348 "$RUN")"
assert_ok "Windows dry-run skips concurrent grow/read abort" \
  grep -qx "skip=concurrent_readers_during_append_and_grow" <<<"$out"
assert_ok "Windows dry-run still maps sealed fuse" \
  grep -q "fuse8_filter::no_false_negatives_and_roundtrip" <<<"$out"
assert_ok "Windows dry-run still rolls seal + maps fuse" \
  grep -q "segmented_head::insert_roll_seal_lookup_roundtrip" <<<"$out"
assert_ok "Windows dry-run still maps SH BDZ3 occ" \
  grep -q "bdz::compact_packed_fd_is_bdz3_and_matches_ram" <<<"$out"
assert_ok "Windows dry-run still confirms a few blocks" \
  grep -q "chain_view_pin_asof_reorg" <<<"$out"
assert_ok "Windows dry-run lists IOCP session tests" \
  grep -q "io_session_iocp" <<<"$out"
assert_ok "Windows dry-run counts IOCP reads" \
  grep -q "read_count::an_iocp_read" <<<"$out"
assert_ok "Windows dry-run pins the IOCP default session kind" \
  grep -q "uring_session::default_kind_follows_os" <<<"$out"
assert_ok "Windows dry-run lists the exclusive listen bind" \
  grep -qx "net=reuseaddr_specific_bind_cannot_take_a_wildcard_listen_port" <<<"$out"
assert_ok "Windows dry-run pins loc SIMD (SSE2) vs scalar" \
  grep -qx "primitives=loc_simd::" <<<"$out"

out="$(CI_OS_SMOKE_DRY_RUN=1 CI_OS_SMOKE_UNAME=Darwin "$RUN")"
assert_ok "Darwin dry-run runs concurrent grow/read" \
  grep -qx "skip=" <<<"$out"
assert_ok "Darwin dry-run still confirms a few blocks" \
  grep -q "chain_view_pin_asof_reorg" <<<"$out"
assert_ok "Darwin dry-run pins loc SIMD (NEON) vs scalar" \
  grep -qx "primitives=loc_simd::" <<<"$out"
assert_ok "Darwin dry-run binds RPC unix sockets under its TMPDIR" \
  grep -qx "rpc=unix_socket" <<<"$out"
assert_ok "Darwin dry-run binds Esplora unix sockets under its TMPDIR" \
  grep -qx "esplora=unix" <<<"$out"

out="$(CI_OS_SMOKE_DRY_RUN=1 CI_OS_SMOKE_UNAME=Linux "$RUN")"
assert_ok "Linux dry-run leaves loc SIMD to the full suite" \
  grep -qx "primitives=" <<<"$out"
assert_ok "Linux dry-run leaves unix sockets to the full suite" \
  grep -qx "rpc=" <<<"$out"

# CI_OS_SMOKE_BUILD_JSON: run the binaries a workspace build already made.
# Stubs stand in for them, and a cargo on PATH that fails proves no rebuild.
WORK="$(mktemp -d "${TMPDIR:-/tmp}/rbtc-os-smoke-test.XXXXXX")"
trap 'rm -rf -- "$WORK"' EXIT
mkdir -p "$WORK/bin"
printf '#!/bin/sh\necho "cargo $*" >>"%s/cargo-called"\nexit 1\n' "$WORK" >"$WORK/bin/cargo"
cat >"$WORK/bin/rbitcoin-node" <<EOF
#!/bin/sh
echo "\$*" >"$WORK/node-args"
while [ \$# -gt 0 ]; do
  if [ "\$1" = "--datadir" ]; then mkdir -p "\$2/store"; : >"\$2/store/scripthash.body"; fi
  shift
done
EOF
json="$WORK/build.json"
artifact() { # crate kind name executable
  printf '{"reason":"compiler-artifact","manifest_path":"%s/crates/%s/Cargo.toml","target":{"kind":["%s"],"name":"%s"},"executable":%s}\n' \
    "$WORK" "$1" "$2" "$3" "$4" >>"$json"
}
dry="$(CI_OS_SMOKE_DRY_RUN=1 CI_OS_SMOKE_UNAME=Darwin "$RUN")"
stub_suite() { # crate dry-run-key
  mkdir -p "$WORK/crates/$1"
  sed -n "s/^$2=//p" <<<"$dry" | tr ' ' '\n' | sed 's/$/x: test/' >"$WORK/$1.list"
  cat >"$WORK/bin/$1-suite" <<EOF
#!/bin/sh
if [ "\$1" = "--list" ]; then cat "$WORK/$1.list"; exit 0; fi
printf '%s %s\n' "\$PWD" "\$*" >"$WORK/$1.ran"
EOF
  artifact "$1" lib suite null
  artifact "$1" test suite "\"$WORK/bin/$1-suite\""
}
stub_suite rbitcoin-store filters
stub_suite rbitcoin-query query
stub_suite rbitcoin-primitives primitives
stub_suite rbitcoin-rpc rpc
stub_suite rbitcoin-esplora esplora
echo '{"reason":"build-finished","success":true}' >>"$json"
cp "$json" "$WORK/no-node.json"
artifact rbitcoin-node bin rbitcoin-node "\"$WORK/bin/rbitcoin-node\""
chmod +x "$WORK"/bin/*
smoke_built() { # json
  PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME=Darwin CI_OS_SMOKE_BUILD_JSON="$1" "$RUN" >"$WORK/out" 2>&1
}
fails_with() { # json message
  if smoke_built "$1"; then return 1; fi
  grep -q -- "$2" "$WORK/out"
}
assert_ok "a built workspace passes the smoke" smoke_built "$json"
assert_ok "a built workspace is not rebuilt" test ! -e "$WORK/cargo-called"
for want in "rbitcoin-store filters" "rbitcoin-query query" "rbitcoin-primitives primitives" \
  "rbitcoin-rpc rpc" "rbitcoin-esplora esplora"; do
  crate="${want% *}"
  assert_ok "$crate runs every filter from its crate directory" \
    grep -qxF "$WORK/crates/$crate $(sed -n "s/^${want#* }=//p" <<<"$dry")" "$WORK/$crate.ran"
done
assert_ok "the built node runs --smoke" grep -q -- "^--smoke --network regtest" "$WORK/node-args"
assert_ok "a build without the node fails" \
  fails_with "$WORK/no-node.json" "no rbitcoin-node bin rbitcoin-node"
assert_ok "a missing build file fails" fails_with "$WORK/absent.json" "absent.json"
cp "$WORK/bin/rbitcoin-query-suite" "$WORK/query-suite"
printf '#!/bin/sh\n[ "$1" = "--list" ] && exec cat "%s/rbitcoin-query.list"\necho "a test failed"; exit 101\n' "$WORK" >"$WORK/bin/rbitcoin-query-suite"
assert_ok "a failing test fails the smoke" fails_with "$json" "a test failed"
cp "$WORK/query-suite" "$WORK/bin/rbitcoin-query-suite"
: >"$WORK/rbitcoin-query.list"
assert_ok "a stale filter fails against a built workspace" fails_with "$json" "stale filter"
assert_ok "the test list goes through no here-string" test "$(grep -c '<<<' "$RUN" || true)" = "0"

# Standalone mode (no CI_OS_SMOKE_BUILD_JSON): builds platform targets via
# --no-run / cargo build --message-format=json-render-diagnostics, then executes
# each test binary directly instead of invoking cargo twice per crate.
cat >"$WORK/bin/cargo" <<EOF
#!/usr/bin/env bash
printf '%s\n' "\$*" >>"$WORK/cargo-log"
case "\$*" in
  *--workspace*)
    cat "$json"
    ;;
  *"--test listen"*)
    printf '{"reason":"compiler-artifact","manifest_path":"%s/crates/rbitcoin-net/Cargo.toml","target":{"kind":["test"],"name":"listen"},"executable":"%s/bin/rbitcoin-net-listen"}\n' "$WORK" "$WORK"
    ;;
  *"--test suite"*)
    grep -v '"rbitcoin-node"' "$json"
    ;;
  "build "*)
    grep '"rbitcoin-node"' "$json"
    ;;
  *)
    echo "unexpected cargo args: \$*" >&2
    exit 1
    ;;
esac
EOF
mkdir -p "$WORK/crates/rbitcoin-net"
printf 'reuseaddr_specific_bind_cannot_take_a_wildcard_listen_port: test\n' >"$WORK/rbitcoin-net.list"
cat >"$WORK/bin/rbitcoin-net-listen" <<EOF
#!/bin/sh
if [ "\$1" = "--list" ]; then cat "$WORK/rbitcoin-net.list"; exit 0; fi
echo "\$PWD \$*" >"$WORK/rbitcoin-net.ran"
EOF
chmod +x "$WORK/bin/cargo" "$WORK/bin/rbitcoin-net-listen"
# Restore rbitcoin-query.list after the stale-filter test cleared it.
sed -n 's/^query=//p' <<<"$dry" | tr ' ' '\n' | sed 's/$/x: test/' >"$WORK/rbitcoin-query.list"

run_smoke() { # uname [args...]
  local u="$1"
  shift
  PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME="$u" "$RUN" "$@" >"$WORK/out" 2>&1
}

: >"$WORK/cargo-log"
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "standalone Linux smoke builds suites once and node once" run_smoke Linux
assert_ok "standalone Linux runs exactly 2 cargo commands" \
  test "$(wc -l <"$WORK/cargo-log")" -eq 2
assert_ok "standalone Linux builds store and query suites together" \
  grep -qx "test --no-run --message-format=json-render-diagnostics -p rbitcoin-store -p rbitcoin-query --test suite" "$WORK/cargo-log"
assert_ok "standalone Linux builds node and cli with json output" \
  grep -qx "build -p rbitcoin-node -p rbitcoin-cli --message-format=json-render-diagnostics" "$WORK/cargo-log"

: >"$WORK/cargo-log"
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "--workspace mode runs a single workspace --no-run build" run_smoke Linux --workspace
assert_ok "--workspace mode invokes cargo exactly once" \
  test "$(wc -l <"$WORK/cargo-log")" -eq 1
assert_ok "--workspace mode reuses workspace feature unification" \
  grep -qx "test --workspace --exclude rbitcoin-bench --no-run --message-format=json-render-diagnostics" "$WORK/cargo-log"
assert_ok "--workspace mode runs rbitcoin-node --smoke" \
  grep -q -- "^--smoke --network regtest" "$WORK/node-args"

: >"$WORK/cargo-log"
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "--workspace forwards extra cargo args after --" \
  run_smoke Linux --workspace -- --features skip-flushes
assert_ok "--workspace passes forwarded features to cargo test --no-run" \
  grep -qx "test --workspace --exclude rbitcoin-bench --features skip-flushes --no-run --message-format=json-render-diagnostics" "$WORK/cargo-log"

# Windows standalone builds suite crates together, rbitcoin-net --test listen
# separately (never rbitcoin-net --test suite), and node+cli once.
win_dry="$(CI_OS_SMOKE_DRY_RUN=1 CI_OS_SMOKE_UNAME=MINGW64_NT-10.0-20348 "$RUN")"
sed -n 's/^filters=//p' <<<"$win_dry" | tr ' ' '\n' | sed 's/$/x: test/' >"$WORK/rbitcoin-store.list"
: >"$WORK/cargo-log"
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "standalone Windows smoke builds suite, net listen, and node" \
  run_smoke MINGW64_NT-10.0-20348
assert_ok "standalone Windows runs exactly 3 cargo commands" \
  test "$(wc -l <"$WORK/cargo-log")" -eq 3
assert_ok "standalone Windows suite build omits rbitcoin-net" \
  grep -qx "test --no-run --message-format=json-render-diagnostics -p rbitcoin-store -p rbitcoin-query -p rbitcoin-primitives --test suite" "$WORK/cargo-log"
assert_ok "standalone Windows builds rbitcoin-net --test listen without suite" \
  grep -qx "test --no-run --message-format=json-render-diagnostics -p rbitcoin-net --test listen" "$WORK/cargo-log"
assert_ok "standalone Windows runs net listen filter" \
  grep -q "reuseaddr_specific_bind_cannot_take_a_wildcard_listen_port" "$WORK/rbitcoin-net.ran"

# Darwin standalone builds all five platform suite crates together and node+cli once.
sed -n 's/^filters=//p' <<<"$dry" | tr ' ' '\n' | sed 's/$/x: test/' >"$WORK/rbitcoin-store.list"
: >"$WORK/cargo-log"
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "standalone Darwin smoke builds all five suite crates and node" \
  run_smoke Darwin
assert_ok "standalone Darwin runs exactly 2 cargo commands" \
  test "$(wc -l <"$WORK/cargo-log")" -eq 2
assert_ok "standalone Darwin builds store, query, primitives, rpc, and esplora suites together" \
  grep -qx "test --no-run --message-format=json-render-diagnostics -p rbitcoin-store -p rbitcoin-query -p rbitcoin-primitives -p rbitcoin-rpc -p rbitcoin-esplora --test suite" "$WORK/cargo-log"
# Restore Windows store filter list for the Windows backslash fixture below.
sed -n 's/^filters=//p' <<<"$win_dry" | tr ' ' '\n' | sed 's/$/x: test/' >"$WORK/rbitcoin-store.list"

# On Windows, backslash paths are normalized to POSIX slashes, and non-ASCII
# UTF-8 bytes (U+201D) in compiler messages parse cleanly through built_exe.
win_json="$WORK/win-paths.json"
python3 - "$json" "$win_json" "$WORK" <<'PY'
import json, sys
src, dst, work = sys.argv[1:]
with open(src, encoding="utf-8") as f, open(dst, "wb") as out:
    out.write('{"reason":"compiler-message","message":{"rendered":"warning: \u201d"}}\n'.encode("utf-8"))
    for line in f:
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        if m.get("reason") == "compiler-artifact" and m.get("executable"):
            m["manifest_path"] = m["manifest_path"].replace("/", "\\")
            m["executable"] = m["executable"].replace("/", "\\")
        out.write((json.dumps(m) + "\n").encode("utf-8"))
    net_art = {
        "reason": "compiler-artifact",
        "manifest_path": f"{work}/crates/rbitcoin-net/Cargo.toml".replace("/", "\\"),
        "target": {"kind": ["test"], "name": "listen"},
        "executable": f"{work}/bin/rbitcoin-net-listen".replace("/", "\\"),
    }
    out.write((json.dumps(net_art) + "\n").encode("utf-8"))
PY
smoke_built_win_c_locale() {
  PATH="$WORK/bin:$PATH" LC_ALL=C CI_OS_SMOKE_UNAME=MINGW64_NT-10.0-20348 CI_OS_SMOKE_BUILD_JSON="$1" "$RUN" >"$WORK/out" 2>&1
}
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "Windows backslash paths and UTF-8 JSON bytes run cleanly" smoke_built_win_c_locale "$win_json"
assert_ok "Windows backslash manifest_path resolves to POSIX crate dir" \
  grep -q "^$WORK/crates/rbitcoin-store " "$WORK/rbitcoin-store.ran"

# On POSIX (Linux/macOS), literal backslashes in directory names are preserved.
BS_DIR="$WORK/dir\\with\\bs"
mkdir -p "$BS_DIR/crates/rbitcoin-store" "$BS_DIR/crates/rbitcoin-query" "$BS_DIR/bin"
cp "$WORK/bin/rbitcoin-store-suite" "$BS_DIR/bin/rbitcoin-store-suite"
cp "$WORK/bin/rbitcoin-query-suite" "$BS_DIR/bin/rbitcoin-query-suite"
cp "$WORK/bin/rbitcoin-node" "$BS_DIR/bin/rbitcoin-node"
bs_json="$WORK/posix-bs.json"
python3 - "$bs_json" "$BS_DIR" <<'PY'
import json, sys
dst, base = sys.argv[1:]
rows = [
    ("rbitcoin-store", "test", "suite", f"{base}/bin/rbitcoin-store-suite"),
    ("rbitcoin-query", "test", "suite", f"{base}/bin/rbitcoin-query-suite"),
    ("rbitcoin-node", "bin", "rbitcoin-node", f"{base}/bin/rbitcoin-node"),
]
with open(dst, "w", encoding="utf-8") as out:
    for pkg, kind, name, exe in rows:
        out.write(json.dumps({
            "reason": "compiler-artifact",
            "manifest_path": f"{base}/crates/{pkg}/Cargo.toml",
            "target": {"kind": [kind], "name": name},
            "executable": exe,
        }) + "\n")
PY
smoke_built_linux() {
  PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME=Linux CI_OS_SMOKE_BUILD_JSON="$1" "$RUN" >"$WORK/out" 2>&1
}
rm -f "$WORK"/*.ran "$WORK/node-args"
assert_ok "POSIX literal backslashes in checkout and executable paths are preserved" \
  smoke_built_linux "$bs_json"
assert_ok "POSIX literal-backslash crate dir matches exactly" \
  grep -qF "$BS_DIR/crates/rbitcoin-store " "$WORK/rbitcoin-store.ran"

assert_fail_quiet "extra args after -- require --workspace" \
  env PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME=Linux "$RUN" -- --features skip-flushes
assert_fail_quiet "--workspace conflicts with CI_OS_SMOKE_BUILD_JSON" \
  env PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME=Linux CI_OS_SMOKE_BUILD_JSON="$json" "$RUN" --workspace
assert_fail_quiet "unknown flag fails" \
  env PATH="$WORK/bin:$PATH" CI_OS_SMOKE_UNAME=Linux "$RUN" --bogus

if [[ "$FAIL" -ne 0 ]]; then
  echo "ci-os-smoke.test.sh: $PASS passed, $FAIL failed"
  exit 1
fi
echo "ci-os-smoke.test.sh: $PASS passed"
