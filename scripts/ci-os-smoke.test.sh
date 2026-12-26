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
echo "\$PWD \$*" >"$WORK/$1.ran"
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

if [[ "$FAIL" -ne 0 ]]; then
  echo "ci-os-smoke.test.sh: $PASS passed, $FAIL failed"
  exit 1
fi
echo "ci-os-smoke.test.sh: $PASS passed"
