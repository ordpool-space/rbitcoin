#!/usr/bin/env bash
# Native OS smoke for ci.yml windows / macos (and local). Store tests that
# hit OS-specific IO / RAM / mmap probes, a few-block query confirm (IOCP /
# pool vs uring), Darwin's RPC / Esplora unix socket binds, plus
# rbitcoin-node --smoke. Not a packaged snapshot.
#
# CI_OS_SMOKE_BUILD_JSON names the output of a workspace
# `cargo test --no-run --message-format=json`. The smoke then runs those
# binaries: `cargo test -p` picks other features and compiles them again.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# Substring filters (one cargo test each — libtest ANDs extra args).
# Keep this list the platform-diff surface, not the whole store suite.
STORE_PLATFORM_FILTERS=(
  file::advise_tests
  sorted_run::workers_for_free_ram
  sorted_run::mem_available
  sorted_run::cgroup_
  sorted_run::darwin_vm
  io_backend::
  bulk_io::unset_io_env_opens_a_session
  uring_session::pool_
  fuse8_filter::no_false_negatives_and_roundtrip
  segmented_head::insert_roll_seal_lookup_roundtrip
  bdz::compact_packed_fd_is_bdz3_and_matches_ram
  pread_file_exact_reports_the_pread_errno
)
# Query confirm: TableFile + Class C write-behind on the native completion
# session (IOCP / pool). Not the full query suite. Windows and Darwin run
# the same confirm + seal-roll surface (mmap fuse + a few blocks).
QUERY_PLATFORM_FILTERS=(
  chain_view_pin_asof_reorg
  sh_history_caps
)
# create.loc SSE2 / NEON vs the scalar golden. Linux CI is x86_64 and runs the
# full workspace suite, so this is appended per-platform below: the Windows
# smoke is the SSE2 pin, the Darwin smoke the aarch64 NEON pin.
PRIMITIVES_PLATFORM_FILTERS=()
# Unix socket binds under TMPDIR. Darwin's default TMPDIR leaves the
# 104-byte sun_path little room, and Linux CI's tmpfs TMPDIR is short.
RPC_PLATFORM_FILTERS=()
ESPLORA_PLATFORM_FILTERS=()
NET_PLATFORM_FILTERS=()
# Windows OVERLAPPED + concurrent grow can `pread short` and abort the
# process (STATUS_STACK_BUFFER_OVERRUN). Same-thread fuse roundtrip, seal
# roll, and query confirm still run. CI_OS_SMOKE_UNAME overrides uname
# for the self-test.
STORE_PLATFORM_SKIPS=()
case "${CI_OS_SMOKE_UNAME:-$(uname -s)}" in
  MINGW* | MSYS* | CYGWIN* | Windows_NT*)
    STORE_PLATFORM_SKIPS+=(concurrent_readers_during_append_and_grow)
    # `mod io_session_iocp` is #[cfg(windows)] — the tests do not exist elsewhere.
    STORE_PLATFORM_FILTERS+=(io_session_iocp)
    # A sealed `tx.head` lookup through the session (#2824).
    STORE_PLATFORM_FILTERS+=(tx_head_mphf::index_batch_held_session_submits_g_pages)
    # Linux and Windows only: Darwin opens no session by default.
    STORE_PLATFORM_FILTERS+=(uring_session::default_kind_follows_os)
    PRIMITIVES_PLATFORM_FILTERS+=(loc_simd::)
    # `tests/listen.rs` is its own tiny binary (SO_EXCLUSIVEADDRUSE on Windows).
    NET_PLATFORM_FILTERS+=(reuseaddr_specific_bind_cannot_take_a_wildcard_listen_port)
    ;;
  Darwin*)
    PRIMITIVES_PLATFORM_FILTERS+=(loc_simd::)
    RPC_PLATFORM_FILTERS+=(unix_socket)
    ESPLORA_PLATFORM_FILTERS+=(unix)
    ;;
esac

if [[ "${CI_OS_SMOKE_DRY_RUN:-}" == "1" ]]; then
  echo "smoke=store-platform+query-confirm+node-smoke"
  echo "filters=${STORE_PLATFORM_FILTERS[*]}"
  echo "query=${QUERY_PLATFORM_FILTERS[*]}"
  echo "primitives=${PRIMITIVES_PLATFORM_FILTERS[*]:-}"
  echo "rpc=${RPC_PLATFORM_FILTERS[*]:-}"
  echo "esplora=${ESPLORA_PLATFORM_FILTERS[*]:-}"
  echo "net=${NET_PLATFORM_FILTERS[*]:-}"
  echo "skip=${STORE_PLATFORM_SKIPS[*]:-}"
  exit 0
fi

# Print the path of one built executable, then its crate directory.
built_exe() {
  python3 -I - "$CI_OS_SMOKE_BUILD_JSON" "$@" <<'PY'
import json, os, sys

path, pkg, kind, name = sys.argv[1:]
found = None
with open(path, encoding="utf-8") as build:
    for line in build:
        if not line.startswith("{"):
            continue
        m = json.loads(line)
        if m.get("reason") != "compiler-artifact" or not m.get("executable"):
            continue
        crate = os.path.dirname(m["manifest_path"])
        target = m["target"]
        if os.path.basename(crate) == pkg and target["name"] == name and kind in target["kind"]:
            found = (m["executable"], crate)
if found is None:
    sys.exit(f"ci-os-smoke: no {pkg} {kind} {name} in {path}")
print("\n".join(found))
PY
}

# Run one test binary with libtest arguments, in its crate directory as
# cargo does.
run_test_bin() {
  local pkg="$1" bin="$2"
  shift 2
  if [[ -z "${CI_OS_SMOKE_BUILD_JSON:-}" ]]; then
    cargo test -p "$pkg" --test "$bin" -- "$@"
    return
  fi
  local built
  built="$(built_exe "$pkg" test "$bin")" || return 1
  (cd "${built#*$'\n'}" && "${built%%$'\n'*}" "$@")
}

# A filter that matches nothing is a stale filter, not a pass: libtest reports
# "running 0 tests" and exits 0, so the gate would silently shrink on a rename.
# List each crate binary once, verify every filter matches, then run libtest
# once with all filters OR'd together (positional args are OR'd by libtest).
run_filtered_bin() {
  local pkg="$1" bin="$2"
  shift 2
  local filters=()
  local skips=()
  local in_skips=0
  local arg
  for arg in "$@"; do
    if [[ "$arg" == "--" ]]; then
      in_skips=1
    elif [[ "$in_skips" -eq 1 ]]; then
      skips+=(--skip "$arg")
    else
      filters+=("$arg")
    fi
  done
  if [[ "${#filters[@]}" -eq 0 ]]; then
    return 0
  fi
  local listed
  if ! listed="$(run_test_bin "$pkg" "$bin" --list)"; then
    echo "ci-os-smoke: failed to list tests in $pkg --test $bin" >&2
    exit 1
  fi
  # No here-string on the list: Git Bash on Windows hangs on one a little over
  # 65535 bytes long.
  local tests_only
  tests_only="$(printf '%s\n' "$listed" | grep ': test$' || true)"
  local f
  for f in "${filters[@]}"; do
    if [[ "$tests_only" != *"$f"* ]]; then
      echo "ci-os-smoke: stale filter '$f' matches no test in $pkg --test $bin" >&2
      exit 1
    fi
  done
  echo "ci-os-smoke: $pkg --test $bin"
  run_test_bin "$pkg" "$bin" "${filters[@]}" ${skips[@]+"${skips[@]}"}
}

run_filtered_bin rbitcoin-store suite "${STORE_PLATFORM_FILTERS[@]}" -- ${STORE_PLATFORM_SKIPS[@]+"${STORE_PLATFORM_SKIPS[@]}"}
run_filtered_bin rbitcoin-query suite "${QUERY_PLATFORM_FILTERS[@]}"
run_filtered_bin rbitcoin-primitives suite ${PRIMITIVES_PLATFORM_FILTERS[@]+"${PRIMITIVES_PLATFORM_FILTERS[@]}"}
run_filtered_bin rbitcoin-rpc suite ${RPC_PLATFORM_FILTERS[@]+"${RPC_PLATFORM_FILTERS[@]}"}
run_filtered_bin rbitcoin-esplora suite ${ESPLORA_PLATFORM_FILTERS[@]+"${ESPLORA_PLATFORM_FILTERS[@]}"}
run_filtered_bin rbitcoin-net listen ${NET_PLATFORM_FILTERS[@]+"${NET_PLATFORM_FILTERS[@]}"}

if [[ -n "${CI_OS_SMOKE_BUILD_JSON:-}" ]]; then
  node="$(built_exe rbitcoin-node bin rbitcoin-node)"
  node="${node%%$'\n'*}"
else
  cargo build -p rbitcoin-node -p rbitcoin-cli
  node="${CARGO_TARGET_DIR:-target}/debug/rbitcoin-node"
  if [[ -f "${node}.exe" ]]; then
    node="${node}.exe"
  fi
fi
if [[ ! -f "$node" ]]; then
  echo "ci-os-smoke: missing $node" >&2
  exit 1
fi

datadir="$(mktemp -d "${TMPDIR:-/tmp}/rbitcoin-os-smoke.XXXXXX")"
cleanup() { rm -rf "$datadir"; }
trap cleanup EXIT

"$node" --smoke --network regtest --datadir "$datadir" \
  --no-seeds --log-level error

body="$datadir/store/scripthash.body"
if [[ -d "$body" ]]; then
  test -f "$body/00"
  test -f "$datadir/store/scripthash.ovf/body"
else
  test -f "$body"
fi
