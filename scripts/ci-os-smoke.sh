#!/usr/bin/env bash
# Native OS smoke for ci.yml windows / macos (and local). Store tests that
# hit OS-specific IO / RAM / mmap probes, a few-block query confirm (IOCP /
# pool vs uring), Darwin's RPC / Esplora unix socket binds, plus
# rbitcoin-node --smoke. Not a packaged snapshot.
#
# CI_OS_SMOKE_BUILD_JSON names the output of a workspace
# `cargo test --no-run --message-format=json`. The smoke then runs those
# binaries directly. Without it, the script builds the platform targets once
# (or `--workspace` to reuse a warm `cargo test --workspace` build) into a
# temporary JSON file and runs the same direct execution path. Requires
# Python 3 (`python3` or `python`) to parse Cargo's build JSON.
set -euo pipefail

WORKSPACE_BUILD=0
WORKSPACE_EXTRA=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --workspace)
      WORKSPACE_BUILD=1
      shift
      ;;
    --)
      shift
      WORKSPACE_EXTRA=("$@")
      break
      ;;
    *)
      echo "usage: $0 [--workspace [-- <cargo-test-args>...]]" >&2
      exit 2
      ;;
  esac
done

if [[ "${#WORKSPACE_EXTRA[@]}" -gt 0 && "$WORKSPACE_BUILD" -ne 1 ]]; then
  echo "ci-os-smoke: extra cargo args after -- require --workspace" >&2
  exit 2
fi

if [[ "$WORKSPACE_BUILD" -eq 1 && -n "${CI_OS_SMOKE_BUILD_JSON:-}" ]]; then
  echo "ci-os-smoke: --workspace cannot be combined with CI_OS_SMOKE_BUILD_JSON" >&2
  exit 2
fi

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
IS_WINDOWS=0
case "${CI_OS_SMOKE_UNAME:-$(uname -s)}" in
  MINGW* | MSYS* | CYGWIN* | Windows_NT*)
    IS_WINDOWS=1
    STORE_PLATFORM_SKIPS+=(concurrent_readers_during_append_and_grow)
    # `mod io_session_iocp` is #[cfg(windows)] — the tests do not exist elsewhere.
    STORE_PLATFORM_FILTERS+=(io_session_iocp)
    STORE_PLATFORM_FILTERS+=(read_count::an_iocp_read_counts_once_also_without_the_port)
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

pick_python() {
  local cand
  for cand in python3 python; do
    if command -v "$cand" >/dev/null 2>&1 && "$cand" -I -c 'import json' >/dev/null 2>&1; then
      printf '%s\n' "$cand"
      return 0
    fi
  done
  echo "ci-os-smoke: python3 (or python) with json module is required" >&2
  return 1
}

PYTHON_BIN="$(pick_python)"

BUILD_JSON="${CI_OS_SMOKE_BUILD_JSON:-}"
TMP_BUILD_JSON=""
datadir=""
cleanup() {
  if [[ -n "$datadir" ]]; then
    rm -rf "$datadir"
  fi
  if [[ -n "$TMP_BUILD_JSON" ]]; then
    rm -f "$TMP_BUILD_JSON"
  fi
}
trap cleanup EXIT

if [[ -z "$BUILD_JSON" ]]; then
  TMP_BUILD_JSON="$(mktemp "${TMPDIR:-/tmp}/rbitcoin-os-smoke-build.XXXXXX")"
  BUILD_JSON="$TMP_BUILD_JSON"
  if [[ "$WORKSPACE_BUILD" -eq 1 ]]; then
    cargo test --workspace --exclude rbitcoin-bench \
      ${WORKSPACE_EXTRA[@]+"${WORKSPACE_EXTRA[@]}"} --no-run \
      --message-format=json-render-diagnostics >"$BUILD_JSON"
  else
    suite_pkgs=(rbitcoin-store rbitcoin-query)
    if [[ "${#PRIMITIVES_PLATFORM_FILTERS[@]}" -gt 0 ]]; then
      suite_pkgs+=(rbitcoin-primitives)
    fi
    if [[ "${#RPC_PLATFORM_FILTERS[@]}" -gt 0 ]]; then
      suite_pkgs+=(rbitcoin-rpc)
    fi
    if [[ "${#ESPLORA_PLATFORM_FILTERS[@]}" -gt 0 ]]; then
      suite_pkgs+=(rbitcoin-esplora)
    fi
    suite_args=()
    for pkg in "${suite_pkgs[@]}"; do
      suite_args+=(-p "$pkg")
    done
    cargo test --no-run --message-format=json-render-diagnostics \
      "${suite_args[@]}" --test suite >"$BUILD_JSON"
    if [[ "${#NET_PLATFORM_FILTERS[@]}" -gt 0 ]]; then
      cargo test --no-run --message-format=json-render-diagnostics \
        -p rbitcoin-net --test listen >>"$BUILD_JSON"
    fi
    cargo build -p rbitcoin-node -p rbitcoin-cli \
      --message-format=json-render-diagnostics >>"$BUILD_JSON"
  fi
elif [[ ! -f "$BUILD_JSON" ]]; then
  echo "ci-os-smoke: missing $BUILD_JSON" >&2
  exit 1
fi

# Print the path of one built executable, then its crate directory (LF-only).
# Reads BUILD_JSON via stdin in UTF-8 bytes so Git Bash MSYS paths and non-ASCII
# diagnostics work with native Windows Python under `python -I`.
# Only normalize backslashes on Windows so literal backslashes in POSIX paths survive.
built_exe() {
  "$PYTHON_BIN" -I -c '
import json, os, sys

path, is_win, pkg, kind, name = sys.argv[1:]
found = None
for raw in sys.stdin.buffer:
    if not raw.startswith(b"{"):
        continue
    m = json.loads(raw)
    if m.get("reason") != "compiler-artifact" or not m.get("executable"):
        continue
    manifest = m["manifest_path"]
    exe = m["executable"]
    if is_win == "1":
        manifest = manifest.replace("\\", "/")
        exe = exe.replace("\\", "/")
        crate = manifest.rsplit("/", 1)[0]
        crate_name = crate.rsplit("/", 1)[-1]
    else:
        crate = os.path.dirname(manifest)
        crate_name = os.path.basename(crate)
    target = m["target"]
    if crate_name == pkg and target["name"] == name and kind in target["kind"]:
        found = (exe, crate)
if found is None:
    sys.exit(f"ci-os-smoke: no {pkg} {kind} {name} in {path}")
sys.stdout.buffer.write(("\n".join(found) + "\n").encode("utf-8"))
' "$BUILD_JSON" "$IS_WINDOWS" "$@" <"$BUILD_JSON"
}

# Run one test binary with libtest arguments, in its crate directory as
# cargo does.
run_test_bin() {
  local pkg="$1" bin="$2"
  shift 2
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

node="$(built_exe rbitcoin-node bin rbitcoin-node)"
node="${node%%$'\n'*}"
if [[ ! -f "$node" ]]; then
  echo "ci-os-smoke: missing $node" >&2
  exit 1
fi

datadir="$(mktemp -d "${TMPDIR:-/tmp}/rbitcoin-os-smoke.XXXXXX")"

"$node" --smoke --network regtest --datadir "$datadir" \
  --no-seeds --log-level error

body="$datadir/store/scripthash.body"
if [[ -d "$body" ]]; then
  test -f "$body/00"
  test -f "$datadir/store/scripthash.ovf/body"
else
  test -f "$body"
fi
