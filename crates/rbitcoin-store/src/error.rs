use rbitcoin_primitives::PackError;
use std::fmt;
use std::io;
use std::path::PathBuf;

#[derive(Debug)]
pub enum StoreError {
    Io {
        path: PathBuf,
        source: io::Error,
    },
    BadMagic,
    BadSchema(u16),
    BadKind {
        expected: u16,
        got: u16,
    },
    NotFound,
    InvalidFk,
    NotDirectory(PathBuf),
    Corrupt(&'static str),
    /// Soft capacity (io_uring SQ in-flight cap) — not data corruption.
    BudgetFull(&'static str),
    /// Cooperative abort (SIGINT / IBD stop) — not data corruption.
    Cancelled(&'static str),
    /// io_uring cannot be opened in this process — not on-disk corruption.
    Unavailable,
    /// Operator layout / open-option error (not on-disk corruption).
    Layout(String),
    /// Published chain prefix moved (reorg) during a confirmed-tx read. Retry.
    Stale(&'static str),
    /// Request refused (DoS cap) — not on-disk corruption.
    Rejected(&'static str),
    /// An earlier write or sync of this file failed. It refuses writes until
    /// the store is reopened — not on-disk corruption.
    NeedsReopen(&'static str),
    /// Unpaged scripthash join over `--max-sh-creates` (DoS cap) — not on-disk corruption.
    ShCreatesCap {
        creates: u32,
        cap: u32,
    },
    /// Scripthash join that expanded more outputs paying the script than
    /// the outputs bound of `--max-sh-creates` (`cap`) (resource cap), not on-disk corruption.
    /// `outputs` is the count when the join stopped, a lower bound.
    ShOutputsCap {
        outputs: u32,
        cap: u32,
    },
    /// Unpaged scripthash join refused before decoding one transaction
    /// paying the script whose outputs, all of them and not only those
    /// paying the script, are more than the outputs bound of
    /// `--max-sh-creates` (`cap`) (resource cap), not on-disk corruption. `outputs` is that transaction's output count.
    ShTxOutputsCap {
        outputs: u32,
        cap: u32,
    },
    /// The chain stats of a script above `--max-sh-creates` are not kept
    /// yet: the script is queued for the background seed, or the queue is
    /// full. The text is [`SH_TOTALS_SEEDING`].
    ShTotalsSeeding,
    /// Class A seqsigwit dropped at/below the prune watermark. Not corruption.
    Pruned {
        height: u32,
    },
    /// More unspent outputs than `--utxos-limit` in a `/utxo` answered from
    /// the spend index. The text is the display of Blockstream electrs'
    /// `TooManyUtxos` (`src/errors.rs`).
    TooManyUtxos {
        utxos: usize,
        limit: u32,
    },
    /// A read above `--max-sh-creates` the spend index cannot answer now.
    ShSpendUnavailable(ShSpendRefusal),
}

/// Why the spend index cannot answer a read above `--max-sh-creates`. The
/// display of each starts with [`SH_SPEND_REFUSAL_PREFIX`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShSpendRefusal {
    /// The script is not tracked yet, or its history is not complete: the
    /// scan or the backfill is still running.
    Building,
    /// The page would read more than the per-page read budget.
    PageBudget,
    /// The view is farther above the index's applied height than the blocks
    /// a read fills in.
    ViewAhead,
}

/// The text of [`StoreError::ShTotalsSeeding`]. Clients match on it, so
/// it stays as it is.
pub const SH_TOTALS_SEEDING: &str = "scripthash totals not yet kept, seeding";

/// Seconds after which a read refused with [`StoreError::ShTotalsSeeding`]
/// is worth asking again: the cadence of [`ShSpendRefusal::Building`].
pub const SH_TOTALS_SEEDING_RETRY_SECS: u32 = 60;

/// The start of every [`ShSpendRefusal`] text.
pub const SH_SPEND_REFUSAL_PREFIX: &str = "scripthash spend index: ";

impl ShSpendRefusal {
    /// The cause after [`SH_SPEND_REFUSAL_PREFIX`].
    pub fn cause(self) -> &'static str {
        match self {
            Self::Building => "building",
            Self::PageBudget => "page read budget exceeded",
            Self::ViewAhead => "view too far ahead",
        }
    }

    /// Seconds after which the same read can succeed; `None` where asking
    /// again gives the same answer.
    pub fn retry_after_secs(self) -> Option<u32> {
        match self {
            Self::Building => Some(60),
            Self::PageBudget => None,
            Self::ViewAhead => Some(10),
        }
    }
}

impl StoreError {
    pub fn io(path: impl Into<PathBuf>, source: io::Error) -> Self {
        StoreError::Io {
            path: path.into(),
            source,
        }
    }

    /// `io` error carried by [`StoreError::Io`], or `other` for a non-IO variant.
    pub fn into_io(self) -> io::Error {
        match self {
            StoreError::Io { source, .. } => source,
            other => io::Error::other(other.to_string()),
        }
    }

    /// The disk failed, or a file waits for a reopen because it did. A chain
    /// write that gets this cannot go on in this process.
    pub fn is_disk_failure(&self) -> bool {
        matches!(self, StoreError::Io { .. } | StoreError::NeedsReopen(_))
    }

    /// Ring in-flight cap — not on-disk corruption. Do not WARN as `corrupt record`.
    pub fn is_io_backpressure(&self) -> bool {
        matches!(self, StoreError::BudgetFull(m) if m.contains("SQ"))
    }

    /// Completion-session failure (not on-disk corruption, not SQ backpressure).
    pub fn is_uring_session_fault(&self) -> bool {
        match self {
            StoreError::Corrupt(m) => Self::is_uring_session_fault_msg(m),
            _ => false,
        }
    }

    pub fn is_uring_session_fault_msg(m: &str) -> bool {
        let s = m.to_ascii_lowercase();
        s.contains("io_uring") && !s.contains("linux-only") && !s.contains("unavailable")
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Io { path, source } => {
                write!(f, "io error at {}: {source}", path.display())
            }
            StoreError::BadMagic => f.write_str("invalid store magic"),
            StoreError::BadSchema(v) => write!(f, "unsupported schema version {v}"),
            StoreError::BadKind { expected, got } => {
                write!(f, "unexpected table kind (expected {expected}, got {got})")
            }
            StoreError::NotFound => f.write_str("record not found"),
            StoreError::InvalidFk => f.write_str("invalid foreign key"),
            StoreError::NotDirectory(p) => {
                write!(f, "store path is not a directory: {}", p.display())
            }
            StoreError::Corrupt(m) => write!(f, "corrupt record: {m}"),
            StoreError::BudgetFull(m) => write!(f, "budget full: {m}"),
            StoreError::Cancelled(m) => write!(f, "cancelled: {m}"),
            StoreError::Unavailable => f.write_str("io_uring unavailable"),
            StoreError::Layout(m) => write!(f, "{m}"),
            StoreError::Stale(m) => write!(f, "{m}"),
            StoreError::Rejected(m) | StoreError::NeedsReopen(m) => f.write_str(m),
            StoreError::ShCreatesCap { creates, cap } => write!(
                f,
                "scripthash join exceeds --max-sh-creates ({creates} creates, cap {cap})"
            ),
            StoreError::ShOutputsCap { outputs, cap } => write!(
                f,
                "scripthash join exceeds --max-sh-creates (at least {outputs} outputs, cap {cap})"
            ),
            StoreError::ShTxOutputsCap { outputs, cap } => write!(
                f,
                "scripthash join exceeds --max-sh-creates (a transaction paying the script has {outputs} outputs, cap {cap})"
            ),
            StoreError::ShTotalsSeeding => f.write_str(SH_TOTALS_SEEDING),
            StoreError::Pruned { height } => write!(f, "pruned data at height {height}"),
            StoreError::TooManyUtxos { limit, .. } => write!(
                f,
                "Too many unspent transaction outputs (>{limit}). Contact support to raise limits."
            ),
            StoreError::ShSpendUnavailable(r) => {
                write!(f, "{SH_SPEND_REFUSAL_PREFIX}{}", r.cause())
            }
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<PackError> for StoreError {
    fn from(e: PackError) -> Self {
        StoreError::Corrupt(e.0)
    }
}
