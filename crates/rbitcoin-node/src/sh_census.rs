//! `rbitcoin-node sh-census`: the read-only scripthash census of a datadir.
//!
//! It runs before any node setup: no config file, no log init, no datadir
//! creation, no store lock. The report goes to stdout, progress to stderr.

use rbitcoin_store::sh_census::{sh_census, ShCensusOpts};
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

/// The subcommand word, the first argument after the program name.
pub const SH_CENSUS_CMD: &str = "sh-census";

/// Parsed `sh-census` arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShCensusArgs {
    pub datadir: PathBuf,
    pub datadir_cold: Option<PathBuf>,
    pub min_creates: u32,
    pub count_spends: bool,
    pub walk_unstamped: bool,
    pub large_key_spends: bool,
    pub group_creates: u64,
}

pub fn sh_census_usage() -> String {
    format!(
        "usage: rbitcoin-node {SH_CENSUS_CMD} --datadir PATH [--datadir-cold PATH] \
         [--min-creates N] [--count-spends] [--walk-unstamped] [--large-key-spends [--group-creates N]]\n\
         Reads the scripthash index of PATH/store without opening the store: no lock, \
         no write. Prints key and create counts, keys above --min-creates (default {}), \
         the scripthash file sizes, and with --count-spends the spend edges of \
         input.body. With --walk-unstamped an extent list with no stamped count is \
         counted by walking its pages instead of being reported apart. With \
         --large-key-spends every key above --min-creates gets an upper bound of its \
         spend postings, one input.body pass per group of at most --group-creates \
         creates (default {}, 8 bytes each in memory). Progress goes to stderr.\n",
        rbitcoin_query::DEFAULT_MAX_SH_CREATES,
        rbitcoin_store::sh_census::DEFAULT_GROUP_CREATES,
    )
}

/// Arguments after the subcommand word. `Err` is the message for stderr.
pub fn parse_sh_census_args(args: &[OsString]) -> Result<ShCensusArgs, String> {
    let mut datadir = None;
    let mut datadir_cold = None;
    let mut min_creates = rbitcoin_query::DEFAULT_MAX_SH_CREATES;
    let mut count_spends = false;
    let mut walk_unstamped = false;
    let mut large_key_spends = false;
    let mut group_creates = rbitcoin_store::sh_census::DEFAULT_GROUP_CREATES;
    let mut i = 0;
    while i < args.len() {
        let arg = args[i].to_string_lossy().into_owned();
        let (key, inline) = match arg.split_once('=') {
            Some((k, v)) => (k.to_owned(), Some(v.to_owned())),
            None => (arg.clone(), None),
        };
        let mut value = || -> Result<String, String> {
            if let Some(v) = inline.clone() {
                return Ok(v);
            }
            i += 1;
            args.get(i)
                .map(|v| v.to_string_lossy().into_owned())
                .ok_or(format!("{key} needs a value"))
        };
        match key.as_str() {
            "--datadir" => datadir = Some(PathBuf::from(value()?)),
            "--datadir-cold" => datadir_cold = Some(PathBuf::from(value()?)),
            "--min-creates" => {
                min_creates = value()?
                    .parse()
                    .map_err(|e| format!("--min-creates: {e}"))?;
            }
            "--count-spends" if inline.is_none() => count_spends = true,
            "--walk-unstamped" if inline.is_none() => walk_unstamped = true,
            "--large-key-spends" if inline.is_none() => large_key_spends = true,
            "--group-creates" => {
                group_creates = value()?
                    .parse()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or("--group-creates needs a positive number")?;
            }
            _ => return Err(format!("unknown argument {arg}")),
        }
        i += 1;
    }
    Ok(ShCensusArgs {
        datadir: datadir.ok_or("--datadir is required")?,
        datadir_cold,
        min_creates,
        count_spends,
        walk_unstamped,
        large_key_spends,
        group_creates,
    })
}

/// Run the census. Exit 0 with the report, 2 on bad arguments, 1 when the
/// store cannot be read.
pub fn sh_census_main(args: &[OsString]) -> ExitCode {
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{}", sh_census_usage());
        return ExitCode::SUCCESS;
    }
    let a = match parse_sh_census_args(args) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}\n{}", sh_census_usage());
            return ExitCode::from(2);
        }
    };
    let store = a.datadir.join("store");
    let cold = a.datadir_cold.as_ref().map(|c| c.join("store"));
    if !store.is_dir() {
        eprintln!("error: {} is not a directory", store.display());
        return ExitCode::FAILURE;
    }
    let opts = ShCensusOpts {
        min_creates: a.min_creates,
        count_spends: a.count_spends,
        walk_unstamped: a.walk_unstamped,
        large_key_spends: a.large_key_spends,
        list_large_keys: false,
        group_creates: a.group_creates,
        strict: false,
    };
    let mut progress = |line: &str| eprintln!("{line}");
    match sh_census(&store, cold.as_deref(), opts, &mut progress) {
        Ok(c) => {
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "min_creates {}", a.min_creates);
            if write!(out, "{c}").and_then(|()| out.flush()).is_err() {
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: sh-census: {e}");
            ExitCode::FAILURE
        }
    }
}
