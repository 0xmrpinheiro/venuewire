//! Runs venuewire's conformance checks.
//!
//! ```sh
//! venuewire-conformance replay [--write CONFORMANCE.md]
//! venuewire-conformance live [--seconds 60] [--summary FILE]
//! ```
//!
//! `replay` prints the matrix of replay checks, and with `--write` writes the
//! whole conformance document. `live` runs the live checks for the given
//! seconds each, all at once, except that a trade check with no trade by then
//! waits for the first, up to 10 minutes from the start. It prints the matrix,
//! and with `--summary` appends it to that file (such as
//! `$GITHUB_STEP_SUMMARY`). Both exit with 1 if a check failed.

use std::collections::HashMap;
use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;
use venuewire_conformance::{live, replay};

const USAGE: &str = "usage: venuewire-conformance replay [--write FILE]\n       venuewire-conformance live [--seconds N] [--summary FILE]";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("replay") => run_replay(&args[1..]).await,
        Some("live") => run_live(&args[1..]).await,
        _ => Err(USAGE.to_string()),
    };
    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(2)
        }
    }
}

/// The `--name value` pairs of the arguments; only `allowed` names.
fn options(args: &[String], allowed: &[&str]) -> Result<HashMap<String, String>, String> {
    let mut found = HashMap::new();
    let mut rest = args.iter();
    while let Some(name) = rest.next() {
        if !allowed.contains(&name.as_str()) {
            return Err(format!(
                "unknown argument {name}
{USAGE}"
            ));
        }
        let value = rest.next().ok_or_else(|| format!("{name} needs a value"))?;
        found.insert(name.clone(), value.clone());
    }
    Ok(found)
}

async fn run_replay(args: &[String]) -> Result<bool, String> {
    let options = options(args, &["--write"])?;
    let matrix = replay::run_all().await;
    println!("{}", matrix.to_markdown(false));
    if let Some(path) = options.get("--write") {
        std::fs::write(path, replay::document(&matrix)).map_err(|e| format!("{path}: {e}"))?;
        println!("wrote {path}");
    }
    Ok(matrix.failures() == 0)
}

async fn run_live(args: &[String]) -> Result<bool, String> {
    let options = options(args, &["--seconds", "--summary"])?;
    let seconds: u64 = match options.get("--seconds") {
        Some(s) => s.parse().map_err(|e| format!("--seconds {s}: {e}"))?,
        None => 60,
    };
    let matrix = live::run_all(Duration::from_secs(seconds)).await;
    let table = matrix.to_markdown(true);
    println!("{table}");
    if let Some(path) = options.get("--summary") {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("{path}: {e}"))?;
        writeln!(file, "## Live checks\n\n{table}").map_err(|e| format!("{path}: {e}"))?;
    }
    let blocked = matrix.blocked();
    if blocked > 0 {
        let message = format!("{blocked} live checks could not reach their site from here");
        if std::env::var_os("GITHUB_ACTIONS").is_some() {
            println!("::warning::{message}");
        } else {
            eprintln!("warning: {message}");
        }
    }
    Ok(matrix.failures() == 0)
}
