//! Repository tasks. Run as `cargo xtask <task>`.
//!
//! - `fuzz-check`: every parser marked `// fuzz:parser <target>` has that fuzz target.
//! - `lint-size`: no `.rs` file may grow past the hard line limit (files past
//!   the soft limit are listed), no file is named for its size (`size_names`), and a helper with one owner is
//!   defined nowhere else (`one_owner`).
//! - `weight`: release size, package count and idle memory against `xtask/weight-limits.txt`.
//! - `gates`: the pre-push checks, in order; a full pass stamps the tree for `.githooks/pre-push`.
//! - `mac-check`: what only a Mac can check, which CI does not run: the parts the change needs, or `--all`. What passed is
//!   stamped beside the tree (`mac_check.rs`).

mod fuzz_check;
mod gates;
mod lint_size;
mod mac_check;
mod mac_parts;
mod one_owner;
mod size_names;
mod stamp;
mod weight;

use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("lint-size") => lint_size::run(args.collect()),
        Some("fuzz-check") => fuzz_check::run(),
        Some("weight") => weight::run(&args.collect::<Vec<_>>()),
        Some("gates") => gates::run(&args.collect::<Vec<_>>()),
        Some("mac-check") => mac_check::run(&args.collect::<Vec<_>>()),
        Some(other) => usage(&format!("unknown task `{other}`")),
        None => usage("no task given"),
    }
}

fn usage(problem: &str) -> ExitCode {
    eprintln!(
        "xtask: {problem}\n\ntasks:\n  \
         lint-size [--soft N] [--hard N]   file-size and file-name gate\n  \
         fuzz-check                        every marked parser has a fuzz target\n  \
         weight [package ...]              binary size, packages, idle memory against the limits file\n  \
         gates [--quick] [--keep-going]    fmt, clippy, lint-size, fuzz-check, tests\n  \
         mac-check [--all]                 what the change needs checked on a Mac (CI has no macOS job), or every part; stamps the tree"
    );
    ExitCode::from(2)
}
