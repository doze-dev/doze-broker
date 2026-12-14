//! The file-size gate: every `.rs` file stays under a hard line limit; files over a
//! soft limit are listed so they are split by responsibility before they hit it. A split
//! is named for what it holds: a size name (`cases_more.rs`, `table_a.rs`, `console_r4.rs`) fails the
//! gate (`size_names`). A helper with one owner defined anywhere else fails it too (`one_owner`).

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use crate::{one_owner, size_names};

const SOFT: usize = 700;
const HARD: usize = 1000;

/// A file and its length in lines.
#[derive(Debug, PartialEq, Eq)]
struct Sized {
    path: PathBuf,
    lines: usize,
}

pub(crate) fn run(args: Vec<String>) -> ExitCode {
    let Some((soft, hard)) = parse_limits(&args) else {
        eprintln!("xtask lint-size: usage: lint-size [--soft N] [--hard N]");
        return ExitCode::from(2);
    };
    let root = Path::new(".");
    let mut files = Vec::new();
    for dir in ["crates", "xtask"] {
        if let Err(e) = collect(&root.join(dir), &mut files) {
            eprintln!("xtask lint-size: reading {dir}: {e}");
            return ExitCode::FAILURE;
        }
    }
    files.sort_by(|a, b| b.lines.cmp(&a.lines).then_with(|| a.path.cmp(&b.path)));
    let mut named = Vec::new();
    for dir in size_names::ROOTS {
        let dir = root.join(dir);
        if dir.is_dir()
            && let Err(e) = size_names::collect(&dir, &mut named)
        {
            eprintln!("xtask lint-size: reading {}: {e}", dir.display());
            return ExitCode::FAILURE;
        }
    }
    let mut copies = Vec::new();
    if let Err(e) = one_owner::collect(&root.join("crates"), &mut copies) {
        eprintln!("xtask lint-size: reading crates: {e}");
        return ExitCode::FAILURE;
    }
    let sizes = report(&files, soft, hard);
    let owned = one_owner::report(&copies);
    if report_names(&named) && owned && sizes == ExitCode::SUCCESS {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Prints each size-named path; true when there is none.
fn report_names(named: &[PathBuf]) -> bool {
    for path in named {
        println!(
            "FAIL  name        {}  (named for its size or a review round: name it for what it holds)",
            path.display()
        );
    }
    named.is_empty()
}

fn parse_limits(args: &[String]) -> Option<(usize, usize)> {
    let (mut soft, mut hard) = (SOFT, HARD);
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let value = it.next()?.parse().ok()?;
        match flag.as_str() {
            "--soft" => soft = value,
            "--hard" => hard = value,
            _ => return None,
        }
    }
    (soft <= hard).then_some((soft, hard))
}

fn report(files: &[Sized], soft: usize, hard: usize) -> ExitCode {
    let over_hard: Vec<_> = files.iter().filter(|f| f.lines > hard).collect();
    let over_soft: Vec<_> = files
        .iter()
        .filter(|f| f.lines > soft && f.lines <= hard)
        .collect();
    for f in &over_soft {
        println!(
            "warn  {:>4} lines  {}  (over the soft limit of {soft}: split it soon)",
            f.lines,
            f.path.display()
        );
    }
    for f in &over_hard {
        println!(
            "FAIL  {:>4} lines  {}  (over the hard limit of {hard})",
            f.lines,
            f.path.display()
        );
    }
    println!(
        "lint-size: {} files, {} over soft, {} over hard",
        files.len(),
        over_soft.len(),
        over_hard.len()
    );
    if over_hard.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

/// Collects every `.rs` file under `dir`, skipping build output and fuzz corpora.
fn collect(dir: &Path, out: &mut Vec<Sized>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            let skip = matches!(
                path.file_name().and_then(|n| n.to_str()),
                Some("target" | "corpus" | "artifacts")
            );
            if !skip {
                collect(&path, out)?;
            }
        } else if path.extension().is_some_and(|e| e == "rs") {
            let text = fs::read_to_string(&path)?;
            // Generated tables and constants are not split by responsibility.
            if text
                .lines()
                .next()
                .is_some_and(|l| l.contains("@generated"))
            {
                continue;
            }
            out.push(Sized {
                path,
                lines: text.lines().count(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(lines: usize) -> Sized {
        Sized {
            path: PathBuf::from("a.rs"),
            lines,
        }
    }

    #[test]
    fn limits_default_and_override() {
        assert_eq!(parse_limits(&[]), Some((SOFT, HARD)));
        let args = ["--soft", "10", "--hard", "20"].map(String::from);
        assert_eq!(parse_limits(&args), Some((10, 20)));
    }

    #[test]
    fn bad_limits_are_refused() {
        for args in [
            &["--soft"][..],
            &["--soft", "x"],
            &["--nope", "1"],
            &["--soft", "9", "--hard", "3"],
        ] {
            let args: Vec<String> = args.iter().map(ToString::to_string).collect();
            assert_eq!(parse_limits(&args), None, "{args:?}");
        }
    }

    #[test]
    fn only_the_hard_limit_fails() {
        assert_eq!(
            report(&[file(100), file(800)], SOFT, HARD),
            ExitCode::SUCCESS
        );
        assert_eq!(report(&[file(1001)], SOFT, HARD), ExitCode::FAILURE);
        assert_eq!(report(&[file(1000)], SOFT, HARD), ExitCode::SUCCESS);
    }

    #[test]
    fn a_size_name_fails_and_none_passes() {
        assert!(report_names(&[]));
        assert!(!report_names(&[PathBuf::from(
            "web/src/pages/console_r4.tsx"
        )]));
    }
}
