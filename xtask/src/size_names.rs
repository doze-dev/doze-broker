//! Files are named for what they hold. A name that says only that a file is another file's overflow (`more`, `misc`,
//! `foo_rest`, `table_a`, `foo_part2`, `foo_r3`) is refused: the size limit is there to make a file split by
//! responsibility, and a piece with no name of its own is not that.
//!
//! The rule is the one the other doze repositories use (doze-dev/doze `xtask/src/lint_size.rs`), word for word:
//! [`size_named`] judges one file. This repository applies it to the console's sources and specs too (`web/src`,
//! `web/e2e`), and skips folders whose files are named by what they record or feed in, or are generated.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Where file names are checked: the Rust sources and the console's own sources and specs.
pub(crate) const ROOTS: [&str; 4] = ["crates", "xtask", "web/src", "web/e2e"];

/// Build output, dependencies, generated bundles and types, recorded data and fuzz seeds: not named by us, or named
/// by what they record or feed in (`authzid-other.bin`).
const SKIP: [&str; 8] = [
    "target",
    "node_modules",
    "web-dist",
    "corpus",
    "seeds",
    "artifacts",
    "data",
    "types",
];

/// Every file under `dir` with a size name, in path order.
pub(crate) fn collect(dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<_>>()?;
    entries.sort();
    for path in entries {
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !SKIP.contains(&name) {
                collect(&path, out)?;
            }
        } else if size_named(&path) {
            out.push(path);
        }
    }
    Ok(())
}

/// Whether a file's name says only that it is the overflow of another file: `more`, `extras`, `other`, `misc`, or a
/// stem ending in one of them or in `_rest`, `_second`, `_a`, `_b`, `_part<n>` or `_r<n>` (a review round), or
/// `part<n>` or `r<n>` alone. A `mod.rs` is judged by its folder's name. Names of real things (`v2`, `parts`, `rest`
/// for a REST protocol, `rest_api`, `others`) pass.
pub(crate) fn size_named(path: &Path) -> bool {
    let stem = path.file_stem().and_then(|s| s.to_str());
    let name = if stem == Some("mod") {
        path.parent()
            .and_then(Path::file_name)
            .and_then(|s| s.to_str())
    } else {
        stem
    };
    let Some(name) = name else {
        return false;
    };
    let numbered = |s: &str, prefix: &str| {
        s.strip_prefix(prefix)
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    };
    let last = name.rsplit('_').next().unwrap_or(name);
    let suffixed = last.len() < name.len();
    matches!(last, "more" | "extras" | "other" | "misc")
        || (suffixed && matches!(last, "rest" | "second" | "a" | "b"))
        || numbered(last, "part")
        || numbered(last, "r")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_named_for_its_size_fails() {
        for path in [
            "src/more.rs",
            "src/extras.rs",
            "src/registry_tests_more.rs",
            "tests/legacy_more.rs",
            "src/user_extras.rs",
            "src/ui/other.rs",
            "src/docker/misc.rs",
            "src/net_misc.rs",
            "src/cli_rest.rs",
            "src/errors/table_a.rs",
            "src/errors/table_b.rs",
            "src/codec_part2.rs",
            "src/part1.rs",
            "src/parse_second.rs",
            "tests/console_r4.rs",
            "src/r12.rs",
            "src/more/mod.rs",
            "src/table_b/mod.rs",
        ] {
            assert!(size_named(Path::new(path)), "{path}");
        }
    }

    #[test]
    fn a_file_named_for_its_concept_passes() {
        for path in [
            "src/v2.rs",
            "src/a.rs",
            "src/b.rs",
            "src/parts.rs",
            "src/part.rs",
            "src/second.rs",
            "src/rest.rs",
            "src/rest_api.rs",
            "src/library/others.rs",
            "src/miscount.rs",
            "src/restore.rs",
            "src/more_than.rs",
            "src/r2d2.rs",
            "src/r.rs",
            "src/mac_first.rs",
            "src/ipv4.rs",
            "src/schema_ab.rs",
            "src/part_two/mod.rs",
            "src/mod.rs",
        ] {
            assert!(!size_named(Path::new(path)), "{path}");
        }
    }

    #[test]
    fn the_walk_reports_size_named_files_and_skips_data_and_build_output() {
        let root = std::env::temp_dir().join(format!("xtask-size-names-{}", std::process::id()));
        fs::remove_dir_all(&root).ok();
        for dir in ["ok", "more", "data", "target"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        for file in [
            "more/mod.rs",
            "ok/cases_more.rs",
            "ok/v2.rs",
            "ok/r4.tsx",
            "data/table_a.json",
            "target/x_b.rs",
        ] {
            fs::write(root.join(file), "").unwrap();
        }
        let mut out = Vec::new();
        collect(&root, &mut out).unwrap();
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(
            out,
            [
                root.join("more/mod.rs"),
                root.join("ok/cases_more.rs"),
                root.join("ok/r4.tsx")
            ]
        );
    }
}
