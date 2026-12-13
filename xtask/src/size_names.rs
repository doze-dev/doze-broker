//! Files are named for what they hold. A name that says only that a file is a piece of another (`cases_more.rs`,
//! `table_a.rs`, `users/more.rs`) or which review round made it (`console_r4.rs`, `pages/r4/`) is refused: the size
//! limit is there to make a file split by responsibility, and a piece with no name of its own is not that.
//!
//! The rule works on each part of a path (every folder and the file name, cut at its first dot), split into words at
//! `_` and `-`. Refused: a part that is only `more`, `extra`, `extras`, `rest`, `second`, `other`, `others` or `misc`;
//! a last word `more`, `extras`, `rest`, `second`, `other`, `others`, `misc` or `part<n>`; a last word of one letter `a` to `d` after another word (`table_a`); and
//! a word `r<n>` or `r<n><letter>` anywhere (`r4`, `r1b`). Words with digits that name a thing stay legal: `v2`,
//! `pbkdf2`, `kafka_4_4`, `classic_848`.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Where file names are checked: the Rust sources and the console's own sources and specs.
pub(crate) const ROOTS: [&str; 4] = ["crates", "xtask", "web/src", "web/e2e"];

/// Build output, dependencies, generated bundles, recorded data and fuzz seeds: not named by us, or named by what they
/// record or feed in (`authzid-other.bin`).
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

/// Every path under `dir` with a size name, in path order.
pub(crate) fn collect(dir: &Path, out: &mut Vec<PathBuf>) -> io::Result<()> {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)?
        .map(|e| e.map(|e| e.path()))
        .collect::<io::Result<_>>()?;
    entries.sort();
    for path in entries {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if path.is_dir() {
            if SKIP.contains(&name) {
                continue;
            }
            if is_size_name(name) {
                out.push(path);
            } else {
                collect(&path, out)?;
            }
        } else if is_size_name(name) {
            out.push(path);
        }
    }
    Ok(())
}

/// Whether some part of `path` is a size name.
#[cfg(test)]
fn path_is_size_named(path: &Path) -> bool {
    use std::path::Component;
    path.components().any(|c| match c {
        Component::Normal(part) => part.to_str().is_some_and(is_size_name),
        _ => false,
    })
}

/// Whether one file or folder name says only that it is a piece of something, or which review round made it.
pub(crate) fn is_size_name(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).to_ascii_lowercase();
    let words: Vec<&str> = stem.split(['_', '-']).filter(|w| !w.is_empty()).collect();
    let Some(last) = words.last() else {
        return false;
    };
    if matches!(
        *last,
        "more" | "extras" | "rest" | "second" | "other" | "others" | "misc"
    ) || (words.len() == 1 && *last == "extra")
    {
        return true;
    }
    if words.len() > 1 && matches!(*last, "a" | "b" | "c" | "d") {
        return true;
    }
    if words.len() > 1 && numbered(last, "part") {
        return true;
    }
    words.iter().any(|w| review_round(w))
}

/// `part2`, `part10`: the prefix and one or more digits.
fn numbered(word: &str, prefix: &str) -> bool {
    word.strip_prefix(prefix)
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// `r4`, `r12`, `r1b`: `r`, digits, and at most one letter after them.
fn review_round(word: &str) -> bool {
    let Some(rest) = word.strip_prefix('r') else {
        return false;
    };
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let tail = rest.get(digits..).unwrap_or("");
    digits > 0 && tail.len() <= 1 && tail.bytes().all(|b| b.is_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_that_say_only_a_piece_or_a_round_are_refused() {
        for name in [
            "more.rs",
            "extras.rs",
            "extra.ts",
            "rest.rs",
            "second.rs",
            "others.rs",
            "other.rs",
            "misc.rs",
            "recorder_others.rs",
            "helpers-misc.ts",
            "cases_more.rs",
            "live_settings_more.rs",
            "handlers_rest.rs",
            "table_a.rs",
            "table_b.rs",
            "view_part2.rs",
            "codec_second.rs",
            "r4",
            "console_r4.rs",
            "search-r1b.test.ts",
            "r1b-helpers.ts",
            "tests_r12.rs",
            "Cases_More.rs",
        ] {
            assert!(is_size_name(name), "{name} should be refused");
        }
    }

    #[test]
    fn names_of_real_things_with_digits_or_short_words_stay_legal() {
        for name in [
            "v2.rs",
            "pbkdf2.rs",
            "transactions_v2.rs",
            "versions_4_4.rs",
            "kafka_4_4_fields.rs",
            "classic_848.rs",
            "authz_regex_rights_848.rs",
            "round.rs",
            "rr.rs",
            "rsa.rs",
            "r.rs",
            "a.rs",
            "more_partitions.rs",
            "rest_api.rs",
            "partition.rs",
            "part.rs",
            "parts.rs",
            "other-root.pem",
            "tail.rs",
            "admin-helpers.ts",
            "call-box.tsx",
            "data",
            "",
        ] {
            assert!(!is_size_name(name), "{name} should be legal");
        }
    }

    #[test]
    fn a_folder_with_a_size_name_marks_every_path_under_it() {
        assert!(path_is_size_named(Path::new("web/src/pages/r4/bits.tsx")));
        assert!(path_is_size_named(Path::new("src/cli/tests/users/more.rs")));
        assert!(!path_is_size_named(Path::new(
            "src/handlers/fetch/round/old.rs"
        )));
    }

    #[test]
    fn the_walk_reports_a_size_named_folder_once_and_skips_data_and_build_output() {
        let root = std::env::temp_dir().join(format!("xtask-size-names-{}", std::process::id()));
        fs::remove_dir_all(&root).ok();
        for dir in ["r4", "ok", "data", "target"] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        for file in [
            "r4/bits.tsx",
            "r4/more.rs",
            "ok/cases_more.rs",
            "ok/v2.rs",
            "data/table_a.json",
            "target/x_b.rs",
        ] {
            fs::write(root.join(file), "").unwrap();
        }
        let mut out = Vec::new();
        collect(&root, &mut out).unwrap();
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(out, [root.join("ok/cases_more.rs"), root.join("r4")]);
    }
}
