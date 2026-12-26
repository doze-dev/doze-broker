//! One owner per helper: a small helper that was once copied from file to file is defined in one place, and a definition
//! of it anywhere else under `crates/` fails the gate. Each rule names the text of the definition and the one file that
//! may hold it.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// What may be defined only once, and where.
pub(crate) const RULES: [(&str, &str); 10] = [
    // The protocol's numbers and the broker's bounds: a copy that is changed alone goes unnoticed.
    (
        "const TOPIC: i8 = 2",
        "crates/kafka-wire/src/config_resource.rs",
    ),
    (
        "const TOPIC_RESOURCE: i8",
        "crates/kafka-wire/src/config_resource.rs",
    ),
    (
        "const MAX_INFLATED",
        "crates/kafka-broker/src/handlers/produce/check.rs",
    ),
    (
        "const MOST_PER_REQUEST",
        "crates/kafka-broker/src/handlers/fetch/round.rs",
    ),
    // What Kafka says of a denied resource.
    ("const TOPIC_DENIED", "crates/kafka-broker/src/guard.rs"),
    ("const CLUSTER_DENIED", "crates/kafka-broker/src/guard.rs"),
    ("const GROUP_DENIED", "crates/kafka-broker/src/guard.rs"),
    (
        "fn text(s: &str) -> StrBytes",
        "crates/kafka-wire/src/lib.rs",
    ),
    ("fn text(s: &str) -> kafka_wire::StrBytes", ""),
    ("fn skip(why: &str)", "crates/kafka-wire/src/testing.rs"),
];

/// A definition found outside its owner.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Copy {
    pub(crate) path: PathBuf,
    pub(crate) owner: &'static str,
    pub(crate) definition: &'static str,
}

/// Every copy of a ruled definition in `text`, the file at `path` (as written from the repository root).
pub(crate) fn copies_in(path: &Path, text: &str) -> Vec<Copy> {
    let at = path.to_string_lossy().replace('\\', "/");
    let at = at.trim_start_matches("./");
    RULES
        .iter()
        .filter(|(definition, owner)| text.contains(definition) && at != *owner)
        .map(|&(definition, owner)| Copy {
            path: path.to_path_buf(),
            owner,
            definition,
        })
        .collect()
}

/// Collects the copies in every `.rs` file under `dir`, skipping build output and fuzz corpora.
pub(crate) fn collect(dir: &Path, out: &mut Vec<Copy>) -> io::Result<()> {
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
            out.extend(copies_in(&path, &fs::read_to_string(&path)?));
        }
    }
    Ok(())
}

/// Prints each copy; true when there is none.
pub(crate) fn report(copies: &[Copy]) -> bool {
    for c in copies {
        let owner = if c.owner.is_empty() {
            "use kafka_wire::text".to_owned()
        } else {
            format!("use the one in {}", c.owner)
        };
        println!(
            "FAIL  copy        {}  (`{}` has one owner: {owner})",
            c.path.display(),
            c.definition
        );
    }
    copies.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_outside_its_owner_fails_and_the_owner_passes() {
        let copy = "fn text(s: &str) -> StrBytes {\n    StrBytes::from_string(s.to_owned())\n}\n";
        let found = copies_in(Path::new("./crates/kafka-broker/src/x.rs"), copy);
        assert_eq!(found.len(), 1);
        assert!(
            copies_in(
                Path::new("./crates/kafka-wire/src/lib.rs"),
                &format!("pub {copy}")
            )
            .is_empty()
        );
        let skip = "pub(crate) fn skip(why: &str) {}";
        assert_eq!(
            copies_in(Path::new("crates/doze-broker/tests/skip/mod.rs"), skip).len(),
            1
        );
        assert!(copies_in(Path::new("crates/kafka-wire/src/testing.rs"), skip).is_empty());
        let qualified = "fn text(s: &str) -> kafka_wire::StrBytes {";
        assert_eq!(
            copies_in(Path::new("crates/kafka-broker/tests/v.rs"), qualified).len(),
            1
        );
    }
}
