//! Kafka's numbers are named where they are compared: an error code by `ResponseError`, the isolation level by
//! `Isolation`, an ACL's parts by `kafka_auth::authz`'s codes, a schema registry error by `kafka_registry::error::code`.
//! A bare number in a comparison is a second, unchecked copy of the protocol's table; this walks the production code of
//! the crates that compare codes and fails on one. Tests may spell numbers out.

use std::path::{Path, PathBuf};

/// The crates whose production code reads Kafka's answers (each is a dependency of this one).
const CRATES: [&str; 5] = [
    "doze-broker",
    "kafka-broker",
    "kafka-console",
    "kafka-registry",
    "kafka-server",
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        if path.is_dir() {
            if name != "tests" {
                sources(&path, out);
            }
        } else if path.extension().is_some_and(|e| e == "rs") && name != "tests.rs" {
            out.push(path);
        }
    }
}

/// The production part of a source file: everything before its test module.
fn production(text: &str) -> &str {
    text.find("#[cfg(test)]\nmod tests")
        .map_or(text, |at| text.get(..at).unwrap_or(text))
}

/// A bare number other than 0 (success) right after `word`, past spaces: `-1`, `36`, `40403`.
fn bare_number_after(rest: &str) -> bool {
    let rest = rest.trim_start();
    let digits = rest.strip_prefix('-').unwrap_or(rest);
    let n: String = digits.chars().take_while(char::is_ascii_digit).collect();
    !n.is_empty()
        && n.chars().any(|c| c != '0')
        && !digits
            .chars()
            .nth(n.len())
            .is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.')
}

/// What is wrong with one line, if anything.
fn raw_number(line: &str) -> Option<&'static str> {
    let code = line.trim();
    if code.starts_with("//") {
        return None;
    }
    for (field, why) in [
        ("code ==", "an error code compared with a bare number"),
        ("code !=", "an error code compared with a bare number"),
        ("refusal(", "a refusal made from a bare code"),
        (
            "isolation_level ==",
            "an isolation level compared with a bare number",
        ),
        (
            "isolation_level !=",
            "an isolation level compared with a bare number",
        ),
        (
            "resource_type:",
            "an ACL resource type given as a bare number",
        ),
        (
            "pattern_type:",
            "an ACL pattern type given as a bare number",
        ),
        ("permission:", "an ACL permission given as a bare number"),
    ] {
        let mut rest = code;
        while let Some(at) = rest.find(field) {
            rest = rest.get(at + field.len()..).unwrap_or("");
            if bare_number_after(rest) {
                return Some(why);
            }
        }
    }
    if let Some(at) = code.find("matches!(")
        && code.get(at..).is_some_and(|m| {
            m.split_once(',').is_some_and(|(head, tail)| {
                head.contains("code") && tail.split('|').any(bare_number_after)
            })
        })
    {
        return Some("an error code matched against a bare number");
    }
    code.contains("kafka_protocol::")
        .then_some("the protocol crate named outside kafka-wire")
}

/// A `match` on a code whose first arm is a bare number.
fn raw_arm(line: &str, next: &str) -> bool {
    let line = line.trim_end();
    line.trim_start().starts_with("match ")
        && line.ends_with("code {")
        && next
            .trim_start()
            .split([' ', '|'])
            .next()
            .is_some_and(bare_number_after)
}

#[test]
fn kafkas_numbers_are_compared_by_name() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = Vec::new();
    let mut files = Vec::new();
    for c in CRATES {
        sources(&crates.join(c).join("src"), &mut files);
    }
    assert!(
        files.len() > 300,
        "the walk found only {} files",
        files.len()
    );
    for file in &files {
        // A Windows checkout ends lines with CRLF; the test module is found by its LF form.
        let text = std::fs::read_to_string(file).unwrap().replace("\r\n", "\n");
        let lines: Vec<&str> = production(&text).lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let next = lines.get(i + 1).copied().unwrap_or("");
            let why = raw_number(line)
                .or_else(|| raw_arm(line, next).then_some("a match on a code with a bare arm"));
            if let Some(why) = why {
                found.push(format!(
                    "{}:{}: {why}: {}",
                    file.display(),
                    i + 1,
                    line.trim()
                ));
            }
        }
    }
    assert!(
        found.is_empty(),
        "name these numbers:\n{}",
        found.join("\n")
    );
}

#[test]
fn the_walk_catches_each_shape_it_names() {
    for line in [
        "if p.error_code == 87 && compacts {",
        "Err(e) if e.error_code == 40403 => {}",
        "Some(x) if matches!(d.row.code, 10 | 87) => {",
        ".filter(|g| matches!(g.error_code, 0 | 69))",
        "return Err(refusal(-1, Some(\"no answer\")));",
        "let read_committed = req.isolation_level == 1;",
        "resource_type: 2,",
        "use kafka_protocol::messages::ApiKey;",
    ] {
        assert!(raw_number(line).is_some(), "{line}");
    }
    assert!(raw_arm("    match code {", "        36 => with("));
    assert!(raw_arm("    match r.error_code {", "        -1 | 3 => x,"));
    for line in [
        "if p.error_code == 0 {",
        "if p.error_code != 0 && p.offset >= 0 {",
        "if code == E::InvalidRecord.code() {",
        "refusal(code, None)",
        "resource_type: resource::TOPIC,",
        "// a comment may say code == 36",
    ] {
        assert!(raw_number(line).is_none(), "{line}");
    }
    assert!(!raw_arm("    match code {", "        0 => Ok(true),"));
    assert!(!raw_arm("    match n {", "        1 => \"one\","));
}
