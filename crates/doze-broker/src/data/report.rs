//! What `doze-broker data` prints: the data directory by kind, then each topic largest first, then why each holds what it
//! holds. With the broker running, only what the files say.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

use anyhow::Result;
use kafka_broker::DataUsage;
use kafka_broker::amounts::bytes;
use kafka_storage::fs::{Fs, RealFs};
use kafka_storage::usage::walk_data_dir;

use super::{count, counted};

/// Columns, each right-aligned (`true`) or left-aligned, padded to its widest cell.
fn table(out: &mut dyn Write, head: &[(&str, bool)], rows: &[Vec<String>]) -> Result<()> {
    let mut widths: Vec<usize> = head.iter().map(|(h, _)| h.len()).collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let line = |cells: Vec<&str>| {
        let parts: Vec<String> = cells
            .iter()
            .zip(&widths)
            .zip(head)
            .map(|((c, w), (_, right))| {
                if *right {
                    format!("{c:>w$}")
                } else {
                    format!("{c:<w$}")
                }
            })
            .collect();
        parts.join("  ").trim_end().to_owned()
    };
    writeln!(out, "{}", line(head.iter().map(|(h, _)| *h).collect()))?;
    for row in rows {
        writeln!(out, "{}", line(row.iter().map(String::as_str).collect()))?;
    }
    Ok(())
}

fn share(part: u64, whole: u64) -> String {
    if whole == 0 {
        return "-".to_owned();
    }
    let tenths = u128::from(part) * 1000 / u128::from(whole);
    format!("{}.{}%", tenths / 10, tenths % 10)
}

fn volume(dir: &Path) -> String {
    match RealFs.space(dir) {
        Ok(Some(s)) => format!(
            "the volume has {} free of {}",
            bytes(s.free),
            bytes(s.total)
        ),
        _ => "the volume's room is not known here".to_owned(),
    }
}

/// The two lines every report starts with: where, and how much of the volume.
fn head(out: &mut dyn Write, dir: &Path, total: u64) -> Result<()> {
    writeln!(out, "Data directory  {}", dir.display())?;
    writeln!(out, "On disk         {} ({})", bytes(total), volume(dir))?;
    writeln!(out)?;
    Ok(())
}

fn kinds_table(out: &mut dyn Write, kinds: &[Vec<String>]) -> Result<()> {
    table(
        out,
        &[("KIND", false), ("SIZE", true), ("WHAT", false)],
        kinds,
    )
}

/// With the broker stopped: everything the broker knows.
pub(super) fn stopped(u: &DataUsage, subjects: Option<usize>, out: &mut dyn Write) -> Result<()> {
    head(out, &u.data_dir, u.total())?;
    kinds_table(out, &stopped_kinds(u, subjects))?;
    if u.topics.is_empty() {
        writeln!(out, "\nNo topics.")?;
        return Ok(());
    }
    writeln!(out)?;
    let rows: Vec<Vec<String>> = u
        .topics
        .iter()
        .map(|t| {
            let unbounded = if t.keeps.unbounded() { "UNBOUNDED" } else { "" };
            vec![
                t.name.clone(),
                bytes(t.bytes),
                share(t.bytes, u.total()),
                t.partitions.to_string(),
                t.segments.to_string(),
                unbounded.to_owned(),
            ]
        })
        .collect();
    let head = [
        ("TOPIC", false),
        ("SIZE", true),
        ("SHARE", true),
        ("PARTITIONS", true),
        ("SEGMENTS", true),
        ("", false),
    ];
    table(out, &head, &rows)?;
    why(u, out)
}

/// Each kind of thing in the directory, as the broker knows it.
fn stopped_kinds(u: &DataUsage, subjects: Option<usize>) -> Vec<Vec<String>> {
    let partitions: i64 = u.topics.iter().map(|t| i64::from(t.partitions)).sum();
    let mut held = format!(
        "committed offsets of {}, {}, ACLs, users",
        count(u.groups, "group"),
        count(u.transactional_ids, "transactional id")
    );
    if let Some(n) = subjects {
        held.push_str(&format!(", {}", count(n, "schema subject")));
    }
    let mut kinds = vec![
        vec![
            "Topics".to_owned(),
            bytes(u.topics_bytes()),
            format!(
                "{}, {}",
                count(u.topics.len(), "topic"),
                count(partitions, "partition")
            ),
        ],
        vec!["Metadata store".to_owned(), bytes(u.meta_bytes), held],
    ];
    if !u.strays.is_empty() {
        let names: Vec<&str> = u.strays.iter().map(|s| s.name.as_str()).collect();
        kinds.push(vec![
            "Belonging to no topic".to_owned(),
            bytes(u.stray_bytes()),
            names.join(", "),
        ]);
    }
    kinds.push(vec![
        "Other files".to_owned(),
        bytes(u.other_bytes),
        count(u.other_files, "file"),
    ]);
    kinds
}

/// Why each topic holds what it holds, and the way to give it back.
fn why(u: &DataUsage, out: &mut dyn Write) -> Result<()> {
    writeln!(out, "\nWhy each holds what it holds:")?;
    let now = kafka_wire::ids::TimestampMs::now().get();
    let width = u
        .topics
        .iter()
        .map(|t| t.name.chars().count())
        .max()
        .unwrap_or(0);
    for t in &u.topics {
        let why = t.keeps.why(t.next_drop_ms.map(|d| d - now));
        writeln!(out, "  {:<width$}  {why}", t.name)?;
    }
    writeln!(
        out,
        "\nJudged with the broker's default flags: a broker started with --retention-ms or --retention-bytes bounds the topics that set no retention of their own.\nTo give space back (broker stopped): doze-broker data empty --topic NAME, data empty --all-topics, data erase --everything."
    )?;
    Ok(())
}

/// Why only the files are read: a broker holds the metadata store.
pub(super) const RUNNING: &str = "doze-broker is running on this data directory, so this is what its files say. What each topic keeps and why, and emptying or erasing, are on the console's Data page (/data).";
/// The same, where the earlier Go version's metadata waits to be taken over.
pub(super) const FROM_GO: &str = "This directory was written by the earlier Go version of this broker (meta.db), so this is what its files say. doze takes the data over when it next starts this broker.";
/// The same, where there is no metadata store.
pub(super) const NO_METADATA: &str = "There is no metadata database (meta.redb) in this directory, so this is what its files say. If it holds topics, the next start makes them again from their directories.";

/// The files alone, after a `lead` that says why: nothing opened for writing, the metadata store not opened at all.
pub(super) fn files(dir: &Path, lead: &str, out: &mut dyn Write) -> Result<()> {
    let walked = walk_data_dir(&RealFs, dir)?;
    // Each topic its name says: (bytes, partitions, segments), largest first.
    let mut topics: BTreeMap<&str, (u64, i32, usize)> = BTreeMap::new();
    for p in &walked.partitions {
        let t = topics.entry(p.topic.as_str()).or_default();
        t.0 += p.bytes;
        t.1 += 1;
        t.2 += p.segments;
    }
    let mut by_size: Vec<(&str, (u64, i32, usize))> = topics.into_iter().collect();
    by_size.sort_by(|a, b| b.1.0.cmp(&a.1.0).then(a.0.cmp(b.0)));
    let total = walked.total();
    writeln!(out, "{lead}\n")?;
    head(out, dir, total)?;
    let partition_bytes: u64 = walked.partitions.iter().map(|p| p.bytes).sum();
    kinds_table(
        out,
        &[
            vec![
                "Partitions".to_owned(),
                bytes(partition_bytes),
                format!(
                    "{} of {}",
                    counted(walked.partitions.len(), "directory", "directories"),
                    count(by_size.len(), "topic")
                ),
            ],
            vec![
                "Metadata store".to_owned(),
                bytes(walked.meta_bytes),
                "meta.redb".to_owned(),
            ],
            vec![
                "Other files".to_owned(),
                bytes(walked.other_bytes),
                count(walked.other_files, "file"),
            ],
        ],
    )?;
    if by_size.is_empty() {
        writeln!(out, "\nNo topics.")?;
        return Ok(());
    }
    let rows: Vec<Vec<String>> = by_size
        .iter()
        .map(|(name, (size, parts, segs))| {
            let cells = [
                bytes(*size),
                share(*size, total),
                parts.to_string(),
                segs.to_string(),
            ];
            std::iter::once((*name).to_owned()).chain(cells).collect()
        })
        .collect();
    writeln!(out)?;
    let head = [
        ("TOPIC", false),
        ("SIZE", true),
        ("SHARE", true),
        ("PARTITIONS", true),
        ("SEGMENTS", true),
    ];
    table(out, &head, &rows)
}
