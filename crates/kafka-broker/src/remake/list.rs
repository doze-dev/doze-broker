//! The list of topics that were made again, kept until someone has seen to them.
//!
//! A topic made again keeps every record, which its owner has to know until they have said what it is to keep. And one that
//! could not be made is tried again at each start. Both are in a file, [`FILE`], a line for each topic:
//! `made orders 1,3` (partitions 1 and 3 had no folder) or `waits a_b`. A topic leaves it when its retention is set or it is
//! deleted; removing the file says that all of it has been read.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

use kafka_storage::fs::{Fs, read_file, write_durably};
use kafka_wire::ids::TopicName;

/// Its name in the data directory.
pub(crate) const FILE: &str = "topics-made-again";

/// One topic of the list.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Line {
    /// It is not a topic yet.
    pub(super) waits: bool,
    /// The partitions that had no folder.
    pub(super) missing: BTreeSet<i32>,
}

/// The list, by topic.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct List(pub(super) BTreeMap<TopicName, Line>);

impl List {
    /// The list in `data`; empty when there is none. A line that cannot be read is left out.
    pub(super) fn read<F: Fs>(fs: &F, data: &Path) -> io::Result<Self> {
        let raw = read_file(fs, &data.join(FILE))?.unwrap_or_default();
        let text = String::from_utf8_lossy(&raw);
        Ok(Self(text.lines().filter_map(line).collect()))
    }

    /// Makes this the list on disk; an empty one is no file.
    pub(super) fn write<F: Fs>(&self, fs: &F, data: &Path) -> io::Result<()> {
        let path = data.join(FILE);
        if self.0.is_empty() {
            return match fs.remove_file(&path)? {
                true => fs.sync_dir(data),
                false => Ok(()),
            };
        }
        let mut text = String::new();
        for (name, l) in &self.0 {
            let missing: Vec<String> = l.missing.iter().map(ToString::to_string).collect();
            let word = if l.waits { "waits" } else { "made" };
            let line = format!("{word} {name} {}", missing.join(","));
            text.push_str(line.trim_end());
            text.push('\n');
        }
        write_durably(fs, &path, text.as_bytes())
    }
}

fn line(text: &str) -> Option<(TopicName, Line)> {
    let mut words = text.split_whitespace();
    let waits = match words.next()? {
        "waits" => true,
        "made" => false,
        _ => return None,
    };
    let name = TopicName::parse(words.next()?).ok()?;
    let missing = words.next().unwrap_or_default().split(',');
    let missing = missing.filter_map(|n| n.parse().ok()).collect();
    Some((name, Line { waits, missing }))
}

#[cfg(test)]
mod tests {
    use kafka_storage::sim::SimFs;

    use super::*;

    #[test]
    fn a_list_is_read_as_it_was_written_and_an_empty_one_is_no_file() {
        let (fs, data) = (SimFs::new(), Path::new("/data"));
        fs.create_dir(data).unwrap();
        let line = |waits, missing: &[i32]| Line {
            waits,
            missing: missing.iter().copied().collect(),
        };
        let list = List(BTreeMap::from([
            (TopicName::parse("orders").unwrap(), line(false, &[1, 3])),
            (TopicName::parse("a_b").unwrap(), line(true, &[])),
        ]));
        list.write(&fs, data).unwrap();
        assert_eq!(
            fs.contents(&data.join(FILE)).unwrap(),
            b"waits a_b\nmade orders 1,3\n"
        );
        assert_eq!(List::read(&fs, data).unwrap(), list);
        List::default().write(&fs, data).unwrap();
        assert!(fs.names(data).is_empty());
        assert_eq!(List::read(&fs, data).unwrap(), List::default());
    }

    #[test]
    fn a_line_that_is_not_one_is_left_out() {
        for text in ["", "made", "other t", "made not/a/topic", "waits"] {
            assert_eq!(line(text), None, "{text}");
        }
        assert!(line("made t 1,x,2").unwrap().1.missing.len() == 2);
    }
}
