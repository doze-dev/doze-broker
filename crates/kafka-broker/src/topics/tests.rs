//! A topic's creation and deletion, step by step.
//!
//! | from | event | to | what must hold |
//! |---|---|---|---|
//! | absent | create | prepared (old dirs set aside, new ones made, not seen) | no one can find the topic while its directories change |
//! | prepared | registry written | published | the topic and its directories exist together |
//! | prepared | making a directory fails | absent | nothing seen, nothing left on disk |
//! | prepared | registry write fails | absent | the directories made are taken back |
//! | published | create again | published | refused, nothing on disk touched |
//! | published | delete | absent | registry first, then partitions closed, then files |
//! | absent | delete | absent | nothing to do |
//! | absent | create after a failed one, or after a delete | published | a fresh topic, nothing of the old one |

use std::collections::HashSet;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use kafka_storage::fs::{DirEntry, FileStat, Fs, Space};
use kafka_storage::sim::{Failure, Op, SimFs};
use kafka_wire::ids::{PartitionCount, TopicName};

use crate::{Broker, Config};

const DATA: &str = "/data";

type Hook = Box<dyn Fn(&Path) + Send + Sync>;

/// The simulated disk, with a hook run before each directory is made or removed.
#[derive(Clone, Default)]
struct Watched {
    sim: SimFs,
    hook: Arc<Mutex<Option<Hook>>>,
}

impl fmt::Debug for Watched {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Watched")
    }
}

impl Watched {
    fn watch(&self, hook: impl Fn(&Path) + Send + Sync + 'static) {
        *self.hook.lock().unwrap() = Some(Box::new(hook));
    }

    fn see(&self, path: &Path) {
        if let Some(hook) = self.hook.lock().unwrap().as_ref() {
            hook(path);
        }
    }
}

impl Fs for Watched {
    type File = <SimFs as Fs>::File;

    fn open_existing(&self, path: &Path) -> io::Result<Self::File> {
        self.sim.open_existing(path)
    }
    fn open_or_create(&self, path: &Path) -> io::Result<(Self::File, bool)> {
        self.sim.open_or_create(path)
    }
    fn open_or_create_private(&self, path: &Path) -> io::Result<(Self::File, bool)> {
        self.sim.open_or_create_private(path)
    }
    fn restrict_to_owner(&self, path: &Path) -> io::Result<bool> {
        self.sim.restrict_to_owner(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.sim.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<bool> {
        self.sim.remove_file(path)
    }
    fn create_dir(&self, path: &Path) -> io::Result<bool> {
        self.see(path);
        self.sim.create_dir(path)
    }
    fn remove_dir(&self, path: &Path) -> io::Result<bool> {
        self.see(path);
        self.sim.remove_dir(path)
    }
    fn list_dir(&self, path: &Path) -> io::Result<Vec<DirEntry>> {
        self.sim.list_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.sim.sync_dir(path)
    }
    fn space(&self, path: &Path) -> io::Result<Option<Space>> {
        self.sim.space(path)
    }
    fn stat(&self, path: &Path) -> io::Result<FileStat> {
        self.sim.stat(path)
    }
}

fn name(s: &str) -> TopicName {
    TopicName::parse(s).unwrap()
}

fn three() -> PartitionCount {
    PartitionCount::new(3).unwrap()
}

fn broker() -> (Broker<Watched>, Watched) {
    let fs = Watched::default();
    (
        Broker::open(fs.clone(), Config::new(DATA.into())).unwrap(),
        fs,
    )
}

fn dirs(fs: &Watched) -> Vec<String> {
    let mut names = fs.sim.names(Path::new(DATA));
    names.retain(|n| !n.starts_with("meta.redb") && !n.starts_with('.'));
    names.sort();
    names
}

fn make(broker: &Broker<Watched>, topic: &str) -> Result<(), crate::BrokerError> {
    broker
        .make_topic(&name(topic), three(), Default::default(), &HashSet::new())
        .map(drop)
}

/// While a topic's directories are being cleared and made, the topic cannot be found: a Produce that found it then
/// would open a partition whose files the clearing removes (its acknowledged records lost, its offsets back to 0).
#[test]
fn a_topics_directories_change_only_while_no_one_can_find_it() {
    let (broker, fs) = broker();
    // A stray directory of the same name, left by a lost metadata database.
    let stray = Path::new(DATA).join("orders-0");
    fs.sim.create_dir(&stray).unwrap();
    fs.sim
        .open_or_create(&stray.join("00000000000000000000.log"))
        .unwrap();
    let seen: Arc<Mutex<Vec<PathBuf>>> = Arc::default();
    let (meta, saw) = (Arc::clone(&broker.meta), Arc::clone(&seen));
    fs.watch(move |path| {
        if path.starts_with(DATA) && meta.topic(&name("orders")).is_some() {
            saw.lock().unwrap().push(path.to_owned());
        }
    });
    make(&broker, "orders").unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        Vec::<PathBuf>::new(),
        "changed while the topic could be found"
    );
    assert_eq!(dirs(&fs), ["orders-0", "orders-1", "orders-2"]);
    assert!(
        fs.sim.names(&stray).is_empty(),
        "the stray's files are not in the new topic"
    );
}

/// A directory that cannot be made leaves nothing: no topic, no directory; and the next try makes it whole.
#[test]
fn a_failed_directory_leaves_nothing_and_the_next_create_makes_the_topic() {
    let (broker, fs) = broker();
    fs.sim.fail(Op::Mkdir, 2, Failure::Io);
    assert!(make(&broker, "orders").is_err());
    assert!(broker.meta.topic(&name("orders")).is_none());
    assert_eq!(dirs(&fs), Vec::<String>::new());
    make(&broker, "orders").unwrap();
    assert!(broker.meta.topic(&name("orders")).is_some());
    assert_eq!(dirs(&fs), ["orders-0", "orders-1", "orders-2"]);
}

/// A registry write that fails after the directories are made takes them back.
#[test]
fn a_failed_registry_write_takes_the_directories_back() {
    let (broker, fs) = broker();
    let sim = fs.sim.clone();
    fs.watch(move |path| {
        if path.ends_with("orders-2") {
            // The next flush is the registry's commit.
            sim.fail(Op::Fsync, 1, Failure::Io);
        }
    });
    assert!(make(&broker, "orders").is_err());
    assert!(broker.meta.topic(&name("orders")).is_none());
    assert_eq!(dirs(&fs), Vec::<String>::new());
}

/// A create of a topic that exists is refused before anything on disk is touched; a delete removes it, a second delete
/// finds nothing, and a create after the delete is a new topic with empty partitions.
#[tokio::test]
async fn create_again_delete_twice_and_create_after_a_delete() {
    let (broker, fs) = broker();
    make(&broker, "orders").unwrap();
    let first = broker.meta.topic(&name("orders")).unwrap();
    let touched: Arc<Mutex<usize>> = Arc::default();
    let count = Arc::clone(&touched);
    fs.watch(move |_| *count.lock().unwrap() += 1);
    assert!(make(&broker, "orders").is_err());
    assert_eq!(
        *touched.lock().unwrap(),
        0,
        "a refused create touches no directory"
    );
    fs.watch(|_| {});
    assert!(broker.retire_topic(&first).await.unwrap());
    assert!(broker.meta.topic(&name("orders")).is_none());
    assert_eq!(dirs(&fs), Vec::<String>::new());
    assert!(
        !broker.retire_topic(&first).await.unwrap(),
        "nothing to delete twice"
    );
    make(&broker, "orders").unwrap();
    let second = broker.meta.topic(&name("orders")).unwrap();
    assert_ne!(first.id, second.id);
    assert_eq!(dirs(&fs), ["orders-0", "orders-1", "orders-2"]);
}
