use super::*;
use crate::fs::FsFile;
use crate::sim::{Cut, DataCut, Failure, NameCut, Op, SimFs};

const DATA: &str = "/data";
const LOG: &str = "00000000000000000000.log";

/// A disk with a directory for each name, holding a segment of these bytes, all of it flushed.
fn disk(dirs: &[(&str, &[u8])]) -> SimFs {
    let fs = SimFs::new();
    let data = Path::new(DATA);
    fs.create_dir(data).unwrap();
    fs.sync_dir(Path::new("/")).unwrap();
    for (name, bytes) in dirs {
        let dir = data.join(name);
        fs.create_dir(&dir).unwrap();
        fs.sync_dir(data).unwrap();
        let (file, _) = fs.open_or_create(&dir.join(LOG)).unwrap();
        file.write_all_at(bytes, 0).unwrap();
        file.sync_data().unwrap();
        fs.sync_dir(&dir).unwrap();
    }
    fs
}

fn clear(fs: &SimFs, from: usize) -> Result<Vec<PathBuf>, StorageError> {
    clear_the_way(fs, Path::new(DATA), &TopicName::parse("t").unwrap(), from)
}

fn held(fs: &SimFs, dir: &str) -> Option<Vec<u8>> {
    fs.contents(&Path::new(DATA).join(dir).join(LOG))
}

#[test]
fn directories_with_records_are_kept_apart_and_empty_ones_go_durably() {
    let fs = disk(&[
        ("t-0", b"zero"),
        ("t-1", b""),
        ("t-2", b"two"),
        ("u-0", b"u"),
    ]);
    assert_eq!(clear(&fs, 0).unwrap().len(), 2);
    for fs in [
        fs.clone(),
        fs.power_cut(Cut {
            data: DataCut::Drop,
            names: NameCut::Durable,
            seed: 1,
        }),
    ] {
        assert_eq!(held(&fs, "+set-aside/1/t-0").unwrap(), b"zero");
        assert_eq!(held(&fs, "+set-aside/1/t-2").unwrap(), b"two");
        assert_eq!(held(&fs, "u-0").unwrap(), b"u");
        let mut names = fs.names(Path::new(DATA));
        names.sort();
        assert_eq!(names, ["+set-aside", "u-0"]);
        assert_eq!(
            list_set_aside(&fs, Path::new(DATA)).unwrap(),
            [
                PathBuf::from("+set-aside/1/t-0"),
                PathBuf::from("+set-aside/1/t-2")
            ]
        );
    }
}

#[test]
fn the_same_name_twice_is_kept_twice_and_partitions_below_the_first_new_one_stay() {
    let fs = disk(&[("t-0", b"mine"), ("t-1", b"old")]);
    clear(&fs, 1).unwrap();
    let dir = Path::new(DATA).join("t-1");
    fs.create_dir(&dir).unwrap();
    let (file, _) = fs.open_or_create(&dir.join(LOG)).unwrap();
    file.write_all_at(b"older", 0).unwrap();
    clear(&fs, 1).unwrap();
    assert_eq!(held(&fs, "t-0").unwrap(), b"mine");
    assert_eq!(held(&fs, "+set-aside/1/t-1").unwrap(), b"old");
    assert_eq!(held(&fs, "+set-aside/2/t-1").unwrap(), b"older");
}

/// A person's folder that happens to be named like a partition's.
#[test]
fn a_directory_with_files_the_broker_did_not_write_is_moved_whole() {
    let fs = disk(&[]);
    let photos = Path::new(DATA).join("t-12");
    fs.create_dir(&photos).unwrap();
    fs.create_dir(&photos.join("2024")).unwrap();
    for name in ["me.jpg", "2024/you.jpg"] {
        let (file, _) = fs.open_or_create(&photos.join(name)).unwrap();
        file.write_all_at(name.as_bytes(), 0).unwrap();
    }
    assert_eq!(clear(&fs, 0).unwrap().len(), 1);
    let there = Path::new(DATA).join("+set-aside/1/t-12");
    for name in ["me.jpg", "2024/you.jpg"] {
        assert_eq!(fs.contents(&there.join(name)).unwrap(), name.as_bytes());
    }
    assert_eq!(fs.names(Path::new(DATA)), ["+set-aside"]);
}

/// Whatever step fails, and whether the power then goes or not, the bytes are in one place or the other.
#[test]
fn a_failure_or_a_power_cut_at_any_step_loses_nothing() {
    for op in [Op::Mkdir, Op::Rename, Op::DirSync, Op::Remove, Op::Read] {
        for nth in 1..8 {
            let fs = disk(&[("t-0", b"zero"), ("t-1", b"one")]);
            fs.fail(op, nth, Failure::Io);
            let failed = clear(&fs, 0).is_err();
            fs.clear_faults();
            for (seed, names) in [(0, NameCut::Volatile), (1, NameCut::Durable)]
                .into_iter()
                .chain((2..12).map(|s| (s, NameCut::Random)))
            {
                let after = fs.power_cut(Cut {
                    data: DataCut::Drop,
                    names,
                    seed,
                });
                for (dir, bytes) in [("t-0", b"zero".as_slice()), ("t-1", b"one")] {
                    let here = held(&after, dir).as_deref() == Some(bytes);
                    let there =
                        held(&after, &format!("+set-aside/1/{dir}")).as_deref() == Some(bytes);
                    assert!(
                        here || there,
                        "{op:?} {nth} (failed: {failed}), {names:?} {seed}: {dir} is gone"
                    );
                }
            }
        }
    }
}
