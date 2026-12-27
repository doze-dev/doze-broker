use super::*;
use crate::fs::FsFile;
use crate::sim::SimFs;

const DIR: &str = "/t-0";
const LOG: &str = "00000000000000000000.log";

fn folder(files: &[&str]) -> SimFs {
    let fs = SimFs::new();
    fs.create_dir(Path::new(DIR)).unwrap();
    for name in files {
        let (file, _) = fs.open_or_create(&Path::new(DIR).join(name)).unwrap();
        file.write_all_at(b"x", 0).unwrap();
    }
    fs
}

fn looked_at(files: &[&str]) -> Holds {
    holds(&folder(files), Path::new(DIR)).unwrap()
}

#[test]
fn every_name_the_broker_writes_is_known_and_no_other() {
    for name in [
        LOG,
        "00000000000000000000.log.tmp",
        "00000000000000000000.log.mend.tmp",
        "00000000000000000007.index.mend.tmp",
        "00000000000000000007.index",
        "00000000000000000007.index.tmp",
        "00000000000000000000.log.damaged-70-1-2",
        "00000000000000000000.log.damaged-70-1-2-2.tmp",
        "log-start",
        "log-start.tmp",
        "transactional",
        "cleaner-checkpoint",
        "transactions",
        "cleaner-offset",
    ] {
        assert!(is_ours(name), "{name}");
    }
    for name in [
        "me.jpg",
        "notes.tmp",
        "notes.mend.tmp",
        "00000000000000000000.log.mend",
        "0.log",
        "server.log",
        "my.log.damaged-by-me",
        "",
        ".tmp",
    ] {
        assert!(!is_ours(name), "{name}");
    }
}

#[test]
fn a_folder_is_told_by_what_is_in_it() {
    assert_eq!(looked_at(&[]), Holds::Nothing);
    assert_eq!(looked_at(&["log-start", ".DS_Store"]), Holds::Nothing);
    assert_eq!(looked_at(&[LOG, ".DS_Store"]), Holds::Records);
    assert_eq!(looked_at(&[LOG, "me.jpg"]), Holds::RecordsAndMore);
    assert_eq!(looked_at(&["me.jpg"]), Holds::Others);
    let fs = folder(&[]);
    fs.create_dir(&Path::new(DIR).join("more")).unwrap();
    assert_eq!(holds(&fs, Path::new(DIR)).unwrap(), Holds::Others);
}

#[test]
fn removing_a_partition_leaves_what_the_broker_did_not_write() {
    let fs = folder(&[LOG, "log-start", "me.jpg"]);
    fs.create_dir(&Path::new(DIR).join("more")).unwrap();
    assert!(!remove_ours(&fs, Path::new(DIR)).unwrap());
    assert_eq!(fs.names(Path::new(DIR)), ["me.jpg", "more"]);
    let fs = folder(&[LOG, ".DS_Store"]);
    assert!(remove_ours(&fs, Path::new(DIR)).unwrap());
    assert!(fs.list_dir(Path::new(DIR)).is_err());
}
