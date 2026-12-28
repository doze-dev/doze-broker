use std::path::PathBuf;

use clap::Parser;

use super::*;

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("doze-data-cli-{name}-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn args(words: &[&str], dir: &std::path::Path) -> DataArgs {
    let mut all = vec!["data".to_owned()];
    all.extend(words.iter().map(|w| (*w).to_owned()));
    all.push("--data-dir".to_owned());
    all.push(dir.display().to_string());
    DataArgs::try_parse_from(all).unwrap()
}

fn said(a: &DataArgs) -> (Result<()>, String) {
    let mut out = Vec::new();
    let done = execute(a, &mut out);
    (done, String::from_utf8(out).unwrap())
}

#[test]
fn the_command_line_asks_for_what_each_action_needs() {
    let dir = scratch("parse");
    for bad in [
        &["empty"][..],
        &["erase"],
        &["empty", "--topic", "t", "--all-topics"],
    ] {
        let mut all = vec!["data"];
        all.extend_from_slice(bad);
        assert!(DataArgs::try_parse_from(&all).is_err(), "{bad:?}");
    }
    assert!(matches!(
        args(&["erase", "--everything"], &dir).action,
        Some(Action::Erase { yes: false, .. })
    ));
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_data_directory_that_is_not_there_is_said_and_not_made() {
    let dir = scratch("missing").join("nowhere");
    let (done, _) = said(&args(&[], &dir));
    assert!(
        done.unwrap_err()
            .to_string()
            .contains("there is no data directory")
    );
    assert!(!dir.exists());
}

#[test]
fn with_the_broker_running_it_reads_the_files_alone_and_the_actions_are_refused() {
    let dir = scratch("running");
    std::fs::create_dir_all(dir.join("orders-0")).unwrap();
    std::fs::write(dir.join("orders-0/00000000000000000000.log"), [1_u8; 2048]).unwrap();
    std::fs::write(dir.join("meta.redb"), [0_u8; 100]).unwrap();
    let held = doze_runtime::DataDirLock::take(&dir, "doze-broker").unwrap();
    let (done, text) = said(&args(&[], &dir));
    done.unwrap();
    assert!(
        text.contains("doze-broker is running on this data directory"),
        "{text}"
    );
    assert!(
        text.lines()
            .any(|l| l.starts_with("orders") && l.contains("2 KiB")),
        "{text}"
    );
    for action in [
        &["empty", "--topic", "orders"][..],
        &["erase", "--everything", "--yes"],
    ] {
        let (done, _) = said(&args(action, &dir));
        assert!(
            done.unwrap_err().to_string().contains("is running on"),
            "{action:?}"
        );
    }
    assert!(
        dir.join("orders-0/00000000000000000000.log").exists(),
        "nothing was touched"
    );
    drop(held);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn with_the_broker_stopped_it_says_everything_and_the_wide_actions_wait_for_yes() {
    let dir = scratch("stopped");
    let (done, text) = said(&args(&[], &dir));
    done.unwrap();
    assert!(text.contains("Metadata store"), "{text}");
    assert!(text.contains("No topics."), "{text}");
    let (done, text) = said(&args(&["erase", "--everything"], &dir));
    assert!(
        done.unwrap_err()
            .to_string()
            .contains("--yes was not given")
    );
    assert!(text.contains("Run it again with --yes"), "{text}");
    let aside = dir.join("+set-aside");
    let stays = format!("records that were set aside, in {}", aside.display());
    assert!(text.contains(&stays), "{text}");
    let (done, text) = said(&args(&["erase", "--everything", "--yes"], &dir));
    done.unwrap();
    assert!(text.starts_with("Erased 0 topics"), "{text}");
    assert!(text.contains(&stays), "{text}");
    let (done, _) = said(&args(&["empty", "--topic", "nope"], &dir));
    assert_eq!(
        done.unwrap_err().to_string(),
        "There is no topic called nope."
    );
    std::fs::remove_dir_all(&dir).ok();
}

fn names(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "lock")
        .collect();
    names.sort();
    names
}

#[test]
fn a_look_at_a_directory_without_metadata_makes_none() {
    let dir = scratch("bare");
    std::fs::create_dir_all(dir.join("orders-0")).unwrap();
    std::fs::write(dir.join("orders-0/00000000000000000000.log"), [1_u8; 2048]).unwrap();
    let (done, text) = said(&args(&[], &dir));
    done.unwrap();
    assert!(text.contains("no metadata database"), "{text}");
    assert!(text.lines().any(|l| l.starts_with("orders")), "{text}");
    assert_eq!(names(&dir), ["orders-0"]);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_go_brokers_data_is_left_for_the_take_over_by_a_look_an_action_and_a_start() {
    let dir = scratch("go");
    std::fs::create_dir_all(dir.join("orders-0")).unwrap();
    std::fs::write(dir.join("orders-0/00000000000000000000.log"), b"records").unwrap();
    std::fs::write(dir.join("meta.db"), b"bbolt").unwrap();
    let (done, text) = said(&args(&[], &dir));
    done.unwrap();
    assert!(text.contains("earlier Go version"), "{text}");
    for action in [
        &["empty", "--all-topics", "--yes"][..],
        &["erase", "--everything", "--yes"],
    ] {
        let (done, _) = said(&args(action, &dir));
        let refusal = format!("{:#}", done.unwrap_err());
        assert!(refusal.contains("takes that data over"), "{refusal}");
    }
    let started = Broker::open(RealFs, Config::new(dir.clone()));
    assert!(started.unwrap_err().to_string().contains("meta.db"));
    assert_eq!(names(&dir), ["meta.db", "orders-0"]);
    #[cfg(feature = "module")]
    assert!(crate::module::godata::pending(&dir));
    std::fs::remove_dir_all(&dir).ok();
}
