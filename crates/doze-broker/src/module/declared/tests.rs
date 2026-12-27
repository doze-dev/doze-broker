use super::*;

fn settings(all: &[(&str, &str)]) -> BTreeMap<String, String> {
    all.iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn declared(topic: &str, all: &[(&str, &str)]) -> Declared {
    let given = settings(all).into_iter().map(|(k, v)| (k, [v].into()));
    Declared([(topic.to_owned(), given.collect())].into())
}

/// What becomes of one setting: given by doze.hcl before, on the topic now, declared now.
#[test]
fn only_what_doze_hcl_gave_and_no_longer_declares_is_let_go() {
    let k = "retention.ms";
    for (given, own, want, goes) in [
        (Some("1"), Some("1"), None, true),
        (Some("1"), Some("2"), None, false),
        (Some("1"), None, None, false),
        (Some("1"), Some("1"), Some("1"), false),
        (Some("1"), Some("1"), Some("2"), false),
        (None, Some("1"), None, false),
    ] {
        let one = |v: Option<&str>| settings(&v.map(|v| (k, v)).into_iter().collect::<Vec<_>>());
        let record = given.map_or_else(Declared::default, |v| declared("t", &[(k, v)]));
        let gone = record.no_longer("t", &one(own), &one(want));
        assert_eq!(!gone.is_empty(), goes, "{given:?} {own:?} {want:?}");
        assert!(record.no_longer("u", &one(own), &one(want)).is_empty());
    }
}

/// Stopped between the two writes: whichever of the values the topic has, it is known for doze.hcl's.
#[test]
fn a_record_of_both_covers_a_stop_half_way() {
    let k = "retention.ms";
    let both = declared("t", &[(k, "1")]).and(&declared("t", &[(k, "2")]));
    for now in ["1", "2"] {
        assert_eq!(
            both.no_longer("t", &settings(&[(k, now)]), &settings(&[])),
            [(k.to_owned(), now.to_owned())]
        );
    }
}

#[test]
fn it_reads_back_as_written_and_one_that_is_spoiled_is_an_error() {
    let dir = std::env::temp_dir().join(format!("doze-broker-declared-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::remove_file(dir.join(FILE)).ok();
    assert_eq!(Declared::read(&dir), Ok(None));
    let record = declared("t", &[("retention.ms", "1")]);
    record.replace(None, &dir).unwrap();
    assert_eq!(Declared::read(&dir), Ok(Some(record)));
    std::fs::write(dir.join(FILE), b"{").unwrap();
    assert!(Declared::read(&dir).is_err());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn the_settings_that_delete_are_known() {
    for (k, v, yes) in [
        ("retention.ms", "3600000", true),
        ("retention.ms", "-1", false),
        ("retention.bytes", "0", true),
        ("cleanup.policy", "compact,delete", true),
        ("cleanup.policy", "delete", false),
        ("segment.ms", "1", false),
    ] {
        assert_eq!(deletes(k, v), yes, "{k}={v}");
    }
}
