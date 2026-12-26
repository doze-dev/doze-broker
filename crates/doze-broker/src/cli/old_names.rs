//! The variables' names before the program was called doze-broker. They are still read, so that a script which sets one
//! does not start a broker without its users or with another key; the broker says so at start.

use std::ffi::OsString;

/// Each variable, and its old name.
const NAMES: [(&str, &str); 2] = [
    ("DOZE_BROKER_SASL_USERS", "DOZE_KAFKA_SASL_USERS"),
    (
        "DOZE_BROKER_DELEGATION_TOKEN_SECRET_KEY",
        "DOZE_KAFKA_DELEGATION_TOKEN_SECRET_KEY",
    ),
];

/// The variable `name`, or its old name's value when it is not set.
pub(super) fn read(name: &str, env: &dyn Fn(&str) -> Option<OsString>) -> Option<OsString> {
    env(name).or_else(|| {
        let (_, old) = NAMES.iter().find(|(new, _)| *new == name)?;
        env(old)
    })
}

/// What to say of the old names that are set.
pub(super) fn warnings(env: &dyn Fn(&str) -> Option<OsString>) -> Vec<String> {
    NAMES
        .iter()
        .filter(|(_, old)| env(old).is_some())
        .map(|(new, old)| {
            format!("{old} is now called {new}; the old name is read when the new one is not set")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_old_name_is_read_until_the_new_one_is_set_and_said_either_way() {
        for (new, old) in NAMES {
            let only_old = |n: &str| (n == old).then(|| OsString::from("old"));
            assert_eq!(read(new, &only_old), Some("old".into()));
            assert_eq!(warnings(&only_old).len(), 1);
            let both = |n: &str| match n {
                n if n == old => Some(OsString::from("old")),
                n if n == new => Some(OsString::from("new")),
                _ => None,
            };
            assert_eq!(read(new, &both), Some("new".into()));
            assert_eq!(warnings(&both).len(), 1);
            let only_new = |n: &str| (n == new).then(|| OsString::from("new"));
            assert_eq!(read(new, &only_new), Some("new".into()));
            assert!(warnings(&only_new).is_empty());
        }
        assert_eq!(read("DOZE_BROKER_SASL_USERS", &|_| None), None);
    }
}
