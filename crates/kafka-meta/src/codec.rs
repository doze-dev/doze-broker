//! How a record is kept: one byte of version, then the record in postcard. Every kind of record (topics, offsets, ACLs,
//! groups, ...) is written and read here; a kind with older versions reads them itself after [`split`].

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::MetaError;

/// `value` as stored: `version`, then its postcard. `what` names it in the error.
///
/// # Errors
/// [`MetaError::Unwritable`] when postcard cannot write it (nothing was stored, and nothing on disk is wrong).
pub(crate) fn encode<T: Serialize>(
    value: &T,
    version: u8,
    what: &str,
) -> Result<Vec<u8>, MetaError> {
    postcard::to_extend(value, vec![version])
        .map_err(|e| MetaError::Unwritable(format!("{what}: {e}")))
}

/// `value` as a table's key: its postcard alone, with no version (a key must be the same bytes whatever wrote it).
///
/// # Errors
/// [`MetaError::Unwritable`] when postcard cannot write it.
pub(crate) fn key<T: Serialize>(value: &T, what: &str) -> Result<Vec<u8>, MetaError> {
    postcard::to_allocvec(value).map_err(|e| MetaError::Unwritable(format!("{what}: {e}")))
}

/// A stored record's version byte and body.
///
/// # Errors
/// [`MetaError::Corrupt`] for an empty record.
pub(crate) fn split<'a>(bytes: &'a [u8], what: &str) -> Result<(u8, &'a [u8]), MetaError> {
    bytes
        .split_first()
        .map(|(v, body)| (*v, body))
        .ok_or_else(|| corrupt(what, "empty"))
}

/// A body in postcard.
///
/// # Errors
/// [`MetaError::Corrupt`] when it does not read as a `T`.
pub(crate) fn body<T: DeserializeOwned>(body: &[u8], what: &str) -> Result<T, MetaError> {
    postcard::from_bytes(body).map_err(|e| corrupt(what, &e.to_string()))
}

/// A record written by [`encode`] at `version`, the only version of it there is.
///
/// # Errors
/// [`MetaError::Corrupt`] for an empty record, another version, or a body that is not a `T`.
pub(crate) fn decode<T: DeserializeOwned>(
    bytes: &[u8],
    version: u8,
    what: &str,
) -> Result<T, MetaError> {
    match split(bytes, what)? {
        (v, b) if v == version => body(b, what),
        (v, _) => Err(unknown_version(what, v)),
    }
}

/// A stored record of a version this build cannot read.
pub(crate) fn unknown_version(what: &str, version: u8) -> MetaError {
    corrupt(what, &format!("version {version} is not known"))
}

/// A stored record that does not read.
pub(crate) fn corrupt(what: &str, why: &str) -> MetaError {
    MetaError::Corrupt(format!("{what}: {why}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_reads_back_and_a_bad_one_is_corrupt() {
        let bytes = encode(&(7_u32, "x".to_owned()), 3, "pair").unwrap();
        assert_eq!(bytes.first(), Some(&3));
        assert_eq!(
            decode::<(u32, String)>(&bytes, 3, "pair").unwrap(),
            (7, "x".to_owned())
        );
        for (bad, why) in [
            (Vec::new(), "pair: empty"),
            (vec![4, 7], "pair: version 4 is not known"),
        ] {
            let e = decode::<(u32, String)>(&bad, 3, "pair").unwrap_err();
            assert!(matches!(&e, MetaError::Corrupt(w) if w == why), "{e}");
        }
        assert!(matches!(
            decode::<(u32, String)>(&[3, 0xff], 3, "pair"),
            Err(MetaError::Corrupt(_))
        ));
    }

    #[test]
    fn a_value_postcard_cannot_write_is_unwritable_not_corrupt() {
        /// A value whose serialisation fails, as a map with no length does in postcard.
        struct Unsized;
        impl Serialize for Unsized {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeMap;
                s.serialize_map(None)?.end()
            }
        }
        assert!(matches!(
            encode(&Unsized, 1, "thing"),
            Err(MetaError::Unwritable(w)) if w.starts_with("thing: ")
        ));
    }
}
