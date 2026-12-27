//! The broker's own failures: its state could not be opened, read or changed. A client's mistake is never one of
//! these; it is answered with a Kafka error code.

use kafka_meta::MetaError;
use kafka_storage::StorageError;

/// Why the broker could not start, or could not do a thing to its own state.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BrokerError {
    /// The metadata database refused.
    #[error(transparent)]
    Meta(#[from] MetaError),
    /// The metadata database is there and cannot be read. What it says must keep a person from deleting it: with it go
    /// the topics' settings and the committed offsets, and it may be whole but for a little.
    #[error(
        "{path} cannot be read ({source}). Your records are intact: they are in the topics' own directories and were not touched. Do not delete {path}. If a newer doze-broker wrote it, start that version. If you have a copy of it from a backup, put the copy in its place. Without one, move it out of the data directory and keep it: the next start then makes the topics again from their directories, with their records but without their settings and committed offsets"
    )]
    MetaUnreadable {
        /// The database file.
        path: String,
        /// What was wrong with it.
        source: MetaError,
    },
    /// The directory was written by this broker's earlier Go version, and its metadata has not been taken over.
    #[error(
        "{path} holds the topics and committed offsets of the earlier Go version of this broker, which this one does not read. Nothing was changed. Start the broker through doze, which takes that data over first, or use another data directory"
    )]
    GoData {
        /// The Go database.
        path: String,
    },
    /// A partition's files could not be made, read or removed.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The data directory could not be made.
    #[error("data directory: {0}")]
    DataDir(#[from] std::io::Error),
}
