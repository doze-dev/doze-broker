//! The kinds of thing a config request can name, as the protocol numbers them (`ConfigResource.Type`). They are not
//! the numbers of an ACL's resource types, which `kafka-auth` owns: a topic is 2 in both, and nothing else agrees.

/// A topic.
pub const TOPIC: i8 = 2;
/// A broker, or with an empty name the defaults of every broker.
pub const BROKER: i8 = 4;
/// A broker's loggers.
pub const BROKER_LOGGER: i8 = 8;
/// A client metrics subscription.
pub const CLIENT_METRICS: i8 = 16;
/// A group.
pub const GROUP: i8 = 32;
