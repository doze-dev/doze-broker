//! Groups of all four kinds (classic, consumer, share, streams). Each group is owned by one task ([`actor`]); the
//! registry finds it. [`machine`] is the classic group, and holds the types every kind's step shares.

mod actor;
mod consumer;
pub(crate) mod events;
#[cfg(feature = "inspect")]
mod expiry;
mod group;
#[cfg(feature = "inspect")]
mod inspect;
mod machine;
pub(crate) mod note;
mod order;
mod registry;
mod retention;
mod seat;
pub(crate) mod share;
mod state;
pub(crate) mod streams;
mod subscription;

pub(crate) use actor::{Permit, Req};
pub(crate) use consumer::assign::Partitions;
pub(crate) use consumer::fetch_refusal;
pub(crate) use consumer::{Config as ConsumerConfig, Heartbeat, HeartbeatAnswer};
#[cfg(feature = "inspect")]
pub(crate) use expiry::first_expiry;
pub(crate) use group::Settings;
#[cfg(feature = "inspect")]
pub(crate) use inspect::{Inspect, MemberInspect};
#[cfg(feature = "inspect")]
pub(crate) use machine::Force;
#[cfg(feature = "inspect")]
pub(crate) use machine::Forced;
pub(crate) use machine::State;
pub(crate) use machine::{
    Answer, CommitRequest, Description, HeartbeatRequest, JoinAnswer, JoinRequest, LeaveTarget,
    Protocol, SyncRequest,
};
pub use note::Cause;
pub(crate) use note::Reason;
pub(crate) use order::{kafka_order, offsets_partition};
pub(crate) use registry::member_ids;
pub(crate) use registry::{Deleted, Groups};
pub(crate) use retention::{Members, View, expired, members_of};
pub(crate) use share::{ShareAnswer, ShareHeartbeat, ShareTiming};
pub use state::GroupState;
pub(crate) use streams::{StreamsAnswer, StreamsHeartbeat, StreamsTiming};
