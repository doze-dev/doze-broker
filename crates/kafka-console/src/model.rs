//! View-models: what a page says, as plain data. No HTML, no broker types, nothing a page could write with.
//!
//! The API serialises them and the React app draws them. Everything that decides what the person reads (which state of
//! Home, whether the advertised address answers) is decided before, from real data, and arrives here as a value.

mod config;
mod connect;
mod consumers;
mod data;
mod groups;
mod home;
pub mod lab;
pub mod live;
mod log;
mod messages;
mod producers;
mod query;
mod story;
mod topic;
mod topics;

pub use config::{
    ConfigAsk, ConfigChange, ConfigChecked, ConfigEditView, ConfigForm, ConfigHead, ConfigInput,
    ConfigOp, ConfigPace, ConfigPage, ConfigPass, ConfigRefusal, ConfigRefused, ConfigResetResult,
    ConfigResetView, ConfigResult, ConfigRow, ConfigSaved, ConfigShow, ConfigSource, ConfigSynonym,
    ConfigTeach, ConfigValue, SegmentsNow,
};
pub use connect::{
    Access, Chrome, ClientSnippet, ConnectView, ProbeView, Rule, Span, Tok, Verdict,
};
pub use consumers::{ConsumersView, TopicReader};
pub use data::{
    AlarmTone, DataKind, DataKindRow, DataTopicRow, DataView, DiskAlarm, EmptyTopicView, VolumeView,
};
pub use home::{
    Attention, HeldBack, HomeState, HomeView, InstanceView, OfflinePartition, StopView,
};
pub use live::clients::{
    ClientRow, ClientsView, Facet, Facets, FirstView, GroupWireView, SpokeView,
};
pub use live::{
    LiveState, LiveView, WIRE_LIMIT, WIRE_MOST, WireClass, WireDetail, WirePart, WireQuery,
    WireRefusal, WireRow, WireWindow,
};
pub use log::{
    LogCleaner, LogCompaction, LogDurability, LogLimit, LogMoved, LogOther, LogOtherLink, LogPass,
    LogPlanner, LogRetentionView, LogRound, LogRules, LogSegment, LogState, LogStop, LogTombstone,
    LogView,
};
pub use producers::{
    AbortBy, ProdAborted, ProdBatch, ProdCell, ProdEpoch, ProdRow, ProdTail, ProdTxn,
    ProducersView, TxnPart, TxnRow, TxnView,
};

pub(crate) mod write;

pub use messages::{
    Framed, HeaderRow, Hold, Kind, MessagesView, Reach, RecordRow, RecordTxn, RecordView,
    SchemaShown, Shown, Standing,
};
pub use query::{DEFAULT_LIMIT, MOST_KEY, MOST_LIMIT, MessageQuery, Reading, before_text};
pub use topic::{CallVersions, OpenTxn, PartitionRow, TabCounts, TopicHead};
pub use topics::{Cleanup, TopicRow, TopicsState, TopicsView};
pub use write::{
    AddView, Checked, CreateRefused, CreateResult, CreateView, Created, DeleteRecordsRefused,
    DeleteRecordsView, DeleteView, Deleted, Draft, Errors, InUse, Lines, ProduceErrors,
    ProduceInput, ProduceRefused, ProduceResult, ProduceView, Produced, RecordsDeleted, Refusal,
    Remaining, Step, Teach, Template, Visibility,
};

pub use story::{
    StoryCalm, StoryCause, StoryDropped, StoryFacts, StoryFlap, StoryGen, StoryHold, StoryJoin,
    StoryLast, StoryLeft, StoryNow, StoryParts, StoryRule, StoryTone, StoryView, StoryWho,
};

pub use groups::share::{GroupShareView, ShareRow};
pub use groups::states::GroupStates;
pub use groups::streams::{
    GroupStreamsView, StreamsInternalTopic, StreamsMemberRow, StreamsNotReady, StreamsRoles,
    StreamsSubtopologyRow, StreamsTopicKind,
};
pub use groups::{
    GroupAttention, GroupDeleteView, GroupFilter, GroupHead, GroupLagView, GroupMemberRow,
    GroupPart, GroupPhase, GroupProtocol, GroupRebalance, GroupRefused, GroupRow, GroupSpan,
    GroupsView, LagRow, LagState, LagTopic, OffsetDeleteView, RefusalStep, ResetMode, ResetRow,
    ResetView, RowLag,
};

mod access;
mod settings;

pub use access::{
    AccessAcls, AccessAuth, AccessAuthz, AccessConsole, AccessFrom, AccessQuota, AccessQuotaClient,
    AccessQuotaPart, AccessQuotas, AccessTls, AccessUser, AccessView, AccessWarning,
    AclCreateResult, AclCreateView, AclDeleteResult, AclDeleteView, AclEntry, AclInput, AclPattern,
    AclPermission,
};
pub use settings::{
    SettingsApi, SettingsChecked, SettingsConfigRow, SettingsConfigs, SettingsData,
    SettingsEditView, SettingsFlag, SettingsHead, SettingsHeard, SettingsInterval,
    SettingsIntervals, SettingsLine, SettingsProfile, SettingsRefused, SettingsResult,
    SettingsRound, SettingsSaved, SettingsScope, SettingsSpeaks, SettingsTeach, SettingsView,
    SettingsWeight,
};
