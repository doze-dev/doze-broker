//! Broker answers to view-models: the code that decides what a page will say, from real data. No HTML here.

pub(crate) mod lag;

mod attention;
mod config;
pub(crate) mod consumers;
mod create;
pub(crate) mod data;
mod delete;
mod empty_records;
mod forms;
pub(crate) mod group;
pub(crate) mod groups;
mod home;
pub mod lab;
mod live;
mod log;
mod partitions;
mod produce;
mod producers;
pub(crate) mod protocol;
mod records;
pub(crate) mod story;

pub use attention::{Looked, MAX_DESCRIBED, near_timeout, nearest, nearest_capped};
pub use home::{choose, counts, instance_view};
pub use live::request_limits;
pub use log::{other_of as log_other, view as log_view, view_of as log_view_of};
pub use producers::{all_txns, producers as producers_view, txn as txn_view};

pub use config::edit::{
    ConfigFields, EditState, EditWorld, changes_of as config_changes, checked_of as config_checked,
    form as config_form, input_of as config_input, missing as config_missing, save as config_save,
    shape as config_shape, view_of as config_view,
};
pub use config::reset::{form as config_reset_form, reset as config_reset};
pub use config::{ConfigMissing, page as config_page};
pub use create::{
    CLEANUP, Inputs, RETENTION, create, errors, inputs as create_inputs, landing, landing_view,
    template_values, view_at as create_view,
};
pub use delete::{DeleteResult, LIST_MOST, delete, form as delete_form};
pub use empty_records::{empty as empty_records, form as empty_records_form};
pub use partitions::{AddResult, add, form as add_form};
pub use produce::{form as produce_form, send as produce};
pub use records::{RecordsResult, delete as delete_records, form as delete_records_form};
mod configs;
pub(crate) mod decode;
mod messages;
mod meta;
mod read;
mod readers;
mod record;
mod tail;
mod topic;
mod topics;
mod txns;
mod walk;

pub use messages::page as messages;
pub use record::one as record;
pub use tail::look as tail_look;
pub use topic::head as topic_head;
pub use topic::log_ends;
pub use topics::list as topics;

pub use group::write::{
    Bounds, DeleteGroupResult, OffsetDeleteResult, ResetResult, delete as delete_group,
    delete_form as delete_group_form, offset_delete, offset_delete_form, parse_mode, plan_rows,
    reset as reset_offsets, reset_form,
};
pub use group::{group, lag_state};
pub use groups::{MOST_ROWS as GROUPS_MOST_ROWS, groups};

pub mod access;
pub(crate) mod quotas;
pub(crate) mod settings;
