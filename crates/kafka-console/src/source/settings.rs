//! What the Settings page asks of the source: the live broker (DescribeConfigs and IncrementalAlterConfigs through
//! `Broker::handle` as the console's principal, and `ConsoleView`).

use super::Live;
use crate::gather::settings::edit::SettingsFields;
use crate::gather::{self};
use crate::model::{SettingsEditView, SettingsResult, SettingsView};

/// What the Settings page asks.
pub trait SettingsPages {
    /// The Settings page.
    fn settings(&self) -> impl Future<Output = SettingsView> + Send;

    /// The edit dialog of a dynamic broker config; `None` if it is not one of the five.
    fn settings_form(
        &self,
        key: &str,
        scope: &str,
    ) -> impl Future<Output = Option<SettingsEditView>> + Send;

    /// Saves the form, or with `check` asks the broker whether it would take it.
    fn settings_save(
        &self,
        f: SettingsFields<'_>,
        check: bool,
    ) -> impl Future<Output = SettingsResult> + Send;
}

impl SettingsPages for Live {
    async fn settings(&self) -> SettingsView {
        let now = kafka_wire::ids::TimestampMs::now().get();
        // The tape names the clients; a console with no recorder names none.
        let heard = self
            .recorder
            .as_ref()
            .map_or_else(Vec::new, |r| r.heard(&gather::settings::live::SPOKEN));
        gather::settings::settings(&self.backend, (&self.facts, &self.start), &heard, now).await
    }

    async fn settings_form(&self, key: &str, scope: &str) -> Option<SettingsEditView> {
        gather::settings::edit::form(&self.backend, key, scope).await
    }

    async fn settings_save(&self, f: SettingsFields<'_>, check: bool) -> SettingsResult {
        gather::settings::edit::save(&self.backend, f, check).await
    }
}
