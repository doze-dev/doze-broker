//! What the Config pages ask of the source: the live broker (DescribeConfigs and IncrementalAlterConfigs through
//! `Broker::handle`, as the console's principal).

use super::Live;
use crate::gather::{self, ConfigFields, ConfigMissing};
use crate::model::{
    ConfigAsk, ConfigEditView, ConfigPage, ConfigResetResult, ConfigResetView, ConfigResult,
};

/// What the Config pages ask.
pub trait ConfigPages {
    /// A topic's Config page; `None` if there is no such topic.
    fn config_page(
        &self,
        topic: &str,
        ask: ConfigAsk,
    ) -> impl Future<Output = Option<ConfigPage>> + Send;

    /// The edit dialog for a config of a topic; [`ConfigMissing`] if the topic or the config is not there.
    fn config_form(
        &self,
        topic: &str,
        fields: ConfigFields<'_>,
    ) -> impl Future<Output = Result<ConfigEditView, ConfigMissing>> + Send;

    /// Saves the form, or with `check` asks the broker whether it would take it.
    fn config_save(
        &self,
        topic: &str,
        fields: ConfigFields<'_>,
        check: bool,
    ) -> impl Future<Output = ConfigResult> + Send;

    /// The reset dialog for a config of a topic; [`ConfigMissing`] if the topic or the config is not there.
    fn config_reset_form(
        &self,
        topic: &str,
        key: &str,
    ) -> impl Future<Output = Result<ConfigResetView, ConfigMissing>> + Send;

    /// Removes the value the topic sets for `key`.
    fn config_reset(
        &self,
        topic: &str,
        key: &str,
    ) -> impl Future<Output = ConfigResetResult> + Send;
}

impl ConfigPages for Live {
    async fn config_page(&self, topic: &str, ask: ConfigAsk) -> Option<ConfigPage> {
        gather::config_page(&self.backend, topic, ask).await
    }

    async fn config_form(
        &self,
        topic: &str,
        fields: ConfigFields<'_>,
    ) -> Result<ConfigEditView, ConfigMissing> {
        gather::config_form(&self.backend, topic, fields).await
    }

    async fn config_save(
        &self,
        topic: &str,
        fields: ConfigFields<'_>,
        check: bool,
    ) -> ConfigResult {
        gather::config_save(&self.backend, topic, fields, check).await
    }

    async fn config_reset_form(
        &self,
        topic: &str,
        key: &str,
    ) -> Result<ConfigResetView, ConfigMissing> {
        gather::config_reset_form(&self.backend, topic, key).await
    }

    async fn config_reset(&self, topic: &str, key: &str) -> ConfigResetResult {
        gather::config_reset(&self.backend, topic, key).await
    }
}
