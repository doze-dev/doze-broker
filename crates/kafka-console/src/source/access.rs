//! What the Access page asks of the source: the live broker (DescribeAcls, CreateAcls, DeleteAcls,
//! DescribeUserScramCredentials and the client quotas through `Broker::handle` as the console's principal).

use super::Live;
use crate::gather::access::dialogs::AclFields;
use crate::gather::{self};
use crate::model::{
    AccessView, AclCreateResult, AclCreateView, AclDeleteResult, AclDeleteView, AclEntry, Refusal,
};

/// What the Access page asks.
pub trait AccessPages {
    /// The Access page. `hint` names a state for the fixtures only (`secured`).
    fn access(&self, hint: Option<&str>) -> impl Future<Output = AccessView> + Send;

    /// The Create ACL dialog for what was typed.
    fn acl_create_form(&self, f: &AclFields<'_>) -> AclCreateView;

    /// Makes the ACL.
    fn acl_create(&self, f: &AclFields<'_>) -> impl Future<Output = AclCreateResult> + Send;

    /// The Delete ACL dialog for one ACL.
    fn acl_delete_form(&self, target: AclEntry) -> impl Future<Output = AclDeleteView> + Send;

    /// Deletes the one ACL.
    fn acl_delete(&self, target: AclEntry) -> impl Future<Output = AclDeleteResult> + Send;

    /// Sets or removes one client quota; `Err` is Kafka's refusal.
    fn quota_alter(
        &self,
        p: &gather::quotas::QuotaPost,
    ) -> impl Future<Output = Result<(), Refusal>> + Send;
}

impl AccessPages for Live {
    async fn access(&self, _hint: Option<&str>) -> AccessView {
        gather::access::access(&self.backend, &self.facts, &self.start).await
    }

    fn acl_create_form(&self, f: &AclFields<'_>) -> AclCreateView {
        let version = self
            .backend
            .version(kafka_wire::messages::ApiKey::CreateAcls);
        gather::access::dialogs::create_view(version, gather::access::dialogs::input_of(f), None)
    }

    async fn acl_create(&self, f: &AclFields<'_>) -> AclCreateResult {
        gather::access::dialogs::create(&self.backend, f).await
    }

    async fn acl_delete_form(&self, target: AclEntry) -> AclDeleteView {
        gather::access::dialogs::delete_form(&self.backend, target).await
    }

    async fn acl_delete(&self, target: AclEntry) -> AclDeleteResult {
        gather::access::dialogs::delete(&self.backend, target).await
    }

    async fn quota_alter(&self, p: &gather::quotas::QuotaPost) -> Result<(), Refusal> {
        gather::quotas::alter(&self.backend, p).await
    }
}
