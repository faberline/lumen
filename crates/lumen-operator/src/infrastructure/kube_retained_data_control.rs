//! `RetainedDataControl` over the Kubernetes API (#33, child 2).

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::PersistentVolumeClaim;
use kube::api::{Api, ListParams, Patch, PatchParams};
use kube::Client;

use crate::application::reconcile::retained_data::{RetainedDataControl, RetainedPvc};
use crate::domain::lumen_spec::retention::ADOPT_FROM_UID_ANNOTATION;

/// Production [`RetainedDataControl`]: real `kube::Client` calls.
pub(crate) struct KubeRetainedDataControl {
    pub(crate) client: Client,
}

#[async_trait::async_trait]
impl RetainedDataControl for KubeRetainedDataControl {
    async fn list_pvcs(&self, namespace: &str, instance: &str) -> anyhow::Result<Vec<RetainedPvc>> {
        let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
        let params =
            ListParams::default().labels(&format!("app.kubernetes.io/instance={instance}"));
        let list = match api.list(&params).await {
            Ok(list) => list,
            // A 404 on a collection means the namespace does not exist, so no
            // PVC can be retained in it. Every other error stays a failure.
            Err(kube::Error::Api(response)) if response.code == 404 => return Ok(Vec::new()),
            Err(err) => return Err(err.into()),
        };
        Ok(list
            .items
            .into_iter()
            .map(|pvc| RetainedPvc {
                name: pvc.metadata.name.unwrap_or_default(),
                labels: pvc.metadata.labels.unwrap_or_default(),
                annotations: pvc.metadata.annotations.unwrap_or_default(),
            })
            .collect())
    }

    async fn adopt_pvc(
        &self,
        namespace: &str,
        name: &str,
        restamp: &BTreeMap<String, String>,
    ) -> anyhow::Result<()> {
        let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
        // A merge patch: the restamped labels, and a null that removes the
        // adopt annotation.
        let body = serde_json::json!({
            "metadata": {
                "labels": restamp,
                "annotations": { ADOPT_FROM_UID_ANNOTATION: null },
            }
        });
        api.patch(name, &PatchParams::default(), &Patch::Merge(&body))
            .await?;
        Ok(())
    }
}
