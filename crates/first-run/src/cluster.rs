//! The four things first run is allowed to do to a cluster, and nothing else.
//!
//! Written against the Kubernetes API directly rather than through a client
//! library, because the whole surface is four calls and a library would bring
//! a model of every resource that exists to make them. What bounds this is not
//! the code here but the Role the chart renders: it names each resource, it
//! permits `create` on none of them, and this deletes its own binding when the
//! configuration is applied (decisions/016).
//!
//! - **Update a named Secret**: the database, the directory, the
//!   directory's settings. Update, never create: the chart makes them empty so
//!   that RBAC can name them, since `create` cannot be narrowed to a name.
//! - **Restart a named Deployment**: what makes a component read what was
//!   just written.
//! - **Delete its own RoleBinding**: which is what "gives up its rights"
//!   means, rather than intends. Read first, and deleted only where it is
//!   this release revision's.

use std::collections::BTreeMap;

/// What the API answered, or why it could not be asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterError(pub String);

impl std::fmt::Display for ClusterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// What is being scaled, because the two live at different paths and the Job's
/// Role names each one separately.
///
/// The bundled directory is a Deployment; the database this chart can bring is
/// a StatefulSet, so that its claim comes from a volumeClaimTemplate and does
/// not exist until somebody chooses it (decisions/016).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workload {
    Deployment,
    StatefulSet,
}

impl Workload {
    fn path(self) -> &'static str {
        match self {
            Workload::Deployment => "deployments",
            Workload::StatefulSet => "statefulsets",
        }
    }
}

/// The annotation a grant carries its release's revision in
/// (deploy/chart/templates/first-run.yaml).
const RELEASE_REVISION: &str = "meridian.dev/release-revision";

/// How often a Job reads its grant and finds it made again as it deletes it,
/// before it ends for its restart to try again: each is another roll's hook.
const DELETE_TRIES: u32 = 3;

/// A Job's own rights: the one RoleBinding the chart's hook makes for each
/// install, upgrade and rollback, and the release revision whose Job this is.
///
/// The name is the same at every revision, so a revision's hook replaces the
/// one before it. The revision is what tells a Job its own from the one a
/// later revision's Job still needs.
///
/// INTERIM(v33): `former` is the name the grant had to chart 0.1.988, whose Jobs delete it whatever its revision; its Job clears it, until no release that made that name can be upgraded from directly
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub binding: String,
    pub revision: String,
    pub former: String,
}

/// The calls first run makes, as a trait so its own tests need no cluster.
#[async_trait::async_trait]
pub trait Cluster: Send + Sync {
    /// Merge keys into a Secret that already exists. Values are the plain
    /// bytes; the encoding is this implementation's business.
    async fn put_secret(
        &self,
        name: &str,
        values: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), ClusterError>;

    /// Merge keys into a ConfigMap that already exists: what is public, such
    /// as the half of the dashboard's key every sidecar verifies with.
    async fn put_config_map(
        &self,
        name: &str,
        values: &BTreeMap<String, String>,
    ) -> Result<(), ClusterError>;

    /// How many replicas a named workload should run. One is how the
    /// database this chart can bring is started (decisions/016).
    async fn scale(&self, kind: Workload, name: &str, replicas: u32) -> Result<(), ClusterError>;

    /// Roll a named Deployment, so it reads what was just written.
    async fn restart(&self, name: &str) -> Result<(), ClusterError>;

    /// Delete this Job's own RoleBinding, and the one by its former name.
    ///
    /// Its own is the one that carries its release's revision. Another
    /// revision's, or one that names none (an older chart's hook made it
    /// after this Job's release did, or this one's would have replaced it),
    /// is left for that release's Job, and that is no failure. A 403 is one:
    /// with no grant the API refuses every call, and refuses alike a Role
    /// that no longer names the grant, which would then still stand.
    async fn drop_own_rights(&self, grant: &Grant) -> Result<(), ClusterError>;

    /// Whether a named Secret already holds a key.
    ///
    /// How this Job knows a deployment has been configured already: the
    /// database Secret holds its URL only because somebody went through the
    /// wizard. A Job that finds one gives up its rights and exits, so
    /// installing the same release twice leaves nothing holding them.
    async fn secret_has_key(&self, name: &str, key: &str) -> Result<bool, ClusterError>;
}

/// The real one: the in-cluster API, reached with the pod's own service
/// account.
pub struct ApiServer {
    http: reqwest::Client,
    base: String,
    namespace: String,
    token: String,
    /// The deployment's clock, which a restart is stamped with.
    clock: std::sync::Arc<dyn meridian_clock::Clock>,
}

/// Where a pod finds its own credentials, which is also what makes this
/// runnable nowhere else.
const TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
const CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const NAMESPACE_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

impl ApiServer {
    /// Read the pod's own service account and trust the cluster's CA.
    ///
    /// The CA is read rather than skipped: a Job that accepted any certificate
    /// would accept anything that got in front of the API, and it is writing
    /// credentials.
    pub fn in_cluster(
        clock: std::sync::Arc<dyn meridian_clock::Clock>,
    ) -> Result<Self, ClusterError> {
        let host = std::env::var("KUBERNETES_SERVICE_HOST").map_err(|_| {
            ClusterError(
                "KUBERNETES_SERVICE_HOST is not set: this runs in a pod or not at all".into(),
            )
        })?;
        let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".to_string());

        let token = std::fs::read_to_string(TOKEN_PATH)
            .map_err(|failed| ClusterError(format!("no service account token: {failed}")))?;
        let namespace = std::fs::read_to_string(NAMESPACE_PATH)
            .map_err(|failed| ClusterError(format!("no namespace: {failed}")))?;
        let ca = std::fs::read(CA_PATH)
            .map_err(|failed| ClusterError(format!("no cluster CA: {failed}")))?;
        let ca = reqwest::Certificate::from_pem(&ca)
            .map_err(|failed| ClusterError(format!("the cluster CA is unreadable: {failed}")))?;

        let http = reqwest::Client::builder()
            .add_root_certificate(ca)
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|failed| ClusterError(failed.to_string()))?;

        Ok(Self {
            http,
            base: format!("https://{host}:{port}"),
            namespace: namespace.trim().to_string(),
            token: token.trim().to_string(),
            clock,
        })
    }

    /// One resource or list, as the API has it.
    async fn get_json(&self, path: &str) -> Result<serde_json::Value, ClusterError> {
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        let status = response.status().as_u16();
        let body = response
            .text()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        if !(200..300).contains(&status) {
            return Err(ClusterError(format!("GET {path} -> {status}: {body}")));
        }
        serde_json::from_str(&body).map_err(|failed| ClusterError(format!("GET {path}: {failed}")))
    }

    /// The pods in this namespace, as a list: read only, for the conductor's
    /// members' restarts and their reasons (W6.40; its Role's `get` and
    /// `list` on pods, approved 2026-11-10).
    pub async fn pods(&self) -> Result<serde_json::Value, ClusterError> {
        self.get_json(&format!("/api/v1/namespaces/{}/pods", self.namespace))
            .await
    }

    /// The pods in this namespace carrying `selector`, as a list: read only,
    /// for the launcher to see a stopped instance's pods have ended before
    /// it removes their account (step 3d, review c5b L5 and c5b2 H1).
    pub async fn pods_labelled(&self, selector: &str) -> Result<serde_json::Value, ClusterError> {
        self.get_json(&format!(
            "/api/v1/namespaces/{}/pods?labelSelector={}",
            self.namespace,
            selector.replace('=', "%3D").replace(',', "%2C")
        ))
        .await
    }

    /// The Leases in this namespace, as a list: read only, for the
    /// conductor's resilience profile and the Resilience page, who writes
    /// each store (W6.39; its Role's `get` and `list` on Leases, ruled
    /// 2026-11-11).
    pub async fn leases(&self) -> Result<serde_json::Value, ClusterError> {
        self.get_json(&format!(
            "/apis/coordination.k8s.io/v1/namespaces/{}/leases",
            self.namespace
        ))
        .await
    }

    /// The Deployments in this namespace carrying `selector`, as a list.
    pub async fn deployments(&self, selector: &str) -> Result<serde_json::Value, ClusterError> {
        self.get_json(&format!(
            "/apis/apps/v1/namespaces/{}/deployments?labelSelector={}",
            self.namespace,
            selector.replace('=', "%3D").replace(',', "%2C")
        ))
        .await
    }

    /// Create a Deployment in this namespace; its name, as the API has it.
    pub async fn create_deployment(
        &self,
        manifest: &serde_json::Value,
    ) -> Result<String, ClusterError> {
        let path = format!("/apis/apps/v1/namespaces/{}/deployments", self.namespace);
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("Content-Type", "application/json")
            .body(manifest.to_string())
            .send()
            .await
            .map_err(|failed| ClusterError(format!("POST {path}: {failed}")))?;
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(ClusterError(format!("POST {path} -> {status}: {body}")));
        }
        let made: serde_json::Value = serde_json::from_str(&body)
            .map_err(|failed| ClusterError(format!("POST {path}: {failed}")))?;
        Ok(made["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string())
    }

    /// A PersistentVolumeClaim in this namespace, or None when there is none
    /// by that name: an edge plugin's storage (decisions/028).
    pub async fn persistent_volume_claim(
        &self,
        name: &str,
    ) -> Result<Option<serde_json::Value>, ClusterError> {
        let path = format!(
            "/api/v1/namespaces/{}/persistentvolumeclaims/{name}",
            self.namespace
        );
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        let body = response
            .text()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        if !(200..300).contains(&status) {
            return Err(ClusterError(format!("GET {path} -> {status}: {body}")));
        }
        serde_json::from_str(&body)
            .map(Some)
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))
    }

    /// Create a PersistentVolumeClaim in this namespace; its name, as the
    /// API has it.
    pub async fn create_persistent_volume_claim(
        &self,
        manifest: &serde_json::Value,
    ) -> Result<String, ClusterError> {
        let path = format!(
            "/api/v1/namespaces/{}/persistentvolumeclaims",
            self.namespace
        );
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("Content-Type", "application/json")
            .body(manifest.to_string())
            .send()
            .await
            .map_err(|failed| ClusterError(format!("POST {path}: {failed}")))?;
        let status = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status) {
            return Err(ClusterError(format!("POST {path} -> {status}: {body}")));
        }
        let made: serde_json::Value = serde_json::from_str(&body)
            .map_err(|failed| ClusterError(format!("POST {path}: {failed}")))?;
        Ok(made["metadata"]["name"]
            .as_str()
            .unwrap_or_default()
            .to_string())
    }

    /// Delete a Deployment in this namespace; false when it was not there.
    pub async fn delete_deployment(&self, name: &str) -> Result<bool, ClusterError> {
        let path = format!(
            "/apis/apps/v1/namespaces/{}/deployments/{name}",
            self.namespace
        );
        let response = self
            .http
            .delete(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("DELETE {path}: {failed}")))?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(false);
        }
        if !(200..300).contains(&status) {
            let detail = response.text().await.unwrap_or_default();
            return Err(ClusterError(format!("DELETE {path} -> {status}: {detail}")));
        }
        Ok(true)
    }

    /// Set one annotation on a Deployment in this namespace, by merge patch,
    /// leaving everything else alone: what the launcher writes a launched
    /// plugin's entitled datasets as (contract v18).
    pub async fn annotate_deployment(
        &self,
        name: &str,
        key: &str,
        value: &str,
    ) -> Result<(), ClusterError> {
        self.patch(
            &format!(
                "/apis/apps/v1/namespaces/{}/deployments/{name}",
                self.namespace
            ),
            "application/merge-patch+json",
            serde_json::json!({ "metadata": { "annotations": { key: value } } }),
        )
        .await
    }

    /// A Secret's data, decoded. Keys whose value is not text are left out.
    pub async fn secret_text(&self, name: &str) -> Result<BTreeMap<String, String>, ClusterError> {
        use base64::Engine;
        let secret = self
            .get_json(&format!(
                "/api/v1/namespaces/{}/secrets/{name}",
                self.namespace
            ))
            .await?;
        Ok(secret["data"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(key, value)| {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(value.as_str()?)
                    .ok()?;
                Some((key.clone(), String::from_utf8(bytes).ok()?))
            })
            .collect())
    }

    /// Set some of a Secret's keys and remove others (None), in one merge
    /// patch, leaving the rest alone.
    pub async fn patch_secret_text(
        &self,
        name: &str,
        changes: &BTreeMap<String, Option<String>>,
    ) -> Result<(), ClusterError> {
        use base64::Engine;
        let data: serde_json::Map<String, serde_json::Value> = changes
            .iter()
            .map(|(key, value)| {
                let value = match value {
                    Some(text) => serde_json::Value::String(
                        base64::engine::general_purpose::STANDARD.encode(text),
                    ),
                    None => serde_json::Value::Null,
                };
                (key.clone(), value)
            })
            .collect();
        self.patch(
            &format!("/api/v1/namespaces/{}/secrets/{name}", self.namespace),
            "application/merge-patch+json",
            serde_json::json!({ "data": data }),
        )
        .await
    }

    /// The namespace this pod runs in, and every call here reaches.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// A collection's path in this namespace: `root` is the group's
    /// (`/api/v1`, `/apis/<group>/<version>`), `plural` the resource's.
    fn collection(&self, root: &str, plural: &str) -> String {
        format!("{root}/namespaces/{}/{plural}", self.namespace)
    }

    /// One named object in this namespace, or None where there is none:
    /// what the launcher keeps for an instance of several pods (step 3d,
    /// checkpoint 5, item 31).
    pub async fn object(
        &self,
        root: &str,
        plural: &str,
        name: &str,
    ) -> Result<Option<serde_json::Value>, ClusterError> {
        let path = format!("{}/{name}", self.collection(root, plural));
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(None);
        }
        let body = response
            .text()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        if !(200..300).contains(&status) {
            return Err(ClusterError(format!("GET {path} -> {status}: {body}")));
        }
        serde_json::from_str(&body)
            .map(Some)
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))
    }

    /// Make an object in this namespace: true, or false where one by its
    /// name is there already (409).
    pub async fn make_object(
        &self,
        root: &str,
        plural: &str,
        manifest: &serde_json::Value,
    ) -> Result<bool, ClusterError> {
        let path = self.collection(root, plural);
        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("Content-Type", "application/json")
            .body(manifest.to_string())
            .send()
            .await
            .map_err(|failed| ClusterError(format!("POST {path}: {failed}")))?;
        let status = response.status().as_u16();
        if status == 409 {
            return Ok(false);
        }
        if !(200..300).contains(&status) {
            let detail = response.text().await.unwrap_or_default();
            return Err(ClusterError(format!("POST {path} -> {status}: {detail}")));
        }
        Ok(true)
    }

    /// Write an object over the one in this namespace by its name,
    /// conditional on the resourceVersion `manifest` carries.
    pub async fn replace_object(
        &self,
        root: &str,
        plural: &str,
        manifest: &serde_json::Value,
    ) -> Result<(), ClusterError> {
        let name = manifest["metadata"]["name"].as_str().unwrap_or_default();
        let path = format!("{}/{name}", self.collection(root, plural));
        let response = self
            .http
            .put(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .header("Content-Type", "application/json")
            .body(manifest.to_string())
            .send()
            .await
            .map_err(|failed| ClusterError(format!("PUT {path}: {failed}")))?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            let detail = response.text().await.unwrap_or_default();
            return Err(ClusterError(format!("PUT {path} -> {status}: {detail}")));
        }
        Ok(())
    }

    /// Delete an object in this namespace by its name; false where it was
    /// not there.
    pub async fn delete_object(
        &self,
        root: &str,
        plural: &str,
        name: &str,
    ) -> Result<bool, ClusterError> {
        let path = format!("{}/{name}", self.collection(root, plural));
        let response = self
            .http
            .delete(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("DELETE {path}: {failed}")))?;
        let status = response.status().as_u16();
        if status == 404 {
            return Ok(false);
        }
        if !(200..300).contains(&status) {
            let detail = response.text().await.unwrap_or_default();
            return Err(ClusterError(format!("DELETE {path} -> {status}: {detail}")));
        }
        Ok(true)
    }

    async fn patch(
        &self,
        path: &str,
        content_type: &str,
        body: serde_json::Value,
    ) -> Result<(), ClusterError> {
        let url = format!("{}{path}", self.base);
        let response = self
            .http
            .patch(&url)
            .bearer_auth(&self.token)
            .header("Content-Type", content_type)
            .body(body.to_string())
            .send()
            .await
            .map_err(|failed| ClusterError(format!("PATCH {path}: {failed}")))?;

        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(());
        }
        // The body, because a 403 here names the resource RBAC did not allow
        // and that is the whole diagnosis.
        let detail = response.text().await.unwrap_or_default();
        Err(ClusterError(format!("PATCH {path} -> {status}: {detail}")))
    }
}

#[async_trait::async_trait]
impl Cluster for ApiServer {
    async fn put_secret(
        &self,
        name: &str,
        values: &BTreeMap<String, Vec<u8>>,
    ) -> Result<(), ClusterError> {
        use base64::Engine;

        let data: serde_json::Map<String, serde_json::Value> = values
            .iter()
            .map(|(key, value)| {
                (
                    key.clone(),
                    serde_json::Value::String(
                        base64::engine::general_purpose::STANDARD.encode(value),
                    ),
                )
            })
            .collect();

        // A merge patch, so keys this deployment already holds and this
        // configuration does not mention are left alone.
        self.patch(
            &format!("/api/v1/namespaces/{}/secrets/{name}", self.namespace),
            "application/merge-patch+json",
            serde_json::json!({ "data": data }),
        )
        .await
    }

    async fn put_config_map(
        &self,
        name: &str,
        values: &BTreeMap<String, String>,
    ) -> Result<(), ClusterError> {
        // The same merge patch as a Secret's, in plain text.
        self.patch(
            &format!("/api/v1/namespaces/{}/configmaps/{name}", self.namespace),
            "application/merge-patch+json",
            serde_json::json!({ "data": values }),
        )
        .await
    }

    async fn scale(&self, kind: Workload, name: &str, replicas: u32) -> Result<(), ClusterError> {
        self.patch(
            &format!(
                "/apis/apps/v1/namespaces/{}/{}/{name}/scale",
                self.namespace,
                kind.path()
            ),
            "application/merge-patch+json",
            serde_json::json!({"spec": {"replicas": replicas}}),
        )
        .await
    }

    async fn restart(&self, name: &str) -> Result<(), ClusterError> {
        // The annotation `kubectl rollout restart` writes, for the same
        // reason: it changes the pod template, and changing the pod template
        // is what a rollout is.
        let at = self.clock.now_ns() / 1_000_000_000;

        self.patch(
            &format!(
                "/apis/apps/v1/namespaces/{}/deployments/{name}",
                self.namespace
            ),
            "application/merge-patch+json",
            serde_json::json!({
                "spec": {"template": {"metadata": {"annotations": {
                    "meridian.dev/restarted-at": at.to_string()
                }}}}
            }),
        )
        .await
    }

    async fn secret_has_key(&self, name: &str, key: &str) -> Result<bool, ClusterError> {
        let path = format!("/api/v1/namespaces/{}/secrets/{name}", self.namespace);
        let response = self
            .http
            .get(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;

        let status = response.status().as_u16();
        if status == 404 {
            return Ok(false);
        }
        if !(200..300).contains(&status) {
            let detail = response.text().await.unwrap_or_default();
            return Err(ClusterError(format!("GET {path} -> {status}: {detail}")));
        }

        let body = response
            .text()
            .await
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        let body: serde_json::Value = serde_json::from_str(&body)
            .map_err(|failed| ClusterError(format!("GET {path}: {failed}")))?;
        Ok(body["data"]
            .get(key)
            .and_then(|value| value.as_str())
            .is_some_and(|value| !value.is_empty()))
    }

    async fn drop_own_rights(&self, grant: &Grant) -> Result<(), ClusterError> {
        const RBAC: &str = "/apis/rbac.authorization.k8s.io/v1";
        // The former name while this Job's own rights still stand: without
        // them the API answers 403 where nothing is there.
        self.delete_binding(&grant.former, None).await?;
        for _ in 0..DELETE_TRIES {
            let Some(there) = self.object(RBAC, "rolebindings", &grant.binding).await? else {
                return Ok(());
            };
            let metadata = &there["metadata"];
            let of = metadata["annotations"][RELEASE_REVISION].as_str();
            if of != Some(grant.revision.as_str()) {
                tracing::info!(
                    binding = grant.binding,
                    revision = grant.revision,
                    of = of.unwrap_or("a chart that names none"),
                    "the grant is another release revision's: left for that revision's Job to give up"
                );
                return Ok(());
            }
            let uid = metadata["uid"].as_str().ok_or_else(|| {
                ClusterError(format!(
                    "RoleBinding {} was read with no uid",
                    grant.binding
                ))
            })?;
            if self.delete_binding(&grant.binding, Some(uid)).await? {
                return Ok(());
            }
        }
        Err(ClusterError(format!(
            "RoleBinding {} was made again each of the {DELETE_TRIES} times it was read",
            grant.binding
        )))
    }
}

impl ApiServer {
    /// Delete a RoleBinding: only the one of `uid`, where one is given.
    /// False where another is there by its name (409); one gone already is
    /// the state this is for.
    async fn delete_binding(&self, name: &str, uid: Option<&str>) -> Result<bool, ClusterError> {
        let path = format!(
            "/apis/rbac.authorization.k8s.io/v1/namespaces/{}/rolebindings/{name}",
            self.namespace
        );
        let mut request = self
            .http
            .delete(format!("{}{path}", self.base))
            .bearer_auth(&self.token);
        if let Some(uid) = uid {
            let only = serde_json::json!({
                "apiVersion": "v1",
                "kind": "DeleteOptions",
                "preconditions": { "uid": uid },
            });
            request = request
                .header("Content-Type", "application/json")
                .body(only.to_string());
        }
        let response = request
            .send()
            .await
            .map_err(|failed| ClusterError(format!("DELETE {path}: {failed}")))?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) || status == 404 {
            return Ok(true);
        }
        if status == 409 && uid.is_some() {
            return Ok(false);
        }
        let detail = response.text().await.unwrap_or_default();
        Err(ClusterError(format!("DELETE {path} -> {status}: {detail}")))
    }
}

#[cfg(test)]
mod tests;
