//! Interface-independent evaluator registry and local testing operations.
//!
//! Trusted roots bind a publication namespace, fixed pools and optional test HTTP
//! authority. Caller handles retain transaction-local identity; registry row policy
//! remains deployment-owned. Prepared packages prove bytes and ABI before insertion.
//! Bounded metadata pages never load Wasm. Blocking compilation/execution hold
//! shared admission, never SQL connections, and install no interface process state.
mod assets;
mod collections;
pub mod official;
pub use collections::*;
mod db;
mod http;
pub(crate) mod local;
pub(crate) mod profile;
mod publication_signatures;
pub(crate) mod publisher_trust;
mod registry;
pub(crate) mod signing_keys;
pub use signing_keys::{
    RegistrySigningKeys,
    SigningKeyIncident,
};
#[cfg(all(test, feature = "evaluator-abi-fixtures"))]
pub(crate) mod test_storage;
mod transfer;
#[cfg(test)]
pub(crate) use transfer::verify_with;
pub use transfer::{
    ExportReceipt,
    ExportRequest,
    ImportFailure,
    ImportProgress,
    TransferVerification,
    VerifiedTransferEntry,
    verify_transfer,
};
mod types;
mod visibility;
use std::sync::Arc;

pub use assets::{
    PackageAssetBody,
    PackageAssets,
};
pub use http::{
    TestAuthority,
    TestRequest,
    TestResolver,
};
pub use publication_signatures::{
    PublicationEvidence,
    PublisherSignature,
    SignedOfficialManifest,
    VerifiedPublication,
};
pub use publisher_trust::{
    CompromiseScope,
    PublisherCompromise,
    PublisherKey,
    PublisherKeyPage,
    PublisherTrust,
};
pub use registry::*;
use tokio_util::sync::CancellationToken;
pub use types::*;
use uuid::Uuid;
pub use visibility::{
    VisibilityEvent,
    VisibilityPage,
};

use super::{
    Error,
    UserClient,
    UserContext,
};
use crate::{
    context::{
        Context,
        wasm::{
            Component,
            Wasm,
        },
    },
    core_evaluators::VerifiedOfficialManifest,
};
pub use crate::{
    contracts::{
        evaluator_publication::PublicationId,
        evaluator_ref::EvaluatorSelector,
    },
    evaluator_companions::{
        CompanionLimits,
        LocalSignature,
        TransferLimits,
        verify_local_package,
    },
    evaluator_package::PackageLimits,
};

/// Operator limits and host callback are fixed at service construction, not in
/// test JSON. Defaults deny HTTP; finite Wasm and transport limits apply.
#[derive(Default, Clone)]
pub struct Options {
    pub wasm: super::WasmOptions,
    pub package_limits: PackageLimits,
    pub companions: CompanionLimits,
    pub assets: crate::operations::datasets::AssetLimits,
    pub http: crate::evaluator_http::transport::Limits,
    /// TLS and trust policy for host-authorized evaluator tests.
    pub http_tls: Option<Arc<crate::tls::ClientPolicy>>,
    pub test_authority: Option<Arc<dyn TestResolver>>,
    pub registry_storage: Option<RegistryBinding>,
    /// Trusted local directory of signed official assets. Missing files
    /// fail closed without attempting network retrieval.
    pub official_case_directory: Option<std::path::PathBuf>,
    /// Explicit official source and trust for case reads after installation.
    /// Mutually exclusive with official_case_directory. No discovery occurs.
    pub official_case_source: Option<official::Client>,
}
struct Runtime {
    options: Options,
    wasm: tokio::sync::OnceCell<Wasm>,
    cli: Option<Context>,
    prepare: Arc<tokio::sync::Semaphore>,
    case_slots: Arc<tokio::sync::Semaphore>,
    http_permits: Arc<tokio::sync::Semaphore>,
    registry_id: tokio::sync::OnceCell<Uuid>,
    release_protected: tokio::sync::OnceCell<()>,
    registry_protected: tokio::sync::OnceCell<()>,
    suite_protected: tokio::sync::OnceCell<()>,
}
impl Runtime {
    async fn registry_storage(&self) -> anyhow::Result<&RegistryBinding> {
        if let Some(binding) = &self.options.registry_storage {
            return Ok(binding);
        }
        if let Some(cli) = &self.cli {
            return cli.evaluator_registry_storage().await;
        }
        anyhow::bail!("evaluator registry storage must be configured by the host")
    }

    async fn wasm(&self) -> anyhow::Result<Wasm> {
        if let Some(c) = &self.cli {
            return Ok(c.wasm().await?.clone());
        }
        Ok(self
            .wasm
            .get_or_try_init(|| async { Wasm::new(self.options.wasm.clone()) })
            .await?
            .clone())
    }
}
#[derive(Clone)]
enum Database {
    Router(Arc<crate::context::database::DatabaseRouter>),
    Pool(sqlx::PgPool),
    Cli(Context),
}
/// Reuse this trusted factory across requests; it is not an authenticated caller.
#[derive(Clone)]
pub struct EvaluatorService {
    client: EvaluatorClient,
}
impl EvaluatorService {
    /// Derive another trusted publication binding while sharing runtime admission
    /// and the fixed registry pool. This is not namespace ownership authorization.
    pub fn for_namespace(&self, publication_namespace: &str) -> Result<Self, Error> {
        namespace(publication_namespace)?;
        let mut client = self.client.clone();
        client.namespace = publication_namespace.into();
        Ok(Self { client })
    }
    pub fn user(&self, caller: UserContext) -> EvaluatorClient {
        let mut c = self.client.clone();
        c.caller = Some(caller);
        c
    }
}
/// Caller-bound registry commands. Namespace binding grants no access by itself;
/// the host and database policies own publication and visibility authorization.
#[derive(Clone)]
pub struct EvaluatorClient {
    #[cfg(test)]
    pub(crate) test_proof: Option<transfer::TestProof>,
    #[cfg(all(test, feature = "evaluator-abi-fixtures"))]
    pub(crate) test_member_copy: Option<test_storage::MemberCopy>,
    database: Database,
    namespace: String,
    caller: Option<UserContext>,
    runtime: Arc<Runtime>,
}
/// Private archive shared by streamed inputs and confined transfer copies.
/// Preparation admission moves with the scratch file through compilation.
struct ArchiveReceipt {
    file: tempfile::NamedTempFile,
    length: u64,
    archive_blake3: blake3::Hash,
    permit: tokio::sync::OwnedSemaphorePermit,
}

/// A verified package owns preparation admission until consumed or dropped.
/// It is not permission to publish into a namespace.
pub struct PreparedPackage {
    pub(crate) component: Component,
    file: tempfile::NamedTempFile,
    files: crate::evaluator_package::Files,
    pub(crate) archive_bytes: u64,
    archive_blake3: blake3::Hash,
    authorization: Option<publication_signatures::Authorization>,
    publication_id: PublicationId,
    suite: Option<crate::evaluator_companions::VerifiedSuite>,
    pub(crate) external: Option<crate::evaluator_package::companions::Summary>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
impl PreparedPackage {
    /// BLAKE3-256 digest of the exact compressed archive received by preparation.
    pub fn archive_blake3(&self) -> &[u8; 32] {
        self.archive_blake3.as_bytes()
    }

    /// Attach the publisher's detached signature for registry publication.
    pub fn with_signature(mut self, signature: PublisherSignature) -> Self {
        self.authorization = Some(publication_signatures::Authorization::Publisher(signature));
        self
    }

    pub(crate) fn with_official_manifest(
        mut self,
        manifest: Arc<VerifiedOfficialManifest>,
    ) -> Self {
        self.authorization = Some(publication_signatures::Authorization::Official(manifest));
        self
    }
    pub fn name(&self) -> &str {
        &self.component.name
    }
    pub fn version(&self) -> &str {
        &self.component.version
    }
    pub fn content_hash(&self) -> &str {
        &self.component.wasm_hash
    }
    /// Logical package identity calculated from the validated manifest and file digests.
    pub fn publication_id(&self) -> PublicationId {
        self.publication_id
    }
}
/// Decoded local fixture with host-generated asset and response handles. It contains no
/// outbound authority and performs no agent call.
pub struct TestInput {
    inner: crate::contracts::evaluator::EvaluatorInput,
}
impl TestInput {
    pub fn from_json(json: &str) -> Result<Self, Error> {
        if json.len() > 32 * 1024 * 1024 {
            return Err(Error::InvalidInput("evaluator test input exceeds 32 MiB"));
        }
        Ok(Self {
            inner: crate::contracts::evaluator::test_input::decode_input(json)
                .map_err(Error::Dependency)?,
        })
    }
}
pub(crate) fn namespace(value: &str) -> Result<(), Error> {
    if !crate::contracts::evaluator_ref::valid_namespace(value) {
        return Err(Error::InvalidInput("invalid evaluator namespace"));
    }
    Ok(())
}
fn runtime(options: Options, cli: Option<Context>) -> Result<Arc<Runtime>, Error> {
    options
        .companions
        .validate(options.assets)
        .map_err(|_| Error::InvalidConfiguration("invalid evaluator companion limits"))?;
    options
        .package_limits
        .validate()
        .map_err(|_| Error::InvalidConfiguration("invalid evaluator package limits"))?;
    options
        .wasm
        .validate()
        .map_err(|_| Error::InvalidConfiguration("invalid evaluator Wasm limits"))?;
    crate::evaluator_http::transport::Session::new(
        Arc::new(
            crate::evaluator_http::Snapshot::new(Uuid::nil(), vec![]).map_err(Error::Dependency)?,
        ),
        Uuid::nil(),
        options.http,
    )
    .map_err(Error::InvalidConfiguration)?;
    if options.official_case_source.is_some() && options.official_case_directory.is_some() {
        return Err(Error::InvalidConfiguration(
            "configure one official case source",
        ));
    }
    Ok(Arc::new(Runtime {
        case_slots: Arc::new(tokio::sync::Semaphore::new(
            options.companions.transfer.concurrency,
        )),
        options,
        wasm: Default::default(),
        cli,
        prepare: Arc::new(tokio::sync::Semaphore::new(1)),
        http_permits: Arc::new(tokio::sync::Semaphore::new(64)),
        registry_id: Default::default(),
        release_protected: Default::default(),
        registry_protected: Default::default(),
        suite_protected: Default::default(),
    }))
}
/// Bound the complete short SQL operation, including pool waits and rollback.
async fn bounded<T>(
    work: impl std::future::Future<Output = anyhow::Result<T>>,
) -> Result<T, Error> {
    let result = tokio::time::timeout(std::time::Duration::from_secs(30), work)
        .await
        .map_err(|_| {
            Error::Dependency(anyhow::anyhow!(
                "evaluator database operation deadline exceeded"
            ))
        })?;
    result.map_err(|e| match e.downcast::<Error>() {
        Ok(e) => e,
        Err(e) => Error::Dependency(e),
    })
}
impl super::Client {
    pub fn evaluators(
        &self,
        publication_namespace: &str,
        mut options: Options,
    ) -> Result<EvaluatorClient, Error> {
        namespace(publication_namespace)?;
        if options.registry_storage.is_none() {
            options.registry_storage = self.evaluator_registry.clone();
        }
        Ok(EvaluatorClient {
            database: Database::Router(self.database.clone()),
            namespace: publication_namespace.into(),
            caller: None,
            #[cfg(test)]
            test_proof: None,
            #[cfg(all(test, feature = "evaluator-abi-fixtures"))]
            test_member_copy: None,
            runtime: runtime(options, None)?,
        })
    }
}
impl UserClient {
    /// Validates independent shared-registry row protection once at trusted startup.
    /// Clones reuse this fixed role's pools; create a caller handle after authentication.
    pub async fn evaluators(
        &self,
        publication_namespace: &str,
        options: Options,
    ) -> Result<EvaluatorService, Error> {
        namespace(publication_namespace)?;
        let runtime = runtime(options, None)?;
        bounded(db::validate(&self.control)).await?;
        Ok(EvaluatorService {
            client: EvaluatorClient {
                database: Database::Pool(self.control.clone()),
                namespace: publication_namespace.into(),
                caller: None,
                #[cfg(test)]
                test_proof: None,
                #[cfg(all(test, feature = "evaluator-abi-fixtures"))]
                test_member_copy: None,
                runtime,
            },
        })
    }
}
impl EvaluatorClient {
    pub(crate) async fn operator(
        context: Context,
        publication_namespace: &str,
    ) -> anyhow::Result<Self> {
        Self::operator_with_limits(context, publication_namespace, Default::default()).await
    }

    pub(crate) async fn operator_with_limits(
        context: Context,
        publication_namespace: &str,
        package_limits: PackageLimits,
    ) -> anyhow::Result<Self> {
        namespace(publication_namespace)?;
        let pool = context.dbr().await?.control().await?.clone();
        Ok(Self {
            database: Database::Pool(pool),
            namespace: publication_namespace.into(),
            caller: None,
            #[cfg(test)]
            test_proof: None,
            #[cfg(all(test, feature = "evaluator-abi-fixtures"))]
            test_member_copy: None,
            runtime: runtime(
                Options {
                    package_limits,
                    companions: context.companions(),
                    official_case_directory: context.case_directory(),
                    assets: context.dataset_limits().assets,
                    ..Default::default()
                },
                Some(context),
            )?,
        })
    }
    async fn connection(&self) -> anyhow::Result<db::Connection> {
        db::Connection::open(self.database.pool().await?, self.caller).await
    }

    /// Check the fixed role once. Visibility is evaluated separately on every caller transaction.
    async fn validate_release_permissions(&self) -> Result<(), Error> {
        if self.caller.is_some() {
            self.runtime
                .release_protected
                .get_or_try_init(|| {
                    bounded(async {
                        db::validate_table(
                            self.database.pool().await?,
                            "evaluator_package_releases",
                        )
                        .await
                    })
                })
                .await?;
        }
        Ok(())
    }

    async fn validate_registry_permissions(&self) -> Result<(), Error> {
        self.runtime
            .registry_protected
            .get_or_try_init(|| {
                bounded(async {
                    let pool = self.database.pool().await?;
                    db::validate_table(pool, "evaluator_package_claims").await?;
                    db::validate_table(pool, "evaluator_package_releases").await
                })
            })
            .await?;
        Ok(())
    }
}

impl Database {
    async fn pool(&self) -> anyhow::Result<&sqlx::PgPool> {
        Ok(match self {
            Database::Pool(p) => p,
            Database::Router(r) => r.control().await?,
            Database::Cli(context) => context.dbr().await?.control().await?,
        })
    }
}

impl EvaluatorClient {
    /// Receives the bounded archive into private scratch before verification and compilation.
    /// No input-selected server path is opened; cancellation releases receipt work.
    pub async fn prepare_package<R: tokio::io::AsyncRead + Unpin + Send>(
        &self,
        reader: R,
        cancel: &CancellationToken,
    ) -> Result<PreparedPackage, Error> {
        self.prepare_input(reader, None, false, cancel).await
    }

    /// Prepare a trusted local archive and its adjacent case directory. Remote
    /// request bodies must never select paths in the host filesystem.
    pub async fn prepare_local_package(
        &self,
        path: &std::path::Path,
        cancel: &CancellationToken,
    ) -> Result<PreparedPackage, Error> {
        if !tokio::fs::symlink_metadata(path)
            .await
            .map_err(|e| Error::Dependency(e.into()))?
            .is_file()
        {
            return Err(Error::InvalidInput("expected a regular evaluator archive"));
        }
        let dir = crate::evaluator_companions::sidecar(path).map_err(Error::Dependency)?;
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|e| Error::Dependency(e.into()))?;
        self.prepare_input(file, Some(dir), false, cancel).await
    }

    pub(crate) async fn prepare_input<R: tokio::io::AsyncRead + Unpin + Send>(
        &self,
        reader: R,
        dir: Option<std::path::PathBuf>,
        external: bool,
        cancel: &CancellationToken,
    ) -> Result<PreparedPackage, Error> {
        let companions = self.runtime.options.companions;
        let assets = self.runtime.options.assets;
        let receipt = self.receive_input(reader, cancel).await?;
        self.prepare_receipt(receipt, external, cancel, move |verified| {
            Ok(match (&verified.summary.cases, dir) {
                (Some(summary), Some(dir)) => {
                    Some(crate::evaluator_companions::VerifiedSuite::prepare(
                        &dir,
                        summary,
                        &verified.files,
                        companions,
                        assets,
                    )?)
                }
                (Some(_), None) if external => None,
                (Some(_), None) => {
                    anyhow::bail!("archive-only publication cannot retain bundled cases")
                }
                (None, Some(dir)) => {
                    crate::evaluator_companions::require_absent(&dir)?;
                    None
                }
                (None, None) => None,
            })
        })
        .await
    }

    async fn preparation_permit(
        &self,
        cancel: &CancellationToken,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, Error> {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::Cancelled),
            permit = self.runtime.prepare.clone().acquire_owned() =>
                permit.map_err(|_| Error::Conflict("evaluator preparation closed")),
        }
    }

    async fn receive_input<R: tokio::io::AsyncRead + Unpin + Send>(
        &self,
        reader: R,
        cancel: &CancellationToken,
    ) -> Result<ArchiveReceipt, Error> {
        use tokio::io::{
            AsyncReadExt,
            AsyncWriteExt,
        };
        let permit = self.preparation_permit(cancel).await?;
        let file = tempfile::NamedTempFile::new().map_err(|e| Error::Dependency(e.into()))?;
        let mut out =
            tokio::fs::File::from_std(file.reopen().map_err(|e| Error::Dependency(e.into()))?);
        let limits = self.runtime.options.package_limits;
        let mut reader = reader.take(limits.archive_bytes + 1);
        let receipt = async {
            let mut archive_blake3 = blake3::Hasher::new();
            let mut buffer = vec![0; 32 * 1024];
            let mut length = 0u64;
            loop {
                let read = reader.read(&mut buffer).await?;
                if read == 0 {
                    break;
                }
                out.write_all(&buffer[..read]).await?;
                archive_blake3.update(&buffer[..read]);
                length += read as u64;
            }
            Ok::<_, std::io::Error>((length, archive_blake3.finalize()))
        };
        let (length, archive_blake3) = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = receipt => result.map_err(|error| Error::Dependency(error.into()))?,
        };
        if length > limits.archive_bytes {
            return Err(Error::InvalidInput(
                "evaluator package exceeds compressed archive limit",
            ));
        }
        out.flush().await.map_err(|e| Error::Dependency(e.into()))?;
        Ok(ArchiveReceipt {
            file,
            length,
            archive_blake3,
            permit,
        })
    }

    /// Decode only a bounded private archive. Each source controls how
    /// adjacent cases are opened, never the resulting identity.
    async fn prepare_receipt(
        &self,
        receipt: ArchiveReceipt,
        external: bool,
        cancel: &CancellationToken,
        prepare_suite: impl FnOnce(
            &crate::evaluator_package::VerifiedPackage,
        )
            -> anyhow::Result<Option<crate::evaluator_companions::VerifiedSuite>>
        + Send
        + 'static,
    ) -> Result<PreparedPackage, Error> {
        let ArchiveReceipt {
            file,
            length,
            archive_blake3,
            permit,
        } = receipt;
        let limits = self.runtime.options.package_limits;
        let wasm = self.runtime.wasm().await.map_err(Error::Dependency)?;
        let work = tokio::task::spawn_blocking(move || {
            let mut verified = crate::evaluator_package::decode(file.reopen()?, limits)?;
            let suite = prepare_suite(&verified)?;
            let files = verified.take_served_files();
            let component = wasm.prepare_portable(verified.input)?;
            Ok::<_, anyhow::Error>(PreparedPackage {
                component,
                file,
                files,
                archive_bytes: length,
                archive_blake3,
                authorization: None,
                publication_id: verified.summary.publication_id,
                external: if external {
                    verified.summary.cases
                } else {
                    None
                },
                suite,
                _permit: permit,
            })
        });
        tokio::select! {biased;_=cancel.cancelled()=>Err(Error::Cancelled),r=work=>r.map_err(|e|Error::Dependency(e.into()))?.map_err(Error::Dependency)}
    }
    /// Publishes only this service's trusted namespace; a same-content replay leaves
    /// metadata/state unchanged. No transaction spans compilation or artifact receipt.
    pub async fn publish(&self, prepared: PreparedPackage) -> Result<Publication, Error> {
        // Keep the SDK and scratch-file transfer states off request-task stacks.
        Box::pin(PackageRegistry::publish_local(self, prepared, None)).await
    }
    /// Resolve at most 256 selectors under caller visibility, in request order.
    /// A returned address conveys no grant. Operations check their own target.
    pub async fn resolve_selectors(
        &self,
        selectors: &[EvaluatorSelector],
    ) -> Result<Vec<EvaluatorId>, Error> {
        self.validate_release_permissions().await?;
        bounded(async {
            let mut c = self.connection().await?;
            let rows = crate::db::tables::evaluators::select_releases(&mut *c, selectors).await?;
            c.finish().await?;
            rows.into_iter()
                .map(|row| Ok(EvaluatorId::parse(&row.reference())?))
                .collect()
        })
        .await
    }

    /// Reads at most 8 MiB of current metadata without downloading Wasm bytes.
    pub async fn inspect(&self, id: &EvaluatorId) -> Result<Descriptor, Error> {
        bounded(async {
            let mut c = self.connection().await?;
            let value = db::show(&mut c, id).await?;
            c.finish().await?;
            Ok(value)
        })
        .await
    }
    /// Reads a logical metadata page under current authority; filter text retains
    /// SQL ILIKE wildcard semantics and versions use registry text ordering.
    pub async fn search(
        &self,
        namespace_filter: &str,
        query: Option<&str>,
        limits: PageLimits,
        cursor: Option<&Cursor>,
    ) -> Result<Page, Error> {
        namespace(namespace_filter)?;
        if query.is_some_and(|q| q.len() > 4096) {
            return Err(Error::InvalidInput("evaluator search exceeds limit"));
        }
        if let Some(cursor) = cursor {
            cursor.position(namespace_filter, query)?;
        }
        bounded(async {
            let mut c = self.connection().await?;
            let page = db::page(&mut c, namespace_filter, query, limits, cursor).await?;
            c.finish().await?;
            Ok(page)
        })
        .await
    }
    /// Change a visible version's lifecycle state. Removal requires a reason
    /// and hides the version until an explicit restore. It never clears compromise.
    pub async fn set_state(
        &self,
        id: &EvaluatorId,
        state: State,
        reason: Option<String>,
    ) -> Result<(), Error> {
        self.check_namespace(id)?;
        if state == State::Removed {
            return self
                .change_visibility(id, false, reason.as_deref().unwrap_or_default())
                .await;
        }
        if reason.as_ref().is_some_and(|r| r.len() > 64 * 1024) {
            return Err(Error::InvalidInput("evaluator state reason exceeds limit"));
        }
        bounded(async {
            let mut c = self.connection().await?;
            let changed = crate::db::tables::evaluators::update_evaluator_state(
                &mut *c,
                &id.namespace,
                &id.name,
                &id.version,
                &crate::models::evaluator::EvaluatorPatch {
                    state: state.into(),
                    state_reason: reason,
                },
            )
            .await?;
            anyhow::ensure!(
                changed == 1,
                "evaluator state change is unavailable for this version"
            );
            c.finish().await?;
            Ok(())
        })
        .await
    }

    /// Validates current access/state and pinned bytes before creating test authority.
    /// No connection is held across compilation, Wasm or host/network callbacks.
    pub async fn test(
        &self,
        id: &EvaluatorId,
        input: TestInput,
        cancel: &CancellationToken,
    ) -> Result<TestResult, Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let (e, binding, artifact) = bounded(async {
            let mut c = self.connection().await?;
            let v = db::artifact(&mut c, id).await?;
            c.finish().await?;
            Ok(v)
        })
        .await?;
        if matches!(e.state, State::Disabled | State::Removed) {
            return Err(Error::Conflict(
                "evaluator cannot be tested in its current state",
            ));
        }
        if artifact.blake3 != e.content_hash || artifact.bytes as i64 != e.wasm_size_bytes {
            return Err(Error::Conflict("evaluator artifact digest mismatch"));
        }
        let registry = self
            .runtime
            .registry_storage()
            .await
            .map_err(Error::Dependency)?;
        let bytes = tokio::select! { biased;
            _ = cancel.cancelled() => return Err(Error::Cancelled),
            result = registry.read_wasm(&binding, &artifact) => result.map_err(Error::Dependency)?,
        };
        let wasm = self.runtime.wasm().await.map_err(Error::Dependency)?;
        let permit = tokio::select! {biased;_=cancel.cancelled()=>return Err(Error::Cancelled),p=wasm.acquire_evaluation_permit()=>p.map_err(Error::Dependency)?};
        let token = cancel.child_token();
        let _cancel_on_drop = token.clone().drop_guard();
        let mut input = input.inner;
        let abi = crate::contracts::evaluator_abi::EvaluatorAbiIdentity {
            package: e
                .interface_name
                .rsplit_once('/')
                .ok_or(Error::InvalidInput("invalid evaluator ABI interface"))?
                .0
                .into(),
            interface: e.interface_name.rsplit_once('/').unwrap().1.into(),
            world: e.wit_world.clone(),
            version: e.interface_version.clone(),
            contract_hash: e.abi_contract_hash.clone(),
            adapter: e.abi_adapter.clone(),
        };
        let compile_runtime = wasm.clone();
        let compile_token = token.clone();
        let compile = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            anyhow::ensure!(!compile_token.is_cancelled(), "evaluator test cancelled");
            let component = compile_runtime.compile_evaluator(&bytes, &abi)?;
            Ok::<_, anyhow::Error>((component, _permit))
        });
        let (component, permit) = tokio::select! {biased;_=cancel.cancelled()=>return Err(Error::Cancelled),r=compile=>r.map_err(|e|Error::Dependency(e.into()))?.map_err(Error::Dependency)?};
        if let Some(resolver) = &self.runtime.options.test_authority {
            let request = TestRequest::new(self.caller, &e);
            let (policy, bridge) = http::resolve(
                resolver.as_ref(),
                request,
                self.runtime.options.http,
                self.runtime.options.http_tls.as_ref(),
                self.runtime.http_permits.clone(),
                &token,
            )
            .await?;
            input.http_policy = Some(policy);
            input.http_invocation = Some(bridge);
        }
        let work = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            anyhow::ensure!(!token.is_cancelled(), "evaluator test cancelled");
            let output = wasm.test_evaluator_component(&component, input)?;
            let expected = EvaluatorId {
                namespace: e.namespace,
                name: e.name,
                version: e.version,
            };
            validate_output_identity(
                &output.evaluator,
                &expected,
                &e.content_hash,
                &e.interface_version,
            )?;
            Ok::<_, anyhow::Error>(TestResult {
                namespace: expected.namespace,
                name: expected.name,
                version: expected.version,
                state: e.state,
                output,
            })
        });
        tokio::select! {biased;_=cancel.cancelled()=>Err(Error::Cancelled),r=work=>r.map_err(|e|Error::Dependency(e.into()))?.map_err(Error::Dependency)}
    }
}

/// Check the bound evaluator and any optional artifact or ABI claims made by the guest.
fn validate_output_identity(
    actual: &EvaluatorIdentity,
    expected: &EvaluatorId,
    content_hash: &str,
    interface_version: &str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        actual.namespace == expected.namespace
            && actual.name == expected.name
            && actual.version == expected.version,
        "evaluator returned identity does not match registry"
    );
    anyhow::ensure!(
        actual
            .content_hash
            .as_deref()
            .is_none_or(|h| h == content_hash)
            && actual
                .interface_version
                .as_deref()
                .is_none_or(|v| v == interface_version),
        "evaluator returned artifact or ABI identity mismatch"
    );
    Ok(())
}

#[cfg(test)]
mod postgres_tests;
#[cfg(test)]
mod tests;
