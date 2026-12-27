//! Standalone evaluator invocation for trusted local builds. One command owns
//! one engine and compiled component. Each call supplies only decoded test
//! input and receives a fresh ABI store without deployment or HTTP authority.
//! Blocking tasks retain their permits even if the caller stops waiting.

use anyhow::{
    Context,
    Result,
};

use super::{
    EvaluatorId,
    EvaluatorOutcome,
    EvaluatorOutput,
    Measurement,
    TestInput,
    validate_output_identity,
};
use crate::{
    context::wasm::{
        Config,
        Wasm,
    },
    contracts::evaluator_abi::EvaluatorAbiIdentity,
    evaluator_abi::PreparedEvaluator,
};

#[derive(Clone)]
pub(crate) struct LocalEvaluator {
    runtime: Wasm,
    component: PreparedEvaluator,
    id: EvaluatorId,
    digest: String,
    interface_version: String,
}

impl LocalEvaluator {
    /// Compile the exact bytes bound to the local source identity once.
    pub(crate) async fn prepare(
        config: Config,
        id: EvaluatorId,
        abi: EvaluatorAbiIdentity,
        bytes: Vec<u8>,
        digest: String,
    ) -> Result<Self> {
        config.validate()?;
        tokio::task::spawn_blocking(move || {
            let runtime = Wasm::new(config)?;
            let component = runtime
                .compile_evaluator(&bytes, &abi)
                .context("compile local evaluator component")?;
            Ok(Self {
                runtime,
                component,
                id,
                digest,
                interface_version: abi.version,
            })
        })
        .await?
    }

    /// Discover required grants before acquiring an invocation permit.
    pub(crate) async fn requirements(&self) -> Result<&[crate::response::AssetRequirement]> {
        self.component.asset_requirements(&self.runtime).await
    }

    pub(crate) async fn evaluate_case(
        &self,
        input: crate::contracts::evaluator::EvaluatorInput,
    ) -> Result<EvaluatorOutput> {
        anyhow::ensure!(
            input.http_policy.is_none() && input.http_invocation.is_none(),
            "local cases cannot grant HTTP authority"
        );
        self.evaluate(TestInput { inner: input }).await
    }

    pub(crate) async fn evaluate(&self, input: TestInput) -> Result<EvaluatorOutput> {
        let permit = self.runtime.acquire_evaluation_permit().await?;
        let evaluator = self.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let output = evaluator
                .runtime
                .test_evaluator_component(&evaluator.component, input.inner)?;
            validate_output_identity(
                &output.evaluator,
                &evaluator.id,
                &evaluator.digest,
                &evaluator.interface_version,
            )
            .map_err(|_| {
                anyhow::anyhow!(
                    "evaluator output does not match local identity, artifact digest or ABI for {}",
                    evaluator.id
                )
            })?;
            // JSON would silently turn a non-finite measurement into null.
            if let EvaluatorOutcome::Completed(Measurement::Numeric { value, .. }) = &output.outcome
            {
                anyhow::ensure!(value.is_finite(), "numeric measurement must be finite");
            }
            Ok(output)
        })
        .await?
    }
}
