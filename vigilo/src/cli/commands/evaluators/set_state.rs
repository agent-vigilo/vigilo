//! Adapt CLI state changes and visibility history to namespace-bound operations.
use super::*;
use crate::operations::evaluators::{
    EvaluatorClient,
    EvaluatorId,
};

pub(super) async fn exec(
    context: Context,
    id: EvaluatorId,
    state: EvaluatorState,
    state_reason: Option<String>,
) -> anyhow::Result<()> {
    let client = EvaluatorClient::operator(context, id.namespace()).await?;
    client.set_state(&id, state.into(), state_reason).await?;
    Ok(())
}

pub(super) async fn restore(
    context: Context,
    id: EvaluatorId,
    reason: String,
) -> anyhow::Result<()> {
    let client = EvaluatorClient::operator(context, id.namespace()).await?;
    client.restore(&id, &reason).await?;
    Ok(())
}

pub(super) async fn history(
    context: Context,
    id: EvaluatorId,
    limit: u16,
    cursor: Option<String>,
) -> anyhow::Result<()> {
    let client = EvaluatorClient::operator(context.clone(), id.namespace()).await?;
    let page = client
        .visibility_history(&id, limit, cursor.as_deref())
        .await?;
    context
        .out()
        .await?
        .write_value(&json!({"data":page.items,"meta":{"next_cursor":page.next}}))?;
    Ok(())
}
