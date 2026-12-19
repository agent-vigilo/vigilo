//! Adapt CLI state changes and visibility history to namespace-bound operations.
use super::*;
use crate::operations::evaluators::{
    EvaluatorClient,
    EvaluatorId,
};

async fn bind(context: Context, evaluator: &str) -> anyhow::Result<(EvaluatorClient, EvaluatorId)> {
    let id = EvaluatorId::parse(evaluator)?;
    Ok((
        EvaluatorClient::operator(context, id.namespace()).await?,
        id,
    ))
}

pub(super) async fn exec(
    context: Context,
    evaluator: String,
    state: EvaluatorState,
    state_reason: Option<String>,
) -> anyhow::Result<()> {
    let (client, id) = bind(context, &evaluator).await?;
    client.set_state(&id, state.into(), state_reason).await?;
    Ok(())
}

pub(super) async fn restore(
    context: Context,
    evaluator: String,
    reason: String,
) -> anyhow::Result<()> {
    let (client, id) = bind(context, &evaluator).await?;
    client.restore(&id, &reason).await?;
    Ok(())
}

pub(super) async fn history(
    context: Context,
    evaluator: String,
    limit: u16,
    cursor: Option<String>,
) -> anyhow::Result<()> {
    let (client, id) = bind(context.clone(), &evaluator).await?;
    let page = client
        .visibility_history(&id, limit, cursor.as_deref())
        .await?;
    context
        .out()
        .await?
        .write_value(&json!({"data":page.items,"meta":{"next_cursor":page.next}}))?;
    Ok(())
}
