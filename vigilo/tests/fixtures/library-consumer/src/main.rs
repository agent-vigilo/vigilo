//! Independent package proving the supported library boundary without CLI or SQL.
mod surface;
use std::io::Read as _;

use vigilo::operations::{
    Client,
    Config,
    Error,
    RunResults,
    RunStatus,
    UserClient,
    UserConfig,
    UserContext,
};

async fn status(client: &Client) -> Result<RunStatus, Error> {
    client
        .run_status("0198f36d-f7db-7d90-998c-d60d498dd979".parse().unwrap())
        .await
}

async fn results(client: &Client) -> Result<RunResults, Error> {
    client
        .run_results("0198f36d-f7db-7d90-998c-d60d498dd979".parse().unwrap())
        .await
}

/// Consumes one broker body passed on stdin. Fixture environment supplies the
/// trusted user context and database bindings independently of the message.
async fn completion() -> Result<(), Box<dyn std::error::Error>> {
    use vigilo::operations::RunCompletedEventV1;

    let setting = std::env::var;
    let context = UserContext::new(
        setting("VIGILO_CONSUMER_TENANT")?.parse()?,
        setting("VIGILO_CONSUMER_ACTOR")?.parse()?,
    )?;
    let client = UserClient::new(UserConfig {
        control: Config::new(setting("VIGILO_CONSUMER_DATABASE_URL")?),
        database_role: setting("VIGILO_CONSUMER_DATABASE_ROLE")?,
        execution_databases: [(
            setting("VIGILO_CONSUMER_EXECUTION_ALIAS")?,
            setting("VIGILO_CONSUMER_EXECUTION_URL")?,
        )]
        .into(),
    })?;
    let mut body = Vec::new();
    std::io::stdin().take(4097).read_to_end(&mut body)?;
    if body.len() > 4096 {
        return Err("completion fixture payload exceeds 4096 bytes".into());
    }
    let event: RunCompletedEventV1 = serde_json::from_slice(&body)?;
    if event.tenant_id != context.tenant_id() {
        return Err("completion tenant is outside the caller's scope".into());
    }
    println!(
        "{}",
        serde_json::to_string(&client.run_results(context, event.run_id).await?)?
    );
    Ok(())
}

fn main() {
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("publication-ids")) {
        use vigilo::operations::evaluators::{
            PublicationId,
            verify_local_package,
        };

        for path in std::env::args_os().skip(2) {
            let summary = verify_local_package(
                std::path::Path::new(&path),
                Default::default(),
                Default::default(),
                Default::default(),
                None,
            )
            .unwrap();
            let pin: PublicationId =
                serde_json::from_value(summary["publication_id"].clone()).unwrap();
            println!("{pin} {}", summary["archive_blake3"].as_str().unwrap());
        }
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("completion") {
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(completion())
            .unwrap();
        return;
    }
    // Construction and future creation must work without Tokio, environment, or I/O.
    let client = Client::new(Config::new("postgresql://localhost:1/vigilo".into())).unwrap();
    drop(status(&client));
    drop(results(&client));
    let run_id = "0198f36d-f7db-7d90-998c-d60d498dd979".parse().unwrap();
    drop(client.cancel_run(run_id));
    drop(client.control_run(run_id, vigilo::operations::ExecutionControl::Paused));
    let _runs = client
        .runs(
            "adapter='s3'\nalias='cases'\nbucket='cases'\nprefix='consumer'\nregion='us-east-1'\n",
        )
        .unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let restricted = UserClient::new(UserConfig {
            control: Config::new("postgresql://localhost:1/vigilo".into()),
            database_role: "reader".into(),
            execution_databases: Default::default(),
        })
        .unwrap();
        let context = UserContext::new(
            "0198f36d-f7db-7d90-998c-d60d498dd979".parse().unwrap(),
            "0198f36d-f7db-7d90-998c-d60d498dd980".parse().unwrap(),
        )
        .unwrap();
        surface::check(&client, &restricted, context);
        drop(restricted.run_results(context, run_id));
        drop(restricted.run_status(
            context,
            "0198f36d-f7db-7d90-998c-d60d498dd981".parse().unwrap(),
        ));
    });
    // Optional live contract: the host supplies a prepared database and existing run.
    if let Ok(url) = std::env::var("VIGILO_CONSUMER_DATABASE_URL") {
        let client = Client::new(Config::new(url)).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let missing = client
                .run_status("00000000-0000-0000-0000-000000000000".parse().unwrap())
                .await;
            assert!(matches!(missing, Err(Error::NotFound(_))));
            let result = status(&client).await.unwrap();
            assert_eq!(result.details.status, "creating");
            assert_eq!(result.progress_source, "run_creation");
            assert!(!result.terminal);
        });
    }
}
