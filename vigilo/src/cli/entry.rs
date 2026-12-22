//! Binary entry point for the `agent-vigilo` CLI.
//!
//! This module wires clap argument parsing, process logging, shared runtime
//! context construction, and top-level command dispatch. Keep application
//! behavior in command/runtime modules; the entry point should stay limited to
//! process setup, error reporting, and exit-code selection.

use std::{
    ffi::OsString,
    io::stderr,
    process::ExitCode,
    time::Duration,
};

use clap::{
    CommandFactory,
    FromArgMatches,
};
use tracing::{
    Level,
    error,
};
use tracing_subscriber::{
    EnvFilter,
    Registry,
    fmt,
    prelude::*,
};

use super::{
    App,
    Executable,
    commands::Command,
    system_config::SystemConfig,
};
use crate::{
    agent_client,
    context,
    context::Context,
    evaluator_requests,
};

fn init_logger(quiet: bool, verbose: u8) {
    let level = if quiet {
        Level::ERROR
    } else {
        match verbose {
            0 => Level::INFO,
            1 => Level::DEBUG,
            _ => Level::TRACE,
        }
    };

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(""))
        .add_directive(level.into());

    let subscriber = Registry::default()
        .with(fmt::layer().with_writer(stderr).with_target(false))
        .with(filter);

    let _ = subscriber.try_init();
}

/// Find the global file selector with clap before loading deployment defaults.
/// Environment inputs are disabled while discovering the selector.
fn read_system_config(args: &[OsString]) -> anyhow::Result<Option<SystemConfig>> {
    if std::env::var_os("VIGILO_SYSTEM_CONFIG").is_none()
        && !args
            .iter()
            .skip(1)
            .take_while(|arg| *arg != "--")
            .any(|arg| arg == "--config" || arg.as_encoded_bytes().starts_with(b"--config="))
    {
        return Ok(None);
    }

    fn without_env(command: clap::Command) -> clap::Command {
        command
            .mut_args(|arg| match arg.get_id().as_str() {
                "system_config" => arg,
                "messaging_url" | "storage_config" | "registry_storage_config" => {
                    arg.required(false).env(None::<&str>)
                }
                _ => arg.env(None::<&str>),
            })
            .mut_subcommands(without_env)
    }
    let matches = match without_env(App::command()).try_get_matches_from(args) {
        Ok(matches) => matches,
        // The final parse owns help, version, and CLI diagnostics.
        Err(_) => return Ok(None),
    };
    match matches.get_one::<std::path::PathBuf>("system_config") {
        Some(path) => SystemConfig::load(path).map(Some),
        None => Ok(None),
    }
}

pub(super) async fn run() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    let config = match read_system_config(&args) {
        Ok(config) => config,
        Err(error) => {
            init_logger(false, 0);
            error!(%error, "invalid System.toml");
            return ExitCode::FAILURE;
        }
    };
    let loaded_config = config.is_some();
    let config = config.unwrap_or_default();
    let command = config.configure(App::command());
    let app_parse_result = command
        .try_get_matches_from(args)
        .and_then(|matches| App::from_arg_matches(&matches));

    match app_parse_result {
        Ok(app) => {
            init_logger(app.quiet, app.verbose);
            if app.system_config.is_some() && !loaded_config {
                error!("could not resolve the selected System.toml");
                return ExitCode::FAILURE;
            }

            let command_context = match app
                .command
                .context_config(&app.control_database_alias, &config)
            {
                Ok(config) => config,
                Err(e) => {
                    error!(error = %e, "invalid command configuration");
                    return ExitCode::FAILURE;
                }
            };

            let database_url = match app.database_uri() {
                Ok(url) => url,
                Err(e) => {
                    error!(error = %e, "invalid database configuration");
                    return ExitCode::FAILURE;
                }
            };
            let database = context::database::Config::new(
                database_url,
                app.database_pool_max_connections_per_target,
                Duration::from_secs(app.database_acquire_timeout_seconds),
                command_context.circuit_breaker,
                command_context.placement,
            )
            .with_operation_timeout(command_context.database_operation_timeout);
            let database = if matches!(&app.command, Command::Coordinator(_)) {
                database.with_execution_acquire_timeout(
                    context::database::COORDINATOR_PLACEMENT_ACQUIRE_TIMEOUT,
                )
            } else {
                database
            };
            let storage_tls_floor = config.storage_tls_floor();
            let agent_server_certificate = config.agent_server_certificate();
            let presigned_uploads = config
                .services
                .storage
                .registry
                .as_ref()
                .and_then(|binding| binding.presigned_uploads);
            let context = Context::new(
                database,
                command_context.messaging,
                command_context.wasm,
                app.output_format,
            )
            .with_storage_bindings(
                config
                    .services
                    .storage
                    .runs
                    .map(|binding| binding.binding_file),
                config
                    .services
                    .storage
                    .registry
                    .map(|binding| binding.binding_file),
                storage_tls_floor,
                presigned_uploads,
            )
            .with_asset_limits(config.runtime.assets)
            .with_companions(config.runtime.evaluator.companions)
            .with_case_directory(config.runtime.evaluator.official_case_directory)
            .with_agent_http_limits(command_context.agent_http)
            .with_agent_tls(
                command_context.agent_tls_minimum,
                command_context.agent_tls_ca_file,
                agent_server_certificate,
            );

            let context =
                match context.with_http_policy_max_age(app.evaluator_http_policy_max_age_seconds) {
                    Ok(context) => context,
                    Err(error) => {
                        error!(%error, "invalid evaluator HTTP policy freshness");
                        return ExitCode::FAILURE;
                    }
                };

            let credentials = match (
                config.runtime.agent.credentials,
                command_context.agent_credentials,
            ) {
                (Some(settings), _) => agent_client::credentials::Provider::from_config(
                    settings,
                    context.outbound_tls(),
                )
                .await
                .map(Some),
                (None, Some(path)) => {
                    agent_client::credentials::Provider::load(&path, context.outbound_tls())
                        .await
                        .map(Some)
                }
                (None, None) => Ok(None),
            };
            let context = match credentials {
                Ok(Some(provider)) => context.with_agent_credentials(provider),
                Ok(None) => context,
                Err(error) => {
                    error!(%error, "invalid worker credential configuration");
                    return ExitCode::FAILURE;
                }
            };

            let evaluator_http = match (config.runtime.evaluator.http, &app.evaluator_http_config) {
                (Some(settings), _) => evaluator_requests::Service::configured(settings).map(Some),
                (None, Some(path)) => evaluator_requests::Service::load(path).await.map(Some),
                (None, None) => Ok(None),
            };
            let context = match evaluator_http {
                Ok(Some(service)) => context.with_evaluator_http(service),
                Ok(None) => context,
                Err(error) => {
                    error!(%error, "invalid evaluator HTTP configuration");
                    return ExitCode::FAILURE;
                }
            };

            match app.exec(context).await {
                Err(e) => {
                    error!(error = %format!("{e:#}"), "command execution failed");
                    ExitCode::FAILURE
                }
                Ok(()) => ExitCode::SUCCESS,
            }
        }
        Err(e) => {
            init_logger(false, 0);

            if !e.use_stderr() {
                _ = e.print();
                return ExitCode::SUCCESS;
            }

            for (kind, value) in e.context() {
                if let Some(kind) = kind.as_str()
                    && !kind.is_empty()
                {
                    error!("command failed: {}: {}", kind, value);
                }
            }

            ExitCode::from(e.exit_code() as u8)
        }
    }
}
