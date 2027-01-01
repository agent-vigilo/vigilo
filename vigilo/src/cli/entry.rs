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
    Args,
    CommandFactory,
    FromArgMatches,
    Subcommand,
    error::ErrorKind,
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
    Presentation,
    commands::{
        Command,
        evaluators::Routed,
    },
    system_config::SystemConfig,
};
use crate::{
    agent_client,
    context,
    context::Context,
    evaluator_requests,
};

fn log_level(quiet: bool, verbose: u8) -> Level {
    if quiet {
        Level::ERROR
    } else {
        match verbose {
            0 => Level::INFO,
            1 => Level::DEBUG,
            _ => Level::TRACE,
        }
    }
}

fn init_logger(quiet: bool, verbose: u8) {
    let level = log_level(quiet, verbose);
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(""))
        .add_directive(level.into());

    install_logger(filter);
}

fn install_logger(filter: EnvFilter) {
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
    let app = match without_env(App::command())
        .try_get_matches_from(args)
        .and_then(|mut matches| App::from_arg_matches_mut(&mut matches))
    {
        Ok(app) => app,
        // The final parse owns help, version, and CLI diagnostics.
        Err(_) => return Ok(None),
    };
    // Never open a deployment file for an invalid resource path. Let the
    // final parse report usage errors with the normal logging settings.
    if app.command.validate().is_err() {
        return Ok(None);
    }
    match app.system_config.as_deref() {
        Some(path) => SystemConfig::load(path).map(Some),
        None => Ok(None),
    }
}

/// Let clap consume global option values before identifying the operation.
/// A word like "dev" in an option value or resource operand never selects a route.
fn parse_standalone(args: &[OsString]) -> Option<clap::error::Result<(Presentation, Routed)>> {
    let is_local = |word: &OsString| word.to_str().is_some_and(Routed::has_subcommand);
    if !args.iter().skip(2).any(is_local) {
        return None;
    }

    let root = || Presentation::augment_args(clap::Command::new("vigilo"));
    let evaluator = || {
        Routed::augment_subcommands(clap::Command::new("evaluator"))
            .mut_subcommands(|cmd| cmd.mut_args(|arg| arg.env(None::<&str>)))
    };
    // Treat generated help as a path only on this probe. Stop at the
    // operation so invalid leaf arguments still get isolated diagnostics.
    // The real parser below owns every flag and all rendered help.
    let selects_local = |command: clap::Command| {
        let path = |name| clap::Command::new(name).allow_external_subcommands(true);
        let prefix = command
            .disable_help_subcommand(true)
            .subcommand(
                path("evaluator")
                    .disable_help_subcommand(true)
                    .subcommand(path("help")),
            )
            .subcommand(clap::Command::new("help").subcommand(path("evaluator")))
            .try_get_matches_from(args);
        let Ok(parsed) = prefix else {
            return false;
        };
        let operation = match parsed.subcommand() {
            Some(("help", help)) => help.subcommand_matches("evaluator"),
            Some(("evaluator", group)) => Some(group.subcommand_matches("help").unwrap_or(group)),
            _ => None,
        };
        operation
            .and_then(clap::ArgMatches::subcommand_name)
            .is_some_and(Routed::has_subcommand)
    };
    let parser = root().subcommand(evaluator());
    let parsed = parser.try_get_matches_from(args).and_then(|parsed| {
        let group = parsed
            .subcommand_matches("evaluator")
            .ok_or_else(|| clap::Error::new(ErrorKind::MissingSubcommand))?;
        let command = Routed::from_arg_matches(group)?;
        Ok((Presentation::from_arg_matches(&parsed)?, command))
    });
    if matches!(&parsed, Ok((_, cmd)) if cmd.writes()) {
        return None;
    }
    if parsed.is_err() {
        // Deployment options can precede or follow a real install. Probe with
        // environment defaults disabled and never load a file for a read.
        let app = App::command();
        let globals = || app.get_arguments().cloned().map(|a| a.env(None::<&str>));
        let probe = || clap::Command::new("vigilo").args(globals());
        if !selects_local(root()) && !selects_local(probe()) {
            return None;
        }
        // A trailing help flag stops Clap before it returns a typed install.
        // Drop it only for classification and let the full parser render it.
        let route = match args.split_last() {
            Some((flag, prefix)) if flag == "-h" || flag == "--help" => prefix,
            _ => args,
        };
        if let Ok(matches) = probe().subcommand(evaluator()).try_get_matches_from(route)
            && let Some(group) = matches.subcommand_matches("evaluator")
            && let Ok(cmd) = Routed::from_arg_matches(group)
            && cmd.writes()
        {
            return None;
        }
    }
    Some(parsed)
}

pub(super) async fn run() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    if let Some(local) = parse_standalone(&args) {
        let (presentation, command) = match local {
            Ok(parsed) => parsed,
            Err(e) => return report_parse_error(e),
        };
        // Compiler trace output can dwarf the entire evaluator by orders of
        // magnitude. Local verbosity applies only to Vigilo diagnostics.
        let level = log_level(presentation.quiet, presentation.verbose);
        install_logger(EnvFilter::new(format!("error,vigilo={level}")));
        if let Err(error) = command.validate() {
            error!("invalid command: {error}");
            return ExitCode::from(2);
        }
        return report_execution(command.run(presentation.output_format).await);
    }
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
            init_logger(app.presentation.quiet, app.presentation.verbose);
            if let Err(error) = app.command.validate() {
                error!("invalid command: {error}");
                return ExitCode::from(2);
            }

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
                app.presentation.output_format,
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

            report_execution(app.exec(context).await)
        }
        Err(e) => report_parse_error(e),
    }
}

fn report_execution(result: anyhow::Result<()>) -> ExitCode {
    match result {
        Err(e) => {
            error!(error = %format!("{e:#}"), "command execution failed");
            ExitCode::FAILURE
        }
        Ok(()) => ExitCode::SUCCESS,
    }
}

fn report_parse_error(e: clap::Error) -> ExitCode {
    init_logger(false, 0);

    if !e.use_stderr() {
        _ = e.print();
        return ExitCode::SUCCESS;
    }

    let mut reported = false;
    for (kind, value) in e.context() {
        if let Some(kind) = kind.as_str()
            && !kind.is_empty()
        {
            reported = true;
            error!("command failed: {}: {}", kind, value);
        }
    }

    if !reported {
        error!("invalid command arguments ({})", e.kind());
    }
    ExitCode::from(e.exit_code() as u8)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_selectors_skip_configuration_io() {
        let dir = tempfile::tempdir().unwrap();
        let mut args = vec![
            "vigilo".into(),
            "--config".into(),
            dir.path().join("missing.toml").into_os_string(),
        ];
        for words in [
            "run status",
            "evaluator show",
            "database --alias=west list",
            "evaluator vigilo/test:1.0.0 collection case list",
        ] {
            args.truncate(3);
            args.extend(words.split_ascii_whitespace().map(OsString::from));
            assert!(read_system_config(&args).unwrap().is_none(), "{words}");
        }
        args.truncate(3);
        args.extend(["run", "00000000-0000-4000-8000-000000000001", "status"].map(OsString::from));
        assert!(read_system_config(&args).is_err());
    }
}
