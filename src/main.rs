use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;

use dacrel_mcp::api_client::ApiClient;
use dacrel_mcp::config::{Cli, Command, StdioArgs, check_process_env};
use dacrel_mcp::logging::init_logging_with_otlp;
use dacrel_mcp::mcp::{McpServer, RuntimeConfig};
use dacrel_mcp::mcp::http::{HttpServerConfig, parse_allowed_origins, run_http};
use dacrel_mcp::mcp::stdio::run_stdio;
use dacrel_mcp::metrics::Metrics;

#[tokio::main]
async fn main() -> ExitCode {
    // Parse CLI first so `--help` and `--version` always work, then fail closed on legacy
    // OTHERTEXT_* env vars and invalid configuration before starting any I/O.
    let cli = Cli::parse();

    if let Err(err) = check_process_env() {
        eprintln!("dacrel-mcp: {err}");
        return ExitCode::FAILURE;
    }

    if let Err(err) = cli.validate() {
        eprintln!("dacrel-mcp: {err}");
        return ExitCode::from(2);
    }

    let runtime_config = match RuntimeConfig::from_env() {
        Ok(cfg) => Arc::new(cfg),
        Err(err) => {
            eprintln!("dacrel-mcp: {err}");
            return ExitCode::from(2);
        }
    };

    let api_url = cli.normalized_api_url();
    let timeout = cli.timeout();

    if let Some(Command::Check(check_args)) = cli.command {
        let api_key = check_args.api_key.or(cli.api_key);
        return run_check(&api_url, timeout, api_key.as_deref()).await;
    }

    // Always write logs to stderr so stdout stays strictly clean for JSON-RPC in stdio mode.
    let mut tracing_guard =
        init_logging_with_otlp(cli.log_format, cli.normalized_otlp_endpoint().as_deref());

    let metrics = Arc::new(Metrics::new());

    let oauth_issuer = match cli.command {
        Some(Command::Http(ref args)) => args.oauth_issuer.clone(),
        _ => None,
    };

    let client = match ApiClient::new_with_metrics(api_url, timeout, Arc::clone(&metrics))
        .and_then(|c| c.with_expected_topup_origin(oauth_issuer.as_deref()))
    {
        Ok(client) => client,
        Err(err) => {
            eprintln!("dacrel-mcp: failed to initialize HTTP client: {err}");
            let _ = tokio::task::spawn_blocking(move || tracing_guard.shutdown()).await;
            return ExitCode::FAILURE;
        }
    };

    let server = McpServer::with_metrics(client, metrics).with_runtime_config(runtime_config);

    let result = match cli.command.unwrap_or(Command::Stdio(StdioArgs::default())) {
        Command::Stdio(args) => {
            let api_key = args.api_key.or(cli.api_key);
            run_stdio(server, api_key).await
        }
        Command::Http(args) => {
            let http_config = HttpServerConfig {
                bind: args.bind,
                oauth_issuer: args.oauth_issuer,
                public_url: args.public_url,
                metrics_token: args.metrics_token,
                allowed_origins: parse_allowed_origins(args.allowed_origins.as_deref()),
                max_inflight: args.max_inflight.max(1),
                openai_apps_challenge: args.openai_apps_challenge,
            };
            run_http(server, http_config).await
        }
        Command::Check(_) => unreachable!("handled above"),
    };

    // Flush and shut down OTLP span exporter cleanly before process exit (no-op when disabled).
    let _ = tokio::task::spawn_blocking(move || tracing_guard.shutdown()).await;

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("dacrel-mcp: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run_check(api_url: &str, timeout: std::time::Duration, api_key: Option<&str>) -> ExitCode {
    let client = match ApiClient::new(api_url, timeout) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("dacrel-mcp check: failed to initialize HTTP client: {err}");
            return ExitCode::FAILURE;
        }
    };

    let mut failed = false;

    let health = client.probe_health(timeout, None).await;
    if health.ok {
        println!("api:     ok ({api_url})");
    } else {
        let reason = health
            .error
            .or_else(|| health.status.map(|s| format!("HTTP {s}")))
            .unwrap_or_else(|| "unreachable".to_string());
        eprintln!("api:     FAIL ({api_url}) — {reason}");
        return ExitCode::FAILURE;
    }

    match client.list_sources(None, None).await {
        Ok(resp) => {
            let count = resp
                .data
                .get("sources")
                .or_else(|| resp.data.get("datasets"))
                .and_then(serde_json::Value::as_array)
                .map(Vec::len);
            match count {
                Some(n) => println!("sources: ok ({n} public corpora)"),
                None => println!("sources: ok"),
            }
        }
        Err(err) => {
            eprintln!("sources: FAIL — {}", err.to_tool_message());
            failed = true;
        }
    }

    match api_key.map(str::trim).filter(|k| !k.is_empty()) {
        Some(key) => match client.account_balance(Some(key), None).await {
            Ok(resp) => {
                let bal = resp
                    .data
                    .get("balance_micro")
                    .and_then(serde_json::Value::as_i64);
                let currency = resp
                    .data
                    .get("currency")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("EUR");
                match bal {
                    Some(micro) => {
                        let units = micro as f64 / 1_000_000.0;
                        println!("auth:    ok (balance: {units:.4} {currency})");
                    }
                    None => println!("auth:    ok"),
                }
            }
            Err(err) => {
                eprintln!("auth:    FAIL — {}", err.to_tool_message());
                failed = true;
            }
        },
        None => {
            println!(
                "auth:    not set (set DACREL_API_KEY for local stdio, or use OAuth at https://mcp.dacrel.com/mcp)"
            );
        }
    }

    if failed {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
