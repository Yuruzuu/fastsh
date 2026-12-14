mod builtins_code;
mod builtins_text;
mod diff;
mod digest;
mod encoding;
mod install;
mod metrics;
mod output;
mod verbatim;
#[cfg(target_os = "macos")]
#[path = "runner_macos.rs"]
mod runner;
#[cfg(windows)]
#[path = "runner_win.rs"]
mod runner;
mod session;
mod shell;
mod ui;
mod web;
mod workspace_cache;

use std::io::Read;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use clap::{Parser, Subcommand};
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, ServerCapabilities, ServerConfig};
use rmcp::{schemars, tool, tool_handler, tool_router, ErrorData as McpError, ServerHandler, ServiceExt};
use serde::Deserialize;

use session::SessionManager;
use shell::BatchJob;

#[derive(Parser)]
#[command(name = "fastsh", version, about = "Fast native command runner & MCP server")]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a single POSIX/bash command in-process (or isolated external process)
    Run {
        /// Command string to execute
        cmd: String,
        /// Working directory
        #[arg(long)]
        cwd: Option<String>,
        /// Timeout in milliseconds
        #[arg(long)]
        timeout_ms: Option<u64>,
    },
    /// Run multiple independent commands in parallel across CPU threads
    Batch {
        /// Commands to run in parallel
        cmds: Vec<String>,
        /// Default working directory for all jobs
        #[arg(long)]
        cwd: Option<String>,
        /// Maximum parallel concurrency (default: CPU count, capped at 32)
        #[arg(long)]
        max_concurrency: Option<usize>,
        /// Default per-job timeout in milliseconds
        #[arg(long)]
        timeout_ms: Option<u64>,
        /// Read JSON array of strings or {cmd, cwd?, timeout_ms?} objects from stdin
        #[arg(long)]
        stdin: bool,
    },
    /// Profile command latency and check tools on PATH
    Doctor,
    /// Auto-configure fastsh for installed AI coding agents
    Install {
        /// Preview detected agents and target config paths without modifying files
        #[arg(long)]
        dry_run: bool,
        /// Optional safety fence directory passed as `--root` in generated MCP configs
        #[arg(long)]
        root: Option<String>,
        /// Also write concise fastsh usage rules and enforcement hooks for detected agents
        #[arg(long)]
        with_rules: bool,
        /// Skip installing PreToolUse enforcement hooks when using --with-rules
        #[arg(long)]
        no_hooks: bool,
        /// Hook strictness: `strict` blocks every native shell call; `lookup` blocks only
        /// read-only lookups (rg, grep, find, cat, ls, ...) so they get batched through fastsh.
        /// Default: strict on Windows, lookup elsewhere.
        #[arg(long)]
        hook_mode: Option<String>,
    },
    /// Remove fastsh from detected AI coding agent configs
    Uninstall {
        /// Preview changes without modifying files
        #[arg(long)]
        dry_run: bool,
    },
    /// Evaluate a PreToolUse hook payload from stdin for antigravity, claude-code, or zcode
    Hook {
        /// Target agent host: antigravity, claude-code, or zcode
        host: String,
        /// `strict` (default) or `lookup`; FASTSH_HOOK_MODE overrides
        #[arg(long)]
        mode: Option<String>,
    },
    /// Start MCP stdio server
    Mcp {
        /// Restrict file mutations and cwd inside this root directory (also reads FASTSH_ROOT)
        #[arg(long)]
        root: Option<String>,
    },
    /// Print instant measured efficiency & health summary from the local ledger
    Stats {
        /// Rolling window: 24h, 7d, or all
        #[arg(long, default_value = "24h")]
        window: String,
        /// Output machine-readable JSON snapshot
        #[arg(long)]
        json: bool,
    },
    /// Launch local zero-dependency web dashboard on 127.0.0.1
    Ui {
        /// Port to bind on 127.0.0.1 (0 picks an ephemeral port)
        #[arg(long, default_value_t = 0)]
        port: u16,
        /// Print URL instead of opening the browser
        #[arg(long)]
        no_open: bool,
        /// Open in regular browser tab instead of compact app window
        #[arg(long)]
        browser: bool,
    },
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StdinBatchItem {
    Cmd(String),
    Obj {
        cmd: String,
        cwd: Option<String>,
        timeout_ms: Option<u64>,
    },
}

// Tool schemas are sent with every model call, so field docs stay short and rarely used
// knobs are `#[schemars(skip)]`: still accepted, just not advertised.

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct RunArgs {
    /// Shell command
    cmd: String,
    /// Working directory
    cwd: Option<String>,
    /// Timeout (ms)
    timeout_ms: Option<u64>,
    /// Fold repetitive build/test output
    compact: Option<bool>,
    /// Literal output, overrides compact
    verbatim: Option<bool>,
    /// Output cap in bytes (default 16384, 0 = none)
    max_output_bytes: Option<usize>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct BatchJobArg {
    /// Job id, for `after` and `$OUT_<id>`
    id: Option<String>,
    /// Shell command
    cmd: String,
    #[schemars(skip)]
    cwd: Option<String>,
    #[schemars(skip)]
    timeout_ms: Option<u64>,
    /// Job ids that must succeed first
    after: Option<Vec<String>>,
    #[schemars(skip)]
    after_any: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct RunBatchArgs {
    /// Independent commands
    cmds: Option<Vec<String>>,
    /// Commands with ids and `after` dependencies
    jobs: Option<Vec<BatchJobArg>>,
    /// Working directory for all commands
    cwd: Option<String>,
    /// Per-command timeout (ms)
    timeout_ms: Option<u64>,
    #[schemars(skip)]
    max_concurrency: Option<usize>,
    /// Total output cap in bytes (default 8800, 0 = none)
    max_output_bytes: Option<usize>,
    /// Fold repetitive build/test output
    compact: Option<bool>,
    /// Literal output, overrides compact
    verbatim: Option<bool>,
    #[schemars(skip)]
    fail_fast: Option<bool>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct SessionArgs {
    /// start, read, write or kill
    action: String,
    /// Session id from start
    id: Option<String>,
    /// Command to start
    cmd: Option<String>,
    /// Working directory
    cwd: Option<String>,
    /// Text to send (write)
    input: Option<String>,
    /// How long read/write wait for output (ms, max 10000)
    wait_ms: Option<u64>,
    /// Regex or `port:N` to wait for
    wait_for: Option<String>,
    /// Max wait for `wait_for` (ms, default 10000, max 30000)
    timeout_ms: Option<u64>,
}

/// Strips JSON-schema noise that costs tokens on every model call without telling the model
/// anything: the `$schema` URL, `null` in optional fields' types, and integer `format` /
/// `minimum: 0` annotations.
fn slim_schema(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            map.remove("$schema");
            let non_null_types = match map.get("type") {
                Some(serde_json::Value::Array(types)) => Some(
                    types
                        .iter()
                        .filter(|t| t.as_str() != Some("null"))
                        .cloned()
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            };
            if let Some(mut types) = non_null_types {
                let slimmed = if types.len() == 1 {
                    types.remove(0)
                } else {
                    serde_json::Value::Array(types)
                };
                map.insert("type".to_string(), slimmed);
            }
            if map.get("type").and_then(|t| t.as_str()) == Some("integer") {
                map.remove("format");
                if map.get("minimum").and_then(|m| m.as_u64()) == Some(0) {
                    map.remove("minimum");
                }
            }
            for child in map.values_mut() {
                slim_schema(child);
            }
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(slim_schema),
        _ => {}
    }
}

#[derive(Clone)]
struct FastshMcp {
    tool_router: ToolRouter<Self>,
    sessions: Arc<SessionManager>,
    root: Option<PathBuf>,
    run_max_output_bytes: usize,
    batch_max_output_bytes: usize,
    client_name: Arc<OnceLock<String>>,
}

impl FastshMcp {
    fn new(root: Option<PathBuf>) -> Self {
        let mut tool_router = Self::tool_router();
        for route in tool_router.map.values_mut() {
            let mut schema = serde_json::Value::Object((*route.attr.input_schema).clone());
            slim_schema(&mut schema);
            if let serde_json::Value::Object(slimmed) = schema {
                route.attr.input_schema = Arc::new(slimmed);
            }
        }
        Self {
            tool_router,
            sessions: Arc::new(SessionManager::new()),
            root,
            run_max_output_bytes: output::configured_max_output_bytes(output::DEFAULT_RUN_MAX_OUTPUT_BYTES),
            batch_max_output_bytes: output::configured_max_output_bytes(output::DEFAULT_BATCH_MAX_OUTPUT_BYTES),
            client_name: Arc::new(OnceLock::new()),
        }
    }

    fn client(&self) -> String {
        self.client_name
            .get()
            .cloned()
            .unwrap_or_else(|| metrics::resolve_mcp_client(""))
    }
}

#[tool_router]
impl FastshMcp {
    #[tool(description = "Run one shell command. POSIX sh syntax (pipes, &&, ||, redirects, globs) but no if/for/while or functions: use xargs, several commands, or /bin/sh -c '...'. rg, grep, fd, find, ls, cat, head, tail, wc, sort, uniq, sed, awk, jq, cut, tr, diff, xargs, stat and du run in-process; `outline FILE` lists a file's definitions, `slice FILE:A-B` prints lines A-B. `fetch URL` reads a web page (cached 1 h); repeat it with --find TEXT, --section NAME or --lines A-B to read parts. Other programs run normally.")]
    async fn run(&self, Parameters(args): Parameters<RunArgs>) -> Result<CallToolResult, McpError> {
        let cap = args.max_output_bytes.unwrap_or(self.run_max_output_bytes);
        let compact = args.compact.unwrap_or(false);
        match shell::run_command_with_root(
            &args.cmd,
            args.cwd.as_deref(),
            args.timeout_ms,
            self.root.as_deref(),
        )
        .await
        {
            Ok(out) => {
                let measured = if args.verbatim == Some(true) {
                    verbatim::run(&out, cap)
                } else {
                    output::format_capped_run_measured(&out, cap, compact)
                };
                if metrics::metrics_enabled() {
                    let ev = metrics::build_run_event(
                        &self.client(),
                        "run",
                        &args.cmd,
                        args.cwd.as_deref(),
                        &out,
                        &measured,
                    );
                    metrics::record_event_async(ev);
                }
                if out.exit_code != 0 {
                    Ok(CallToolResult::error(vec![ContentBlock::text(measured.text)]))
                } else {
                    Ok(CallToolResult::success(vec![ContentBlock::text(measured.text)]))
                }
            }
            Err(e) => Ok(CallToolResult::error(vec![ContentBlock::text(format!(
                "{e}\n[0ms · error]"
            ))])),
        }
    }

    #[tool(description = "Run several commands in one call (same shell as `run`); independent ones run in parallel. Use this instead of separate calls whenever you need more than one lookup. Example: {\"cwd\": \"/repo\", \"cmds\": [\"git status -s\", \"rg -c TODO src\"]}. For dependent steps use jobs: [{\"id\": \"a\", \"cmd\": \"rg -l TODO src\"}, {\"cmd\": \"echo \\\"$OUT_a\\\" | wc -l\", \"after\": [\"a\"]}] ($OUT_a is job a's output, $FILE_a a file holding it). Output over the cap is trimmed and saved in full to a file whose path is shown.")]
    async fn run_batch(
        &self,
        Parameters(args): Parameters<RunBatchArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut jobs: Vec<BatchJob> = Vec::new();
        if let Some(cmds) = args.cmds {
            for c in cmds {
                jobs.push(BatchJob {
                    id: None,
                    cmd: c,
                    cwd: args.cwd.clone(),
                    timeout_ms: args.timeout_ms,
                    after: Vec::new(),
                    after_any: Vec::new(),
                });
            }
        }
        if let Some(obj_jobs) = args.jobs {
            for j in obj_jobs {
                jobs.push(BatchJob {
                    id: j.id,
                    cmd: j.cmd,
                    cwd: j.cwd.or_else(|| args.cwd.clone()),
                    timeout_ms: j.timeout_ms.or(args.timeout_ms),
                    after: j.after.unwrap_or_default(),
                    after_any: j.after_any.unwrap_or_default(),
                });
            }
        }
        if jobs.is_empty() {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "provide `cmds` or `jobs` (must not be empty)\n[0ms · error]",
            )]));
        }
        let budget = args.max_output_bytes.unwrap_or(self.batch_max_output_bytes);
        let compact = args.compact.unwrap_or(false);
        let fail_fast = args.fail_fast.unwrap_or(false);
        let batch_out = shell::run_batch_with_opts(
            jobs.clone(),
            args.max_concurrency,
            self.root.as_deref(),
            fail_fast,
        )
        .await;
        let measured = if args.verbatim == Some(true) {
            verbatim::batch(&batch_out, &jobs, budget)
        } else {
            output::format_budgeted_batch_measured(&batch_out, &jobs, budget, compact)
        };
        if metrics::metrics_enabled() {
            let ev = metrics::build_batch_event(&self.client(), "batch", &jobs, &batch_out, &measured);
            metrics::record_event_async(ev);
        }
        let all_failed = !batch_out.results.is_empty()
            && batch_out.results.iter().all(|r| match r {
                Ok(o) => o.exit_code != 0,
                Err(_) => true,
            });
        if all_failed {
            Ok(CallToolResult::error(vec![ContentBlock::text(measured.text)]))
        } else {
            Ok(CallToolResult::success(vec![ContentBlock::text(measured.text)]))
        }
    }

    #[tool(description = "Run a background process such as a dev server, watcher or REPL. action=start with cmd (plus wait_for, a regex or port:N, to return once it is ready) gives an id; then read, write (with input) or kill with that id.")]
    async fn session(
        &self,
        Parameters(args): Parameters<SessionArgs>,
    ) -> Result<CallToolResult, McpError> {
        let t0 = Instant::now();
        let action_name = args.action.clone();
        let action_cwd = args.cwd.clone();
        let sessions = self.sessions.clone();
        let root = self.root.clone();
        let res = tokio::task::spawn_blocking(move || {
            match args.action.as_str() {
                "start" => {
                    let cmd = args
                        .cmd
                        .as_deref()
                        .ok_or_else(|| "session start requires `cmd`".to_string())?;
                    sessions.start_with_root_opts(
                        cmd,
                        args.cwd.as_deref(),
                        root.as_deref(),
                        args.wait_for.as_deref(),
                        args.timeout_ms.or(args.wait_ms),
                    )
                }
                "read" => {
                    let id = args
                        .id
                        .as_deref()
                        .ok_or_else(|| "session read requires `id`".to_string())?;
                    sessions.read_opts(id, args.wait_ms, args.wait_for.as_deref(), args.timeout_ms)
                }
                "write" => {
                    let id = args
                        .id
                        .as_deref()
                        .ok_or_else(|| "session write requires `id`".to_string())?;
                    let input = args
                        .input
                        .as_deref()
                        .ok_or_else(|| "session write requires `input`".to_string())?;
                    sessions.write_opts(
                        id,
                        input,
                        args.wait_ms,
                        args.wait_for.as_deref(),
                        args.timeout_ms,
                    )
                }
                "kill" => {
                    let id = args
                        .id
                        .as_deref()
                        .ok_or_else(|| "session kill requires `id`".to_string())?;
                    sessions.kill(id)
                }
                other => Err(format!(
                    "unknown session action '{other}' (expected start, read, write, or kill)"
                )),
            }
        })
        .await;

        let elapsed_ms = t0.elapsed().as_millis() as u64;
        let record_metrics = metrics::metrics_enabled();
        match res {
            Ok(Ok(text)) => {
                if record_metrics {
                    let ev = metrics::build_session_event(
                        &self.client(),
                        &action_name,
                        action_cwd.as_deref(),
                        elapsed_ms,
                        text.len() as u64,
                        false,
                    );
                    metrics::record_event_async(ev);
                }
                Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
            }
            Ok(Err(err)) => {
                let msg = format!("{err}\n[0ms · error]");
                if record_metrics {
                    let ev = metrics::build_session_event(
                        &self.client(),
                        &action_name,
                        action_cwd.as_deref(),
                        elapsed_ms,
                        msg.len() as u64,
                        true,
                    );
                    metrics::record_event_async(ev);
                }
                Ok(CallToolResult::error(vec![ContentBlock::text(msg)]))
            }
            Err(e) => {
                let msg = format!("session task error: {e}\n[0ms · error]");
                if record_metrics {
                    let ev = metrics::build_session_event(
                        &self.client(),
                        &action_name,
                        action_cwd.as_deref(),
                        elapsed_ms,
                        msg.len() as u64,
                        true,
                    );
                    metrics::record_event_async(ev);
                }
                Ok(CallToolResult::error(vec![ContentBlock::text(msg)]))
            }
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for FastshMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
            "Fast local shell. Put independent commands in one `run_batch` call.",
        )
    }

    async fn initialize(
        &self,
        request: rmcp::model::InitializeRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<rmcp::model::InitializeResult, McpError> {
        let _ = self
            .client_name
            .set(metrics::resolve_mcp_client(&request.client_info.name));
        context.peer.set_peer_info(request.clone());
        self.negotiate_initialize(&request)
    }
}

fn resolve_cli_root(root_flag: Option<String>) -> anyhow::Result<Option<PathBuf>> {
    if let Some(r) = root_flag {
        return Ok(Some(shell::resolve_root_dir(&r)?));
    }
    match std::env::var("FASTSH_ROOT") {
        Ok(val) => Ok(Some(shell::resolve_root_dir(&val)?)),
        Err(_) => Ok(None),
    }
}

fn main() -> anyhow::Result<()> {
    if std::env::args_os().len() == 1 && ui::launched_by_explorer_double_click() {
        if ui::spawn_detached_ui().is_ok() {
            return Ok(());
        }
        ui::hide_console_window();
        ui::run_ui_server(0, false, false, None)?;
        return Ok(());
    }

    let cli = Cli::parse();
    let Some(cmd) = cli.command else {
        use clap::CommandFactory;
        Cli::command().print_help()?;
        println!();
        return Ok(());
    };

    match cmd {
        Commands::Hook { host, mode } => match install::run_hook(&host, mode.as_deref()) {
            Ok(out) => {
                println!("{out}");
                Ok(())
            }
            Err(e) => {
                eprintln!("hook error: {e}");
                std::process::exit(1);
            }
        },
        Commands::Install {
            dry_run,
            root,
            with_rules,
            no_hooks,
            hook_mode,
        } => {
            match install::run_install_opts(
                dry_run,
                root.as_deref(),
                with_rules,
                no_hooks,
                hook_mode.as_deref(),
            ) {
                Ok(msg) => println!("{msg}"),
                Err(e) => {
                    eprintln!("install error: {e}");
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        Commands::Uninstall { dry_run } => {
            match install::run_uninstall(dry_run) {
                Ok(msg) => println!("{msg}"),
                Err(e) => {
                    eprintln!("uninstall error: {e}");
                    std::process::exit(1);
                }
            }
            Ok(())
        }
        Commands::Stats { window, json } => {
            let events = metrics::read_events_from_path(&metrics::metrics_path());
            let agents = install::inspect_agent_status();
            let snap = metrics::aggregate(
                &events,
                metrics::TimeWindow::parse(&window),
                None,
                None,
                agents,
                metrics::now_unix_ms(),
            );
            if json {
                println!("{}", serde_json::to_string_pretty(&snap)?);
            } else {
                print!("{}", metrics::format_stats_cli(&snap));
            }
            Ok(())
        }
        Commands::Ui {
            port,
            no_open,
            browser,
        } => {
            ui::run_ui_server(port, no_open, browser, None)?;
            Ok(())
        }
        Commands::Run {
            cmd,
            cwd,
            timeout_ms,
        } => {
            // One-shot CLI command exits immediately; avoid starting background directory watchers.
            workspace_cache::global().set_enabled(false);
            let resolved_root = resolve_cli_root(None)?;
            let out = if let Some(direct) = shell::try_run_direct_sync(
                &cmd,
                cwd.as_deref(),
                timeout_ms,
                resolved_root.as_deref(),
            )? {
                direct
            } else {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(shell::run_command_with_root(
                        &cmd,
                        cwd.as_deref(),
                        timeout_ms,
                        resolved_root.as_deref(),
                    ))?
            };
            let formatted_text = out.format_output();
            if metrics::metrics_enabled() {
                let measured = output::FormattedOutput {
                    text: formatted_text.clone(),
                    raw_bytes: out.stdout.len() + out.stderr.len(),
                    sent_bytes: formatted_text.len(),
                    spilled: false,
                };
                metrics::record_event(&metrics::build_run_event(
                    "cli",
                    "cli",
                    &cmd,
                    cwd.as_deref(),
                    &out,
                    &measured,
                ));
            }
            println!("{formatted_text}");
            if out.exit_code != 0 {
                std::process::exit(out.exit_code);
            }
            Ok(())
        }
        async_cmd => tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(async_main(async_cmd)),
    }
}

async fn async_main(cmd: Commands) -> anyhow::Result<()> {
    match cmd {
        Commands::Batch {
            cmds,
            cwd,
            max_concurrency,
            timeout_ms,
            stdin,
        } => {
            let resolved_root = resolve_cli_root(None)?;
            let mut jobs = Vec::new();
            if stdin {
                let mut raw = String::new();
                std::io::stdin().read_to_string(&mut raw)?;
                let items: Vec<StdinBatchItem> = serde_json::from_str(&raw)?;
                for item in items {
                    match item {
                        StdinBatchItem::Cmd(c) => jobs.push(BatchJob {
                            id: None,
                            cmd: c,
                            cwd: cwd.clone(),
                            timeout_ms,
                            after: Vec::new(),
                            after_any: Vec::new(),
                        }),
                        StdinBatchItem::Obj {
                            cmd,
                            cwd: item_cwd,
                            timeout_ms: item_timeout,
                        } => jobs.push(BatchJob {
                            id: None,
                            cmd,
                            cwd: item_cwd.or_else(|| cwd.clone()),
                            timeout_ms: item_timeout.or(timeout_ms),
                            after: Vec::new(),
                            after_any: Vec::new(),
                        }),
                    }
                }
            }
            for c in cmds {
                jobs.push(BatchJob {
                    id: None,
                    cmd: c,
                    cwd: cwd.clone(),
                    timeout_ms,
                    after: Vec::new(),
                    after_any: Vec::new(),
                });
            }
            if jobs.is_empty() {
                anyhow::bail!("no batch jobs provided");
            }
            let batch_out = shell::run_batch_with_root(jobs.clone(), max_concurrency, resolved_root.as_deref()).await;
            let formatted_text = batch_out.format_output(&jobs);
            if metrics::metrics_enabled() {
                let measured = output::FormattedOutput {
                    text: formatted_text.clone(),
                    raw_bytes: formatted_text.len(),
                    sent_bytes: formatted_text.len(),
                    spilled: false,
                };
                metrics::record_event(&metrics::build_batch_event(
                    "cli",
                    "batch",
                    &jobs,
                    &batch_out,
                    &measured,
                ));
            }
            println!("{formatted_text}");
            let mut exit_code = 0i32;
            for r in &batch_out.results {
                match r {
                    Ok(run) if run.timed_out => {
                        exit_code = 124;
                        break;
                    }
                    Ok(run) if run.exit_code != 0 && exit_code == 0 => {
                        exit_code = run.exit_code;
                    }
                    Err(_) if exit_code == 0 => {
                        exit_code = 1;
                    }
                    _ => {}
                }
            }
            if exit_code != 0 {
                std::process::exit(exit_code);
            }
        }
        Commands::Doctor => {
            println!("{}", session::run_doctor().await);
        }
        Commands::Mcp { root } => {
            let resolved_root = resolve_cli_root(root)?;
            let service = FastshMcp::new(resolved_root)
                .serve(rmcp::transport::stdio())
                .await?;
            let served = service.waiting().await;
            // Tool metrics are written in the background; land the last ones before exiting.
            let _ = tokio::task::spawn_blocking(|| {
                metrics::flush_queued_events(std::time::Duration::from_millis(500))
            })
            .await;
            served?;
        }
        Commands::Run { .. }
        | Commands::Hook { .. }
        | Commands::Install { .. }
        | Commands::Uninstall { .. }
        | Commands::Stats { .. }
        | Commands::Ui { .. } => unreachable!("handled cleanly before runtime startup"),
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_schemas_stay_slim_and_hidden_knobs_still_parse() {
        let server = FastshMcp::new(None);
        let tools = server.tool_router.list_all();
        assert_eq!(tools.len(), 3);
        for tool in tools.iter().filter(|t| t.name == "run" || t.name == "run_batch") {
            assert!(tool.input_schema["properties"]["verbatim"].is_object());
        }
        let schemas = serde_json::to_string(&tools.iter().map(|t| &t.input_schema).collect::<Vec<_>>()).unwrap();
        assert!(!schemas.contains("\"null\""), "{schemas}");
        assert!(!schemas.contains("$schema") && !schemas.contains("\"format\""), "{schemas}");
        for hidden in ["fail_fast", "max_concurrency", "after_any"] {
            assert!(!schemas.contains(hidden), "{hidden} advertised: {schemas}");
        }
        // Every model call carries this list; keep it from creeping back up.
        let listed: usize = tools.iter().map(|t| serde_json::to_string(t).unwrap().len()).sum();
        assert!(listed < 3_500, "tool list grew to {listed} bytes");

        // Unadvertised knobs are still honoured when a caller sends them.
        let args: RunBatchArgs = serde_json::from_value(serde_json::json!({
            "cmds": ["true"], "fail_fast": true, "max_concurrency": 2,
            "jobs": [{"cmd": "true", "cwd": "/tmp", "timeout_ms": 5, "after_any": ["a"]}]
        }))
        .unwrap();
        assert_eq!((args.fail_fast, args.max_concurrency), (Some(true), Some(2)));
        let job = &args.jobs.unwrap()[0];
        assert_eq!((job.cwd.as_deref(), job.timeout_ms), (Some("/tmp"), Some(5)));
        assert_eq!(job.after_any.as_deref(), Some(&["a".to_string()][..]));
    }

    #[test]
    fn mcp_output_cap_passes_small_and_saves_large() {
        let small = "hello\nworld\n".to_string();
        assert_eq!(output::cap_mcp_output(small.clone(), 32_768), small);
        assert_eq!(output::cap_mcp_output("x".repeat(50_000), 0).len(), 50_000);

        let large: String = (0..1000).map(|i| format!("LINE_{i:04}_ABCDEFGHIJKLMNOPQRSTUVWXYZ\n")).collect();
        let total = large.len();
        assert!(total > 32_768);
        let capped = output::cap_mcp_output(large.clone(), 32_768);
        assert!(capped.len() <= 32_768 && capped.len() < total);
        assert!(capped.contains("LINE_0000_"));
        assert!(capped.contains("LINE_0999_"));
        assert!(capped.contains("output capped:"));

        let marker = "full output saved to: ";
        let start = capped.find(marker).unwrap() + marker.len();
        let end = capped[start..].find(" — inspect").unwrap() + start;
        let saved_path = PathBuf::from(&capped[start..end]);
        assert_eq!(std::fs::read_to_string(&saved_path).unwrap(), large);
        let _ = std::fs::remove_file(&saved_path);
    }

    #[test]
    fn mcp_schema_has_zero_anyof_and_keeps_three_tools() {
        let srv = FastshMcp::new(None);
        let tools = srv.tool_router.list_all();
        assert_eq!(tools.len(), 3);
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
        assert_eq!(names, vec!["run", "run_batch", "session"]);
        let raw = serde_json::to_string(&tools).unwrap();
        assert!(!raw.contains("\"anyOf\""), "schema must not use anyOf for Gemini/Antigravity compatibility");
        assert!(!raw.contains("\"oneOf\""), "schema must not use oneOf for Gemini/Antigravity compatibility");
    }

    #[test]
    fn empty_root_is_rejected() {
        assert!(resolve_cli_root(Some("".to_string())).is_err());
        assert!(resolve_cli_root(Some("   ".to_string())).is_err());
    }
}
