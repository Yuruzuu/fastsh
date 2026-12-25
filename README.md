# fastsh

**FastSH 2.0.3 for macOS and Windows** runs shell commands, searches source code, and manages background processes through three MCP tools.

On a Mac, start with the [macOS source build](#macos-source-build). The Windows benchmarks below measure the Windows runner.

---

## Fork features · 2.0.3

Both branches keep short MCP responses, literal output and multi-symbol Luau reads. To keep these fork features, build from source with `cargo build --release --locked`. Follow the [macOS instructions](#macos-source-build) on a Mac. On Windows, `fastsh update` downloads upstream releases and can replace these fork features.

- Write Bash loops, functions, arrays and conditionals directly. Unsupported scripts can be routed to a compatible shell before execution. Use `./name` for an executable in the current directory.
- Use `$(<version.txt)` to read a file in Bash and `./build.sh` to run a local script. In scripts and pipes, `ls` prints plain names and `diff` uses the classic format by default.
- For automation, use `fastsh run --json "echo ok"`, `fastsh batch --json "echo one" "echo two"` or `fastsh doctor --json`. A failed command still sets the process exit code. For binary data, pipe plain `run` output directly to a file.
- Use `slice Player.luau#Jump,Run` to read two methods in order. Qualified names such as `slice src/main.rs#FastshMcp::new` can locate members in larger files.
- If a large result says `@3`, use `slice @3:1-40` or `rg -n ERROR @3` on the same server. Handles are read-only. Use the handle returned by the current process.
- If an Antigravity call returns `NOT FINISHED`, keep the session ID. Call `session` with `{"action":"read","id":"s1","wait_for":"@exit","timeout_ms":170000}` using that ID. Repeating the original command can duplicate its effects.
- Batches keep the 8,800-byte default. Single calls use 8,800 or 16,384 bytes depending on the client. Ask for a larger `max_output_bytes` when you need more.

## Why AI Agents Are Slow on Windows

AI coding agents are significantly slower on Windows than on Linux for two direct technical reasons:

1. **Every command starts a new shell process.** Each tool call launches a new PowerShell or Git Bash process from scratch. OS process creation, Windows Defender scanning, and shell startup add **~150 ms+** of delay before any command executes, repeated for every single command.
2. **Agents keep waiting after a command finishes.** Even when a command completes in milliseconds, if a spawned background process leaves stdout or stderr open, the agent does not receive an EOF signal. It waits until the shell hits its maximum timeout and closes (`25–60 s`).

## How `fastsh` Fixes These Problems

Instead of spawning a new Windows shell for every tool call, your AI agent sends its commands to a single already-running program: **`fastsh`**. Because `fastsh` stays open from the start, per-command shell startup is eliminated completely, and the agent is notified the instant each command finishes with its output ready — eliminating `25–60 s` pipe-hang stalls and seconds of repeated startup delay per task.

- **Built-in commands** Common developer tools (`rg`, `fd`, `awk`, `jq`, `sed`, `diff`, `outline`, `slice`, `date`, `hostname`, `whoami`, `printenv`, `time`, `fetch`, …) execute directly inside `fastsh` with a live-invalidated **64 MB RAM cache** — zero child processes spawned. For example, `outline --match 'fn run_' src` lists matching Rust function declarations with their paths and line numbers.
- **Instant command/tool completion:** As soon as a command exits, `fastsh` returns its output to the agent immediately. If an external command leaves background child pipes open, `fastsh` closes those handles after **150 ms** instead of waiting out a `25–60 s` timeout.
- **Parallel batch execution:** Agents can send **10–15 independent commands in a single `run_batch` call**, returning all results together instead of spawning a shell per command and avoiding extra LLM round-trips.
- **Lower cost per task with `smart_digest`:** Suppose an agent only needs Chapter 6 of a research paper. Stock web fetches pull the entire page, exceed the inline cutoff (`10 KB` in Antigravity), write to a temp output file, and force the agent to read through it across multiple follow-up calls. `fastsh` returns a compact structural map under `8.8 KB` inline so the agent reads the exact section it needs directly.

![Antigravity and Claude Code side-by-side comparison with fastsh](docs/showcase.gif)

*Recorded side-by-side runs of the same 22-check Windows 11 benchmark, sped up to ~10 s: Antigravity drops from 61.5 s to 28.7 s wall time (38.0 s → 2.0 s tools), and the Claude Code app drops from 32.7 s to 19.6 s wall time (12.5 s → 0.72 s tools).*

---

## It's.. Really Really Fast. Take a look at the benchmarks.

### 1. Command & Microprocess Speed (up to ~3,730× faster)

![fastsh v1.4 vs stock Windows PowerShell 5.1 — 50 micro-commands in slow-mo and 1x real time](docs/benchmark-micro-50.gif)

*50 mixed micro-commands (`echo`, `pwd`, `basename`, `dirname`, `test`, `true`, `hostname`, `whoami`, `date`, `$(( ))` × 5): Stock PowerShell 5.1 runs first at `1×` real time (`6.34 s` total, `126.7 ms/cmd` avg), then `fastsh` sweeps all 50 built-ins in **`1.70 ms`** (`0.034 ms/cmd` avg, shown in `2,000×` slow-mo → **`~3,730× faster`**; `8.03 ms` / `789×` across 50 separate sequential MCP `run` calls).*

![fastsh v1.4 vs stock Windows PowerShell 5.1 — 6 real-world workloads live benchmark](docs/benchmark-v1.4.gif)

*Live Windows 11 run across 6 real-world workloads (`7,134`-file `django/django`, `60k`-line logs, `outline --match`, and `worker_boot.py`): **`176×` faster** overall (`40.12 s → 228 ms`, `100×` excluding the `25 s` pipe stall), up to **`1,048×`** on warm cached repo search.*

| Workload | Stock Windows | `fastsh` | Speedup |
| --- | ---: | ---: | --- |
| Tiny command (`echo ok`, median of 5) | `106.5 ms` *(PowerShell 5.1)* | **`0.03 ms`** | **`~3,500× faster`** |
| 60k-line log analytics (`awk`, 24 files) | Python subprocess | **`28.5 ms`** (`25.9 ms` warm) | Zero interpreter startup |
| Multi-pattern search (`7,134` files, `rg --counts`) | 6 separate passes | **`99.5 ms`** (`6.6 ms` warm) | Single walk (`~15×` faster warm in RAM cache) |
| 6× parallel `rg` (`7,134` files, `run_batch`) | 6 shell spawns | **`107.4 ms → 7.5 ms`** | **~14× warm cache speedup** (zero-syscall hits) |
| Orphaned background-child pipe stall | `25 s – 60 s` pipe-EOF stall | **`75–99 ms`** (`241 ms` in 8-job batch) | **Zero hangs** (IOCP + 150 ms pipe close) |

### 2. Real AI Agents: up to 2.9× sooner, up to 48% cheaper

Many checks at once, big logs, web pages, and a program that keeps its output open: this is the work `fastsh` was built for. Recorded runs of one such job (`django/django` inventory and symbol counts, 60k log lines, an orphaned background child, 8 live Rust doc pages; v1.1.0, 22 of 22 checks passed):

| Agent | Wall Time | Tool Exec Time | Calls / Turns | Savings |
| --- | ---: | ---: | ---: | --- |
| **Antigravity IDE** | `61.5 s →` **`20.9 s`** (**2.9×**) | `38.0 s →` **`1.0 s`** (**38×**) | `12 calls →` **`1 batch`** | `4.1 KB` inline payload (zero spill) |
| **Claude Code CLI** | `39.1 s →` **`21.3 s`** (**1.8×**) | `25.2 s →` **`0.75 s`** (**34×**) | `11 calls →` **`2 calls`** | **`$0.43 → $0.22` (`-48%` API spend)** |
| **Claude Desktop** | `31.6 s →` **`18.9 s`** (**1.7×**) | `12.6 s →` **`0.72 s`** (**18×**) | `5 turns →` **`3 turns`** | `-40%` wall time |

**Again with v2.0 and the Claude Code of December 2026:** 32 pairs of the same kind of job, all 64 answers right. `fastsh` was sooner in **25 of 32** and needed **694 s instead of 1,007 s** in total (**31% less**). In two pairs Git Bash waited two minutes for input that never came. `fastsh` never waits there. The other 30 were 7% sooner. The price was close this time (5% higher with `fastsh`).

On small everyday tasks (read a file, fix a bug, run a test) an agent is about as quick with either, and `fastsh` cost 18% more there. All numbers are in [`BENCHMARKS.md`](BENCHMARKS.md#ordinary-tasks-and-newer-versions-v200-december-2026).

See [`BENCHMARKS.md`](BENCHMARKS.md) for reproducible commands, recorded video runs, and footnotes.

---

## Built-In Utilities That Reduce Context & API Cost

Use `outline src/main.rs` to find definitions, then read only the lines you need.

| Command | Result |
| --- | --- |
| `slice src/main.rs:1-8,20-25` | Returns both ranges in order after decoding the file once. |
| `slice src/main.rs#plain_input_schema,main` | Finds matching declarations and estimates their boundaries, up to 200 lines per match. |
| `slice 'README.md#Security Boundaries & Opt-Outs'` | Reads a Markdown section through its subsections, ignoring headings inside fenced code. |
| `fd --changed-within 2h -e luau .` | Lists Luau files modified in the last two hours. |
| `find . -type f -size +10M` | Finds files larger than 10 MiB. |
| `sort -V` | Sorts names like `v2` and `v10` in version order. |
| `rg -x 'TODO' src` | Matches a whole line. Use `-M 200` to omit long matching and context lines while preserving the match count. |
| `rg --type-add 'server:*.server.luau' -t server --files .` | Lists only server scripts. |
| `du -sh src` or `du -d 1 src` | Counts each file once. An unreadable entry produces an error and leaves the readable totals available. |

Symbol lookup uses language-specific rules. Complex declarations and unusual indentation can affect the result. Use explicit ranges when you need exact boundaries. A missing symbol reports an error while keeping the other matches.

For literal replacements on a file, use `rg --replace NEW OLD file.txt`. Piped input also accepts `echo OLD | rg -r NEW OLD`.

When piping or redirecting `rg`, use `-n` to keep line numbers. For example, `rg -n TODO src | head -20` keeps source locations. Without the numbers, `rg -o TODO notes.txt | sort | uniq -c` counts identical matches together.

A search with no matches keeps exit code 1 without raising an MCP error. A dependent job using `after` still requires exit code 0. With `fail_fast` enabled, commands already running can finish.

With `compact: true`, successful jobs in a multi-command batch use short headers. Give jobs IDs when the output alone would be hard to identify. When a `cat` preview of a single source file is cut short, the response can list declarations from later lines.

Use `<<'EOF'` to pass literal multiline input and `<<<` to pass a single string. For example, `jq -r '@tsv' <<< '[1,2]'` prints two tab-separated values. The CLI preserves binary stdout through `env`, `xargs` and `find -exec` when forwarding it to a file or pipe.

For MCP batches, set `reserve_output_bytes` on a job to give its output priority within the shared cap. Other jobs still get a preview when space allows. Fast successful commands omit routine timing in MCP replies. The CLI still prints timings.

A dependent job can read `"$FILE_a"` for the full captured output of job `a`. The environment variable `$OUT_a` holds at most 16,384 bytes. Check `$OUT_a_TRUNCATED` for `1` if you need to detect a cut. Quote the path even in redirects, as in `wc -c < "$FILE_a"`.

Calls to `run` and `run_batch` send progress every 15 seconds when the client provides a `progressToken`. Client deadlines still apply. With a response cap between 1 and 8,800 bytes, FastSH also keeps the JSON-escaped text within 9,200 bytes. The MCP envelope adds overhead.

To preserve captured stdout, including ANSI escapes, blank lines and trailing spaces, pass `{"cmd":"cat src/main.rs","verbatim":true,"max_output_bytes":0}` to `run`. In `run_batch`, literal output separates jobs by number and optional ID. Errors and stderr have explicit markers. Literal mode overrides `compact` and skips summaries and per-job reservations. A nonzero cap applies to the whole transcript and spills excess output to a file. Even with `max_output_bytes: 0`, the 16 MiB capture limit still applies. A dropped-byte warning means the missing data was never captured.

- **Smart web & output distillation (`< 8.8 KB` inline):** Instead of dumping `150 KB` HTML pages or build logs into context — or spilling past Antigravity's `10 KB` inline cutoff — `fastsh` distills output into a compact line-numbered structural map (`L...`) and caches web pages locally for 1 hour so agents retrieve exact answers via `--query`, `--section`, `--find`, or `--lines A-B` in milliseconds.

| Target | Raw Size | Distilled Output | Compression | Warm Lookup & Recall |
| --- | ---: | ---: | ---: | --- |
| 4-site parallel batch | `402.8 KB` | **`7,387 B`** inline | **54.5×** | `10.8 ms` warm batch; all 4 fit inline |
| Rust `std::String` docs | `146.8 KB` | **`2,472 B`** | **59.4×** | `2 ms` warm map (`6.7 ms` MCP RPC) |
| arXiv HTML paper | `132.5 KB` | **`8,375 B`** | **15.8×** | `1 ms` warm map; **4/4** buried facts vs `0/4` blind head+tail |

- **Strictly 3 MCP tools (`run`, `run_batch`, `session`):** Zero `anyOf` / `oneOf` schema bloat across all 24 supported MCP clients (Antigravity, Claude Code, Claude Desktop, Cursor, Devin, Windsurf, Codex CLI, ZCode, DSH, Grok, Hermes, OpenCode, Muse, Oh-My-Pi, Pi, OpenClaw, MiniMax Code, Kimi Code, Copilot CLI, CodeBuddy (incl. WorkBuddy Code), Qoder CLI, Strata, AtomCode, and T3 Code), with `_meta: {"anthropic/alwaysLoad": true}` so Claude Code Tool Search keeps all 3 tools eagerly loaded. Batching commands into `run_batch` replaces several steps of the agent with one.
- **100% local savings dashboard (`fastsh ui` / `fastsh stats`):** Press `Win` and search `fastsh`, double-click `fastsh.exe`, or run `fastsh ui` to see roughly how many dollars your agents saved (an estimate at each agent's model price, with the full calculation one click away), how much output stayed out of their context, who is at work in which folder right now, and what needs your attention, strictly on `127.0.0.1` — zero outbound telemetry, zero raw commands stored:

![fastsh window: dollars saved, output kept out of context, agents at work in the last hour](docs/dashboard.png)

*The window with a made-up log: the projects and numbers are examples.*

---

## macOS source build

Build the `macos-port` branch on Apple Silicon with Rust and the macOS Command Line Tools. To upgrade, rebuild from this branch. The `fastsh update` command downloads Windows releases and is disabled on macOS.

```sh
cargo build --release --locked
./target/release/fastsh doctor
./target/release/fastsh run 'echo hello | rg hello'
```

The script engine supports loops, functions, arrays, heredocs and process substitution. When a script needs a full shell, FastSH can pass it to `/bin/bash` before execution. This fallback is disabled under `--root`. The persistent search index lives in `~/Library/Caches/fastsh/cache/idx` unless you set `FASTSH_IDX_DIR`.

The server exposes `run`, `run_batch`, and `session`, backed on macOS by a native `posix_spawn` + `kqueue` runner and an FSEvents workspace cache (`FASTSH_NO_CACHE=1` disables caching).

If your agents already run `~/.local/bin/fastsh mcp`, you can upgrade just the executable. Restart existing MCP servers to load the new binary.

```sh
install -d "$HOME/.local/bin"
install -m 755 ./target/release/fastsh "$HOME/.local/bin/fastsh.new" &&
  mv -f "$HOME/.local/bin/fastsh.new" "$HOME/.local/bin/fastsh"
```

To register FastSH with your agents for the first time, preview the changes before installing.


```sh
./target/release/fastsh install --dry-run --with-rules
./target/release/fastsh install --with-rules --no-hooks
```

The installer copies the binary to `~/.local/bin/fastsh` and adds an `mcp` entry for every detected agent (Claude Code, Claude Desktop under `~/Library/Application Support/Claude`, Cursor, Windsurf, Codex CLI, Antigravity, and the others listed below). Other MCP servers are left untouched and each edited file gets a `.fastsh.bak` backup. `--with-rules` adds short usage rules (for example `~/.claude/rules/fastsh.md`). For Claude Code the entry also gets `"alwaysLoad": true`, so fastsh's tools load up front with Bash instead of behind ToolSearch (set it to `false` to opt out; reinstalls keep your value). Leave out `--no-hooks` to also add `PreToolUse` hooks. Off Windows they default to `--hook-mode lookup`, which blocks only read-only lookups (`rg`, `grep`, `find`, `cat`, `ls`, `wc`, `jq`, ...) and tells the agent to batch them into one `run_batch` call. Builds, git, package managers and anything that writes still go to Bash. `--hook-mode strict` blocks every Bash call, as on Windows. Set `FASTSH_HOOK_MODE` to switch modes without reinstalling, and add `# allow-shell` to a command to let it through. `fastsh uninstall` removes everything it added.

On macOS a native `zsh` call costs about 3 ms, against roughly 150 ms for PowerShell on Windows, so routing single commands through fastsh saves little. The gains come from fewer agent turns (batching), compact output, and not hanging on background processes that hold pipes open.

On macOS, pipeline stages stream bytes as they run. For example, `yes | head -n 2` stops when `head` closes the pipe. Intermediate streams can exceed 16 MiB. The final captured output still has a 16 MiB limit per stream. Commands that need the entire input, such as `sort`, need a finite input. Put the limit first, as in `yes | head -n 20 | sort`.

To benchmark with Node.js and `rg` on `PATH`, run the following. The harness compares local stdio MCP round trips with fresh `zsh` commands and native `rg` processes, checks each result, and reports medians, p95s, and raw samples.

```sh
node benchmarks/macos.mjs > target/macos-benchmark.json
```

## 5-Second Windows Install (Previewable & Reversible)

Download `fastsh-windows-x86_64.exe` (Intel/AMD) or `fastsh-windows-arm64.exe` (Snapdragon / Windows on ARM) from [GitHub Releases](../../releases), verify `SHA256SUMS.txt`, and run:

```powershell
Get-FileHash .\fastsh-windows-x86_64.exe -Algorithm SHA256
.\fastsh-windows-x86_64.exe install --dry-run
.\fastsh-windows-x86_64.exe install --with-rules
```

Restart your agent (or reload MCP servers), then run `fastsh doctor` to benchmark your own PC in 1 second.

- **Works with 24 AI clients:** Antigravity, Claude Code, Claude Desktop, Cursor, Devin, Windsurf, Codex CLI, ZCode, DSH, Grok, Hermes, OpenCode, Muse, Oh-My-Pi, Pi, OpenClaw, MiniMax Code, Kimi Code, Copilot CLI, CodeBuddy (incl. WorkBuddy Code), Qoder CLI, Strata, AtomCode, and T3 Code (saves `.fastsh.bak` backups, preserves JSONC comments, leaves existing MCP servers untouched, resolves physical paths across MSIX virtualization, discovers all DSH profiles including `desktop`/`web`/`tui`/`headless` or targets one via `DSH_PROFILE` / `--profile <name>`, and adds a Windows Start Menu shortcut; pass `--only <id,...>` to configure a subset).
- **Enforced by default (`--with-rules`):** Writes task-based usage and output-budget rules for Antigravity (`always_on`), Claude Code, Codex CLI, ZCode, DSH, Grok, Hermes, OpenCode, Oh-My-Pi, Pi, OpenClaw, MiniMax Code, Kimi Code, Copilot CLI, CodeBuddy (incl. WorkBuddy Code), Qoder CLI, Strata, AtomCode, and T3 Code — plus lightweight `PreToolUse` enforcement hooks/guards for Antigravity, Claude Code (`Bash|PowerShell`), ZCode, DSH, Oh-My-Pi, Pi, Strata, and AtomCode (`bash`) — gated strictly on `fastsh` MCP being detected and configured for that host (`--no-hooks` installs rules without hooks or `# allow-shell` guidance; add `# allow-shell` or set `FASTSH_DISABLE_HOOK=1` to bypass active hooks).
- **Clean CLI piping & `fetch` parity (`fastsh run`):** Writes command stdout verbatim to stdout and stderr to stderr — the timing footnote prints only to stderr in interactive terminals (suppress with `-q` / `--quiet` or `FASTSH_QUIET=1`), so redirects (`> file`) and pipelines (`| wc -l`) stay uncorrupted. Unpiped `fastsh run "fetch <url>"` returns the same compact structural map as MCP `run` (pass `--max-chars 0` for full distilled markdown, or `--raw` for the raw response without HTML-to-markdown or smart digest).
- **Non-UTF-8 Windows console & legacy-file safety:** Decodes valid UTF-8 zero-copy, automatically falls back to the active Windows console/OEM/CJK code page (CP936/CP932/CP949/CP950/IBM866/CP125x) for non-UTF-8 child stdout and built-in reads, honors `FASTSH_FALLBACK_ENCODING=<enc>` (or `none` to disable fallback and silence the encoding hint) across child processes, sessions, and built-ins (`cat`, `rg`, `slice`, `awk`, `sed`, `diff`, …), preserves raw bytes across pipes and redirects inside `fastsh` (e.g. `fastsh run "cat a > b"`) as well as binary stdout redirected from CLI `fastsh run` (while outer redirects of non-UTF-8 text emit decoded UTF-8), and prints a one-line stderr warning whenever non-binary text still requires lossy replacement.
- **Reversible & zero-trust:** `fastsh update [--check]` lets you explicitly check for and apply SHA-256-verified GitHub releases in place (never runs automatically), and `fastsh uninstall` cleanly removes MCP entries, rules, `fastsh` hooks, and the Start Menu shortcut. Prebuilt binaries compile on GitHub Actions (not yet Authenticode-signed, so SmartScreen may prompt once) — verify `SHA256SUMS.txt` or build locally in 3 lines:

```powershell
cargo test --locked
cargo build --release --locked
.\target\release\fastsh.exe doctor
```

---

## Security Boundaries & Opt-Outs

- **`--root` / `FASTSH_ROOT` scope (built-in FS fence + `cwd`, not an OS sandbox):** In both foreground commands and background sessions, `--root` restricts `fastsh` built-in file reads, writes, unlinks, redirects, globs, recursive `cp`/`rm`, `fetch -o`, and `cwd` inside the target directory (with eager symlink and NTFS junction canonicalization). It is **not** an OS process or network sandbox — external binaries (`git`, `cargo`, `node`, `python`, `powershell`, etc.) run under your normal Windows user token. Use a VM, container, or Windows Sandbox for untrusted code.
- **Web requests** use the proxy and network settings FastSH inherited at startup. Direct `fetch` allows loopback by default. Cross-origin redirects and `websearch --fetch` use stricter checks. See [SECURITY.md](SECURITY.md) for explicit address exceptions and how FastSH handles proxy settings supplied by a command.
- **`FASTSH_NO_BUILTIN` opt-out & safe external fallback:** When `--root` is not set, eligible read-only/POSIX built-ins (`rg`, `grep`, `fd`, `awk`, `jq`, `sed`, `diff`, `wc`, etc.) automatically fall back to the matching external `PATH` binary (with a stderr notice, while skipping Windows `System32` traps like MS-DOS `find.exe`/`sort.exe`) whenever an unsupported flag is passed. Built-in `awk`, `jq` and `sed` run a program themselves only when they give the result of the real tool. Any other program goes to the real tool before it reads input or prints, and without one it fails with exit code 2. Set `FASTSH_NO_BUILTIN=awk,jq` (or `1` / `*`) to bypass specific (or all) `fastsh` built-ins unconditionally. If `fastsh` returns `shell parse error`, fall back to the native shell.

---

## Go Deeper

- [`docs/AGENT_SETUP.md`](docs/AGENT_SETUP.md) — Manual MCP configs, drop-in rules, `--root` fences, and all environment variables
- [`BENCHMARKS.md`](BENCHMARKS.md) — Full benchmark methodology, raw numbers, and caveats
- [`SECURITY.md`](SECURITY.md) — Threat model, `--root` workspace guardrail, SSRF protection, and cache cleanup
- [`AGENTS.md`](AGENTS.md) / [`CONTRIBUTING.md`](CONTRIBUTING.md) — Architecture map, full built-in list, and contributor checks
- [`llms.txt`](llms.txt) — Compact machine-readable repo index
