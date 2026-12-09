use std::collections::{HashMap, VecDeque};
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::SystemTime;

use deno_task_shell::{ExecuteResult, ShellCommand, ShellCommandContext, ShellPipeReader, ShellPipeWriter};
use futures::future::LocalBoxFuture;
use futures::FutureExt;
use grep_matcher::Matcher;
use grep_regex::RegexMatcherBuilder;
use ignore::WalkBuilder;

use crate::output;
use crate::runner;
use crate::shell::{
    arg_strings, dispatch_subcommand, display_path, env_names_equal, read_text_inputs, ExecCtx,
    ExecStats, PathAccess,
};
use crate::workspace_cache;

fn pipe_bytes(stdout: &mut ShellPipeWriter, stderr: &mut ShellPipeWriter, out: &[u8], err: &[u8]) {
    if !out.is_empty() {
        let _ = stdout.write_all(out);
    }
    if !err.is_empty() {
        let _ = stderr.write_all(err);
    }
}

// ============================================================================
// `cut`
// ============================================================================

pub struct CutCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for CutCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_cut_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

#[derive(Clone)]
struct RangeSpec {
    ranges: Vec<(usize, Option<usize>)>, // 1-based inclusive
}

impl RangeSpec {
    fn parse(spec: &str) -> Result<Self, String> {
        let mut ranges = Vec::new();
        for part in spec.split(',') {
            let p = part.trim();
            if p.is_empty() {
                return Err(format!("cut: invalid range '{spec}'"));
            }
            if let Some((a, b)) = p.split_once('-') {
                let start = if a.is_empty() {
                    1
                } else {
                    a.parse::<usize>().map_err(|_| format!("cut: invalid range '{spec}'"))?.max(1)
                };
                let end = if b.is_empty() {
                    None
                } else {
                    Some(b.parse::<usize>().map_err(|_| format!("cut: invalid range '{spec}'"))?.max(1))
                };
                ranges.push((start, end));
            } else {
                let idx = p.parse::<usize>().map_err(|_| format!("cut: invalid range '{spec}'"))?.max(1);
                ranges.push((idx, Some(idx)));
            }
        }
        Ok(Self { ranges })
    }

    fn contains(&self, pos_1based: usize) -> bool {
        self.ranges
            .iter()
            .any(|&(s, e)| pos_1based >= s && e.map(|hi| pos_1based <= hi).unwrap_or(true))
    }
}

pub(crate) fn run_cut_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut delim = '\t';
    let mut fields: Option<RangeSpec> = None;
    let mut chars_spec: Option<RangeSpec> = None;
    let mut only_delimited = false;
    let mut complement = false;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    let mut i = 0;

    while i < args.len() {
        let arg = &args[i];
        if !after_dashdash && arg == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash {
            match arg.as_str() {
                "-s" | "--only-delimited" => only_delimited = true,
                "--complement" => complement = true,
                "-d" | "--delimiter" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        let _ = stderr.write_line("cut: -d requires a delimiter");
                        return 1;
                    };
                    delim = v.chars().next().unwrap_or('\0');
                }
                "-f" | "--fields" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        let _ = stderr.write_line("cut: -f requires a field list");
                        return 1;
                    };
                    match RangeSpec::parse(v) {
                        Ok(r) => fields = Some(r),
                        Err(e) => {
                            let _ = stderr.write_line(&e);
                            return 1;
                        }
                    }
                }
                "-c" | "--characters" | "-b" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        let _ = stderr.write_line("cut: -c requires a range list");
                        return 1;
                    };
                    match RangeSpec::parse(v) {
                        Ok(r) => chars_spec = Some(r),
                        Err(e) => {
                            let _ = stderr.write_line(&e);
                            return 1;
                        }
                    }
                }
                s if s.starts_with("-d") && s.len() > 2 => {
                    delim = s[2..].chars().next().unwrap_or('\0');
                }
                s if s.starts_with("-f") && s.len() > 2 => match RangeSpec::parse(&s[2..]) {
                    Ok(r) => fields = Some(r),
                    Err(e) => {
                        let _ = stderr.write_line(&e);
                        return 1;
                    }
                },
                s if s.starts_with("-c") && s.len() > 2 => match RangeSpec::parse(&s[2..]) {
                    Ok(r) => chars_spec = Some(r),
                    Err(e) => {
                        let _ = stderr.write_line(&e);
                        return 1;
                    }
                },
                s if s.starts_with('-') && s.len() > 1 => {
                    let _ = stderr.write_line(&format!("cut: unsupported flag '{s}' (supported: -d, -f, -c, -s, --complement)"));
                    return 1;
                }
                _ => files.push(arg.clone()),
            }
        } else {
            files.push(arg.clone());
        }
        i += 1;
    }

    if fields.is_none() && chars_spec.is_none() {
        let _ = stderr.write_line("cut: specify -f <fields> or -c <chars>");
        return 1;
    }

    let lines = match read_text_inputs(&files, cwd, ctx, &stdin, "cut", stderr) {
        Ok(l) => l,
        Err(c) => return c,
    };

    let mut out = String::new();
    for line in lines {
        let clean = line.trim_end_matches('\r');
        if let Some(ref spec) = chars_spec {
            for (idx, ch) in clean.chars().enumerate() {
                if spec.contains(idx + 1) ^ complement {
                    out.push(ch);
                }
            }
            out.push('\n');
        } else if let Some(ref spec) = fields {
            if !clean.contains(delim) {
                if !only_delimited {
                    out.push_str(clean);
                    out.push('\n');
                }
                continue;
            }
            let mut picked = Vec::new();
            for (idx, part) in clean.split(delim).enumerate() {
                if spec.contains(idx + 1) ^ complement {
                    picked.push(part);
                }
            }
            out.push_str(&picked.join(&delim.to_string()));
            out.push('\n');
        }
    }
    pipe_bytes(stdout, stderr, out.as_bytes(), b"");
    0
}

// ============================================================================
// `tr`
// ============================================================================

pub struct TrCommand {
    pub stats: Arc<ExecStats>,
}

impl ShellCommand for TrCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.stats.used_builtin.store(true, Ordering::Relaxed);
        async move {
            let args = arg_strings(&context.args);
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || run_tr_sync(&args, stdin, &mut stdout, &mut stderr))
                .await
                .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

fn expand_tr_set(spec: &str) -> Vec<char> {
    let mut out = Vec::new();
    let bytes = spec.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let rest = &spec[i..];
        if rest.starts_with("[:lower:]") {
            out.extend('a'..='z');
            i += 9;
            continue;
        } else if rest.starts_with("[:upper:]") {
            out.extend('A'..='Z');
            i += 9;
            continue;
        } else if rest.starts_with("[:digit:]") {
            out.extend('0'..='9');
            i += 9;
            continue;
        } else if rest.starts_with("[:space:]") {
            out.extend([' ', '\t', '\n', '\r']);
            i += 9;
            continue;
        }
        let ch = rest.chars().next().unwrap();
        let clen = ch.len_utf8();
        let actual = if ch == '\\' && i + 1 < bytes.len() {
            let esc = spec[i + 1..].chars().next().unwrap();
            i += 1 + esc.len_utf8();
            match esc {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0' => '\0',
                '\\' => '\\',
                other => other,
            }
        } else {
            i += clen;
            ch
        };
        if i < bytes.len() && bytes[i] == b'-' && i + 1 < bytes.len() {
            let end_ch = spec[i + 1..].chars().next().unwrap();
            if actual as u32 <= end_ch as u32 {
                for code in (actual as u32)..=(end_ch as u32) {
                    if let Some(c) = char::from_u32(code) {
                        out.push(c);
                    }
                }
                i += 1 + end_ch.len_utf8();
                continue;
            }
        }
        out.push(actual);
    }
    out
}

pub(crate) fn run_tr_sync(
    args: &[String],
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut delete = false;
    let mut squeeze = false;
    let mut complement = false;
    let mut sets = Vec::new();
    let mut after_dashdash = false;

    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            for ch in a[1..].chars() {
                match ch {
                    'd' => delete = true,
                    's' => squeeze = true,
                    'c' | 'C' => complement = true,
                    other => {
                        let _ = stderr.write_line(&format!("tr: unsupported flag '-{other}'"));
                        return 1;
                    }
                }
            }
        } else {
            sets.push(a.clone());
        }
    }
    if sets.is_empty() {
        let _ = stderr.write_line("tr: missing set1");
        return 1;
    }

    let mut raw = Vec::new();
    if let Err(e) = stdin.pipe_to(&mut raw) {
        let _ = stderr.write_line(&format!("tr: {e}"));
        return 1;
    }
    let text = String::from_utf8_lossy(&raw);
    let set1 = expand_tr_set(&sets[0]);
    let set2 = sets.get(1).map(|s| expand_tr_set(s)).unwrap_or_default();

    let mut out = String::with_capacity(text.len());
    let mut last_out: Option<char> = None;

    for ch in text.chars() {
        let in_set1 = set1.contains(&ch);
        if delete && (if complement { !in_set1 } else { in_set1 }) {
            continue;
        }
        let mapped = if !delete && !set2.is_empty() {
            if complement {
                if !in_set1 {
                    *set2.last().unwrap_or(&ch)
                } else {
                    ch
                }
            } else if let Some(pos) = set1.iter().position(|&c| c == ch) {
                set2[pos.min(set2.len() - 1)]
            } else {
                ch
            }
        } else {
            ch
        };
        let in_squeeze = if delete {
            !set2.is_empty() && set2.contains(&mapped)
        } else if !set2.is_empty() {
            set2.contains(&mapped)
        } else if complement {
            !set1.contains(&mapped)
        } else {
            set1.contains(&mapped)
        };
        if squeeze && in_squeeze && last_out == Some(mapped) {
            continue;
        }
        out.push(mapped);
        last_out = Some(mapped);
    }

    pipe_bytes(stdout, stderr, out.as_bytes(), b"");
    0
}

// ============================================================================
// `tee` (`--root` guarded)
// ============================================================================

pub struct TeeCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for TeeCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_tee_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_tee_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut append = false;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && (a == "-a" || a == "--append") {
            append = true;
        } else if !after_dashdash && a == "-i" {
        } else if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            let _ = stderr.write_line(&format!("tee: unsupported flag '{a}'"));
            return 1;
        } else {
            files.push(a.clone());
        }
    }
    let mut data = Vec::new();
    if let Err(e) = stdin.pipe_to(&mut data) {
        let _ = stderr.write_line(&format!("tee: {e}"));
        return 1;
    }
    let _ = stdout.write_all(&data);
    let mut code = 0;
    for f in files {
        let clean = match ctx.resolve_path(cwd, &f, PathAccess::Write) {
            Ok(c) => c,
            Err(msg) => {
                let _ = stderr.write_line(&msg);
                code = 1;
                continue;
            }
        };
        let res = if append {
            OpenOptions::new().create(true).append(true).open(&clean)
        } else {
            File::create(&clean)
        };
        match res.and_then(|mut file| file.write_all(&data)) {
            Ok(()) => workspace_cache::global().invalidate_file_mutation(&clean, true),
            Err(e) => {
                let _ = stderr.write_line(&format!("tee: {f}: {e}"));
                code = 1;
            }
        }
    }
    code
}

// ============================================================================
// `xargs` (parallel + in-process built-in fast path)
// ============================================================================

pub struct XargsCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for XargsCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let env = context.state.env_vars().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_xargs_sync(&args, &cwd, &env, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

fn split_xargs_items(bytes: &[u8], null_sep: bool, line_mode: bool) -> Vec<String> {
    let raw = String::from_utf8_lossy(bytes);
    if null_sep {
        return raw
            .split('\0')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();
    }
    if line_mode {
        return raw
            .lines()
            .map(|l| l.trim_end_matches('\r'))
            .filter(|l| !l.trim().is_empty())
            .map(|l| l.to_string())
            .collect();
    }
    let mut items = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else if ch == '\\' && q == '"' {
                if let Some(n) = chars.next() {
                    cur.push(n);
                }
            } else {
                cur.push(ch);
            }
        } else if ch == '\'' || ch == '"' {
            quote = Some(ch);
        } else if ch.is_whitespace() {
            if !cur.is_empty() {
                items.push(std::mem::take(&mut cur));
            }
        } else if ch == '\\' {
            if let Some(n) = chars.next() {
                cur.push(n);
            }
        } else {
            cur.push(ch);
        }
    }
    if !cur.is_empty() {
        items.push(cur);
    }
    items
}

fn chunk_xargs_args(base_args: &[String], items: &[String], max_args: Option<usize>) -> Vec<Vec<String>> {
    const CMDLINE_BUDGET_BYTES: usize = 16_384;
    let base_bytes: usize = base_args.iter().map(|s| s.len() + 3).sum();
    let max_n = max_args.unwrap_or(4096);
    let mut out = Vec::new();
    let mut cur = base_args.to_vec();
    let mut cur_bytes = base_bytes;
    let mut cur_count = 0usize;

    for item in items {
        let item_bytes = item.len() + 3;
        if cur_count > 0 && (cur_count >= max_n || cur_bytes + item_bytes > CMDLINE_BUDGET_BYTES) {
            out.push(std::mem::replace(&mut cur, base_args.to_vec()));
            cur_bytes = base_bytes;
            cur_count = 0;
        }
        cur.push(item.clone());
        cur_bytes += item_bytes;
        cur_count += 1;
    }
    if cur_count > 0 {
        out.push(cur);
    }
    out
}

fn run_xargs_sync(
    args: &[String],
    cwd: &Path,
    env: &HashMap<std::ffi::OsString, std::ffi::OsString>,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut null_sep = false;
    let mut no_run_empty = false;
    let mut max_args: Option<usize> = None;
    let mut replace_str: Option<String> = None;
    let mut max_procs: usize = 1;
    let mut cmd_idx = args.len();

    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        match a.as_str() {
            "-0" | "--null" => null_sep = true,
            "-r" | "--no-run-if-empty" => no_run_empty = true,
            "-t" => {}
            "-n" | "--max-args" => {
                i += 1;
                let Some(v) = args.get(i) else {
                    let _ = stderr.write_line("xargs: -n requires a number");
                    return 1;
                };
                match v.parse::<usize>() {
                    Ok(n) if n > 0 => max_args = Some(n),
                    _ => {
                        let _ = stderr.write_line(&format!("xargs: invalid -n '{v}'"));
                        return 1;
                    }
                }
            }
            "-P" | "--max-procs" => {
                i += 1;
                let Some(v) = args.get(i) else {
                    let _ = stderr.write_line("xargs: -P requires a number");
                    return 1;
                };
                let parsed = v.parse::<usize>().unwrap_or(1);
                max_procs = if parsed == 0 {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(4)
                        .clamp(1, 16)
                } else {
                    parsed.clamp(1, 16)
                };
            }
            "-I" => {
                i += 1;
                let Some(v) = args.get(i) else {
                    let _ = stderr.write_line("xargs: -I requires a placeholder string");
                    return 1;
                };
                replace_str = Some(v.clone());
            }
            s if s.starts_with("-n") && s.len() > 2 => {
                max_args = s[2..].parse::<usize>().ok().filter(|&n| n > 0);
            }
            s if s.starts_with("-P") && s.len() > 2 => {
                let parsed = s[2..].parse::<usize>().unwrap_or(1);
                max_procs = if parsed == 0 {
                    std::thread::available_parallelism()
                        .map(|n| n.get())
                        .unwrap_or(4)
                        .clamp(1, 16)
                } else {
                    parsed.clamp(1, 16)
                };
            }
            s if s.starts_with("-I") && s.len() > 2 => {
                replace_str = Some(s[2..].to_string());
            }
            "--" => {
                cmd_idx = i + 1;
                break;
            }
            s if s.starts_with('-') && s.len() > 1 => {
                let _ = stderr.write_line(&format!("xargs: unsupported flag '{s}'"));
                return 1;
            }
            _ => {
                cmd_idx = i;
                break;
            }
        }
        i += 1;
    }

    let mut data = Vec::new();
    if let Err(e) = stdin.pipe_to(&mut data) {
        let _ = stderr.write_line(&format!("xargs: {e}"));
        return 1;
    }
    let items = split_xargs_items(&data, null_sep, replace_str.is_some());
    let (cmd_name, base_args): (String, Vec<String>) = if cmd_idx < args.len() {
        (args[cmd_idx].clone(), args[cmd_idx + 1..].to_vec())
    } else {
        ("echo".to_string(), Vec::new())
    };

    if items.is_empty() {
        if no_run_empty || replace_str.is_some() {
            return 0;
        }
        let (code, o, e, used_ext) = dispatch_subcommand(&cmd_name, &base_args, cwd, env, ctx);
        if used_ext {
            ctx.stats.used_external.store(true, Ordering::Relaxed);
        }
        pipe_bytes(stdout, stderr, o.as_bytes(), e.as_bytes());
        return code;
    }

    let invocations: Vec<Vec<String>> = if let Some(ref repl) = replace_str {
        items
            .into_iter()
            .map(|item| {
                base_args
                    .iter()
                    .map(|a| a.replace(repl, &item))
                    .collect::<Vec<_>>()
            })
            .collect()
    } else {
        chunk_xargs_args(&base_args, &items, max_args)
    };

    let mut overall_code = 0;
    if max_procs <= 1 || invocations.len() <= 1 {
        for inv in invocations {
            if ctx.stats.abort_flag.load(Ordering::Relaxed) {
                return if overall_code != 0 { overall_code } else { 124 };
            }
            let (code, o, e, used_ext) = dispatch_subcommand(&cmd_name, &inv, cwd, env, ctx);
            if used_ext {
                ctx.stats.used_external.store(true, Ordering::Relaxed);
            }
            pipe_bytes(stdout, stderr, o.as_bytes(), e.as_bytes());
            if code != 0 {
                overall_code = code;
            }
        }
    } else {
        let workers = max_procs.min(invocations.len());
        let queue = parking_lot::Mutex::new(invocations.into_iter().enumerate().collect::<VecDeque<_>>());
        let results = parking_lot::Mutex::new(Vec::<(usize, i32, String, String, bool)>::new());
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    if ctx.stats.abort_flag.load(Ordering::Relaxed) {
                        break;
                    }
                    let next = queue.lock().pop_front();
                    let Some((idx, inv)) = next else { break };
                    let (code, o, e, used_ext) = dispatch_subcommand(&cmd_name, &inv, cwd, env, ctx);
                    results.lock().push((idx, code, o, e, used_ext));
                });
            }
        });
        let mut done = results.into_inner();
        done.sort_by_key(|r| r.0);
        for (_, code, o, e, used_ext) in done {
            if used_ext {
                ctx.stats.used_external.store(true, Ordering::Relaxed);
            }
            pipe_bytes(stdout, stderr, o.as_bytes(), e.as_bytes());
            if code != 0 {
                overall_code = code;
            }
        }
    }
    overall_code
}

// ============================================================================
// `nl`, `stat`, `du`, `basename`, `dirname`, `realpath`, `touch`, `printf`, `which`, `env`, `fold`
// ============================================================================

pub struct NlCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for NlCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_nl_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_nl_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut number_empty = false;
    let mut width = 6usize;
    let mut sep = "\t".to_string();
    let mut start_num = 1usize;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    let mut i = 0;
    while i < args.len() {
        if !after_dashdash && args[i] == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash {
            match args[i].as_str() {
                "-ba" => number_empty = true,
                "-bt" => number_empty = false,
                "-w" => {
                    i += 1;
                    if let Some(v) = args.get(i) {
                        width = v.parse().unwrap_or(6).max(1);
                    }
                }
                "-s" => {
                    i += 1;
                    if let Some(v) = args.get(i) {
                        sep = v.clone();
                    }
                }
                "-v" => {
                    i += 1;
                    if let Some(v) = args.get(i) {
                        start_num = v.parse().unwrap_or(1);
                    }
                }
                s if s.starts_with("-b") && s.len() > 2 => number_empty = s == "-ba",
                s if s.starts_with('-') && s.len() > 1 => {
                    let _ = stderr.write_line(&format!("nl: unsupported flag '{s}'"));
                    return 1;
                }
                _ => files.push(args[i].clone()),
            }
        } else {
            files.push(args[i].clone());
        }
        i += 1;
    }
    let lines = match read_text_inputs(&files, cwd, ctx, &stdin, "nl", stderr) {
        Ok(l) => l,
        Err(c) => return c,
    };
    let mut out = String::new();
    let mut num = start_num;
    for line in lines {
        let clean = line.trim_end_matches('\r');
        if !number_empty && clean.trim().is_empty() {
            out.push_str(&format!("{:>width$}{sep}{clean}\n", ""));
        } else {
            out.push_str(&format!("{num:>width$}{sep}{clean}\n"));
            num += 1;
        }
    }
    pipe_bytes(stdout, stderr, out.as_bytes(), b"");
    0
}

pub struct StatCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for StatCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                let (c, out, err) = run_stat_sync(&args, &cwd, &ctx);
                pipe_bytes(&mut stdout, &mut stderr, out.as_bytes(), err.as_bytes());
                c
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_stat_sync(args: &[String], cwd: &Path, ctx: &ExecCtx) -> (i32, String, String) {
    let mut show_lines = false;
    let mut paths = Vec::new();
    let mut after_dashdash = false;
    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && (a == "--lines" || a == "-l") {
            show_lines = true;
        } else if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            return (
                1,
                String::new(),
                format!("stat: unsupported flag '{a}' (use --lines)\n"),
            );
        } else {
            paths.push(a.clone());
        }
    }
    if paths.is_empty() {
        return (1, String::new(), "stat: missing operand\n".to_string());
    }
    let mut code = 0;
    let mut out = String::new();
    let mut err = String::new();
    for p in paths {
        let full = match ctx.resolve_path(cwd, &p, PathAccess::Read) {
            Ok(f) => f,
            Err(msg) => {
                err.push_str(&format!("{msg}\n"));
                code = 1;
                continue;
            }
        };
        match fs::metadata(&full) {
            Ok(meta) => {
                let kind = if meta.is_dir() {
                    "dir"
                } else if meta.is_file() {
                    "file"
                } else {
                    "other"
                };
                if show_lines && meta.is_file() {
                    let lines = workspace_cache::global()
                        .read_file_verified(&full)
                        .map(|b| memchr::memchr_iter(b'\n', &b).count())
                        .unwrap_or(0);
                    out.push_str(&format!("{p}\t{kind}\t{}\t{lines} lines\n", meta.len()));
                } else {
                    out.push_str(&format!("{p}\t{kind}\t{} bytes\n", meta.len()));
                }
            }
            Err(e) => {
                err.push_str(&format!("stat: {p}: {e}\n"));
                code = 1;
            }
        }
    }
    (code, out, err)
}

pub struct DuCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for DuCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                let (c, out, err) = run_du_sync(&args, &cwd, &ctx);
                pipe_bytes(&mut stdout, &mut stderr, out.as_bytes(), err.as_bytes());
                c
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_du_sync(args: &[String], cwd: &Path, ctx: &ExecCtx) -> (i32, String, String) {
    let mut summarize = false;
    let mut human = false;
    let mut max_depth: Option<usize> = None;
    let mut paths = Vec::new();
    let mut after_dashdash = false;
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash && (a == "-d" || a == "--max-depth") {
            i += 1;
            let Some(v) = args.get(i) else {
                return (1, String::new(), "du: -d requires a depth\n".to_string());
            };
            match v.parse::<usize>() {
                Ok(n) => max_depth = Some(n),
                Err(_) => return (1, String::new(), format!("du: invalid depth '{v}'\n")),
            }
        } else if !after_dashdash && a.starts_with("--max-depth=") {
            let v = &a["--max-depth=".len()..];
            match v.parse::<usize>() {
                Ok(n) => max_depth = Some(n),
                Err(_) => return (1, String::new(), format!("du: invalid depth '{v}'\n")),
            }
        } else if !after_dashdash && a.starts_with("-d") && a.len() > 2 && a[2..].bytes().all(|b| b.is_ascii_digit()) {
            max_depth = a[2..].parse().ok();
        } else if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            for ch in a[1..].chars() {
                match ch {
                    's' => summarize = true,
                    'h' => human = true,
                    other => {
                        return (1, String::new(), format!("du: unsupported flag '-{other}'\n"));
                    }
                }
            }
        } else {
            paths.push(a.clone());
        }
        i += 1;
    }
    if paths.is_empty() {
        paths.push(".".to_string());
    }

    let mut out = String::new();
    let mut err = String::new();
    let mut code = 0;
    for p in paths {
        let root = match ctx.resolve_path(cwd, &p, PathAccess::Read) {
            Ok(r) => r,
            Err(msg) => {
                err.push_str(&format!("{msg}\n"));
                code = 1;
                continue;
            }
        };
        let meta = match fs::metadata(&root) {
            Ok(m) => m,
            Err(e) => {
                err.push_str(&format!("du: {p}: {e}\n"));
                code = 1;
                continue;
            }
        };
        if !meta.is_dir() {
            let sz = meta.len();
            let disp = if human {
                crate::web::format_bytes(sz as usize)
            } else {
                format!("{}", sz.div_ceil(1024))
            };
            out.push_str(&format!("{disp}\t{p}\n"));
            continue;
        }

        let mut totals: HashMap<PathBuf, u64> = HashMap::new();
        totals.insert(root.clone(), 0);
        for entry in WalkBuilder::new(&root).standard_filters(false).threads(4).build().flatten() {
            if ctx.root.is_some()
                && entry.path_is_symlink()
                && ctx
                    .resolve_path(cwd, &entry.path().to_string_lossy(), PathAccess::Read)
                    .is_err()
            {
                continue;
            }
            if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                totals.entry(entry.path().to_path_buf()).or_insert(0);
            } else if entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
                let sz = entry.metadata().map(|m| m.len()).unwrap_or(0);
                let mut cur = entry.path().parent();
                while let Some(dir) = cur {
                    *totals.entry(dir.to_path_buf()).or_insert(0) += sz;
                    if dir == root {
                        break;
                    }
                    cur = dir.parent();
                }
            }
        }
        if summarize {
            let tot = totals.get(&root).copied().unwrap_or(0);
            let disp = if human {
                crate::web::format_bytes(tot as usize)
            } else {
                format!("{}", tot.div_ceil(1024))
            };
            out.push_str(&format!("{disp}\t{p}\n"));
        } else {
            let mut rows: Vec<(PathBuf, u64)> = totals.into_iter().collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            for (dir, sz) in rows {
                let depth = dir.strip_prefix(&root).map(|r| r.components().count()).unwrap_or(0);
                if max_depth.map(|m| depth <= m).unwrap_or(true) {
                    let disp = if human {
                        crate::web::format_bytes(sz as usize)
                    } else {
                        format!("{}", sz.div_ceil(1024))
                    };
                    let rel = display_path(dir.strip_prefix(cwd).unwrap_or(&dir));
                    let label = if rel.is_empty() { "." } else { &rel };
                    out.push_str(&format!("{disp}\t{label}\n"));
                }
            }
        }
    }
    (code, out, err)
}

pub struct PathUtilCommand {
    pub(crate) ctx: ExecCtx,
    pub kind: PathUtilKind,
}

#[derive(Clone, Copy)]
pub enum PathUtilKind {
    Basename,
    Dirname,
    Realpath,
}

impl ShellCommand for PathUtilCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let args = arg_strings(&context.args);
        let cwd = context.state.cwd().clone();
        let mut stdout = context.stdout;
        let mut stderr = context.stderr;
        let (code, out, err) = run_path_util_sync(self.kind, &args, &cwd, &self.ctx);
        pipe_bytes(&mut stdout, &mut stderr, out.as_bytes(), err.as_bytes());
        Box::pin(futures::future::ready(ExecuteResult::from_exit_code(code)))
    }
}

pub(crate) fn run_path_util_sync(
    kind: PathUtilKind,
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
) -> (i32, String, String) {
    let mut after_dashdash = false;
    let mut positional = Vec::new();
    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        positional.push(a);
    }
    let Some(raw) = positional.first() else {
        return (1, String::new(), "missing path operand\n".to_string());
    };
    let norm = display_path(Path::new(raw));
    match kind {
        PathUtilKind::Basename => {
            let mut b = Path::new(norm.as_ref())
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| norm.into_owned());
            if let Some(suffix) = positional.get(1) {
                if b.len() > suffix.len() && b.ends_with(suffix.as_str()) {
                    b.truncate(b.len() - suffix.len());
                }
            }
            (0, format!("{b}\n"), String::new())
        }
        PathUtilKind::Dirname => {
            let d = Path::new(norm.as_ref())
                .parent()
                .map(|p| {
                    let s = p.to_string_lossy().into_owned();
                    if s.is_empty() { ".".to_string() } else { s }
                })
                .unwrap_or_else(|| ".".to_string());
            (0, format!("{d}\n"), String::new())
        }
        PathUtilKind::Realpath => match ctx.resolve_path(cwd, raw, PathAccess::Read) {
            Ok(resolved) => {
                let canonical = crate::shell::canonicalize_clean(&resolved).unwrap_or(resolved);
                if let Some(ref r) = ctx.root {
                    if let Err(msg) = crate::shell::check_path_within_root_access(r, &canonical, PathAccess::Read) {
                        return (1, String::new(), format!("{msg}\n"));
                    }
                }
                (
                    0,
                    format!("{}\n", display_path(&canonical)),
                    String::new(),
                )
            }
            Err(msg) => (1, String::new(), format!("{msg}\n")),
        },
    }
}

pub struct TouchCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for TouchCommand {
    fn execute(&self, mut context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let args = arg_strings(&context.args);
        let cwd = context.state.cwd().clone();
        let (code, out, err) = run_touch_sync(&args, &cwd, &self.ctx);
        pipe_bytes(&mut context.stdout, &mut context.stderr, out.as_bytes(), err.as_bytes());
        Box::pin(futures::future::ready(ExecuteResult::from_exit_code(code)))
    }
}

pub(crate) fn run_touch_sync(args: &[String], cwd: &Path, ctx: &ExecCtx) -> (i32, String, String) {
    let mut no_create = false;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && (a == "-c" || a == "--no-create") {
            no_create = true;
        } else if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            return (1, String::new(), format!("touch: unsupported flag '{a}'\n"));
        } else {
            files.push(a.clone());
        }
    }
    if files.is_empty() {
        return (1, String::new(), "touch: missing file operand\n".to_string());
    }
    let mut code = 0;
    let mut err = String::new();
    for a in files {
        let clean = match ctx.resolve_path(cwd, &a, PathAccess::Write) {
            Ok(c) => c,
            Err(msg) => {
                err.push_str(&format!("{msg}\n"));
                code = 1;
                continue;
            }
        };
        if clean.exists() {
            match OpenOptions::new().write(true).open(&clean) {
                Ok(file) => {
                    if let Err(e) = file.set_modified(SystemTime::now()) {
                        err.push_str(&format!("touch: {a}: {e}\n"));
                        code = 1;
                    } else {
                        workspace_cache::global().invalidate_file_mutation(&clean, true);
                    }
                }
                Err(e) => {
                    err.push_str(&format!("touch: {a}: {e}\n"));
                    code = 1;
                }
            }
        } else if !no_create {
            match OpenOptions::new().create(true).write(true).truncate(false).open(&clean) {
                Ok(_) => workspace_cache::global().invalidate_file_mutation(&clean, true),
                Err(e) => {
                    err.push_str(&format!("touch: {a}: {e}\n"));
                    code = 1;
                }
            }
        }
    }
    (code, String::new(), err)
}

pub struct PrintfCommand {
    pub stats: Arc<ExecStats>,
}

impl ShellCommand for PrintfCommand {
    fn execute(&self, mut context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.stats.used_builtin.store(true, Ordering::Relaxed);
        let args = arg_strings(&context.args);
        let (code, out, err) = run_printf_sync(&args);
        pipe_bytes(&mut context.stdout, &mut context.stderr, out.as_bytes(), err.as_bytes());
        Box::pin(futures::future::ready(ExecuteResult::from_exit_code(code)))
    }
}

pub(crate) fn run_printf_sync(args: &[String]) -> (i32, String, String) {
    if args.is_empty() {
        return (0, String::new(), String::new());
    }
    let start_idx = if args[0] == "--" { 1 } else { 0 };
    if start_idx >= args.len() {
        return (0, String::new(), String::new());
    }
    let formatted = format_printf(&args[start_idx], &args[start_idx + 1..]);
    (0, formatted, String::new())
}

pub fn format_printf(fmt: &str, args: &[String]) -> String {
    format_printf_inner(fmt, args, true)
}

fn format_printf_arg_padded(rendered: String, left_align: bool, zero_pad: bool, width: usize) -> String {
    let char_len = rendered.chars().count();
    if width <= char_len {
        return rendered;
    }
    let pad = width - char_len;
    if left_align {
        format!("{rendered}{}", " ".repeat(pad))
    } else if zero_pad {
        if let Some(sign) = rendered.chars().next().filter(|c| matches!(c, '-' | '+' | ' ')) {
            format!("{sign}{}{}", "0".repeat(pad), &rendered[sign.len_utf8()..])
        } else {
            format!("{}{rendered}", "0".repeat(pad))
        }
    } else {
        format!("{}{rendered}", " ".repeat(pad))
    }
}

fn format_printf_inner(fmt: &str, args: &[String], unescape_fmt: bool) -> String {
    let mut out = String::new();
    let mut arg_idx = 0usize;
    loop {
        let start_arg_idx = arg_idx;
        let mut chars = fmt.chars().peekable();
        while let Some(ch) = chars.next() {
            if unescape_fmt && ch == '\\' {
                match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some('\\') => out.push('\\'),
                    Some('"') => out.push('"'),
                    Some('\'') => out.push('\''),
                    Some('a') => out.push('\x07'),
                    Some('b') => out.push('\x08'),
                    Some('f') => out.push('\x0c'),
                    Some('v') => out.push('\x0b'),
                    Some(d @ '0'..='7') => {
                        let mut val = (d as u8 - b'0') as u32;
                        for _ in 0..2 {
                            if let Some(&nd @ '0'..='7') = chars.peek() {
                                chars.next();
                                val = val * 8 + (nd as u8 - b'0') as u32;
                            } else {
                                break;
                            }
                        }
                        if let Some(c) = char::from_u32(val) {
                            out.push(c);
                        }
                    }
                    Some(o) => out.push(o),
                    None => out.push('\\'),
                }
            } else if ch == '%' {
                if chars.peek() == Some(&'%') {
                    chars.next();
                    out.push('%');
                    continue;
                }
                let mut left_align = false;
                let mut zero_pad = false;
                let mut plus_sign = false;
                let mut space_sign = false;
                while let Some(&f) = chars.peek() {
                    match f {
                        '-' => left_align = true,
                        '0' => zero_pad = true,
                        '+' => plus_sign = true,
                        ' ' => space_sign = true,
                        '#' => {}
                        _ => break,
                    }
                    chars.next();
                }
                if left_align {
                    zero_pad = false;
                }
                let mut width_str = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_ascii_digit() {
                        width_str.push(c);
                        chars.next();
                    } else {
                        break;
                    }
                }
                let width: usize = width_str.parse().unwrap_or(0);
                let mut prec: Option<usize> = None;
                if chars.peek() == Some(&'.') {
                    chars.next();
                    let mut prec_str = String::new();
                    while let Some(&c) = chars.peek() {
                        if c.is_ascii_digit() {
                            prec_str.push(c);
                            chars.next();
                        } else {
                            break;
                        }
                    }
                    prec = Some(prec_str.parse().unwrap_or(0));
                }
                // Optional length modifiers like l/ll/h
                while let Some(&c) = chars.peek() {
                    if matches!(c, 'l' | 'h' | 'z') {
                        chars.next();
                    } else {
                        break;
                    }
                }
                let kind = chars.next().unwrap_or('s');
                let val = args.get(arg_idx).map(String::as_str).unwrap_or("");
                arg_idx += 1;
                match kind {
                    'd' | 'i' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0) as i64;
                        let s = if n >= 0 && plus_sign {
                            format!("+{n}")
                        } else if n >= 0 && space_sign {
                            format!(" {n}")
                        } else {
                            n.to_string()
                        };
                        out.push_str(&format_printf_arg_padded(s, left_align, zero_pad, width));
                    }
                    'u' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0).max(0.0) as u64;
                        out.push_str(&format_printf_arg_padded(n.to_string(), left_align, zero_pad, width));
                    }
                    'x' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0) as i64;
                        out.push_str(&format_printf_arg_padded(format!("{n:x}"), left_align, zero_pad, width));
                    }
                    'X' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0) as i64;
                        out.push_str(&format_printf_arg_padded(format!("{n:X}"), left_align, zero_pad, width));
                    }
                    'o' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0) as i64;
                        out.push_str(&format_printf_arg_padded(format!("{n:o}"), left_align, zero_pad, width));
                    }
                    'f' | 'F' => {
                        let n = val.trim().parse::<f64>().unwrap_or(0.0);
                        let p = prec.unwrap_or(6);
                        let raw = format!("{n:.p$}");
                        let s = if !raw.starts_with('-') && plus_sign {
                            format!("+{raw}")
                        } else if !raw.starts_with('-') && space_sign {
                            format!(" {raw}")
                        } else {
                            raw
                        };
                        out.push_str(&format_printf_arg_padded(s, left_align, zero_pad, width));
                    }
                    'c' => {
                        let c_str = val.chars().next().map(|c| c.to_string()).unwrap_or_default();
                        out.push_str(&format_printf_arg_padded(c_str, left_align, false, width));
                    }
                    _ => {
                        let s = if let Some(p) = prec {
                            val.chars().take(p).collect::<String>()
                        } else {
                            val.to_string()
                        };
                        out.push_str(&format_printf_arg_padded(s, left_align, false, width));
                    }
                }
            } else {
                out.push(ch);
            }
        }
        if arg_idx >= args.len() || arg_idx == start_arg_idx {
            break;
        }
    }
    out
}

pub struct WhichCommand {
    pub stats: Arc<ExecStats>,
}

impl ShellCommand for WhichCommand {
    fn execute(&self, mut context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.stats.used_builtin.store(true, Ordering::Relaxed);
        let args = arg_strings(&context.args);
        let cwd = context.state.cwd().clone();
        let env = context.state.env_vars().clone();
        let (code, out, err) = run_which_sync(&args, &cwd, &env);
        pipe_bytes(&mut context.stdout, &mut context.stderr, out.as_bytes(), err.as_bytes());
        Box::pin(futures::future::ready(ExecuteResult::from_exit_code(code)))
    }
}

pub(crate) fn run_which_sync(
    args: &[String],
    cwd: &Path,
    env: &HashMap<std::ffi::OsString, std::ffi::OsString>,
) -> (i32, String, String) {
    let mut code = 0;
    let mut out = String::new();
    let mut err = String::new();
    let mut after_dashdash = false;
    for name in args {
        if !after_dashdash && name == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && name.starts_with('-') {
            continue;
        }
        if crate::shell::is_builtin_name(name) {
            out.push_str(&format!("{name}: fastsh built-in\n"));
        } else if let Ok(p) = runner::resolve_executable(std::ffi::OsStr::new(name), cwd, env) {
            out.push_str(&format!("{}\n", display_path(&p)));
        } else {
            err.push_str(&format!("{name} not found\n"));
            code = 1;
        }
    }
    (code, out, err)
}

pub struct EnvCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for EnvCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let env_orig = context.state.env_vars().clone();
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_env_sync(&args, &cwd, &env_orig, &ctx, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_env_sync(
    args: &[String],
    cwd: &Path,
    env_orig: &HashMap<std::ffi::OsString, std::ffi::OsString>,
    ctx: &ExecCtx,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut clear_env = false;
    let mut unsets: Vec<String> = Vec::new();
    let mut assigns: Vec<(String, String)> = Vec::new();
    let mut cmd_idx = args.len();
    let mut after_dashdash = false;
    let mut i = 0;

    while i < args.len() {
        let a = &args[i];
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash && (a == "-i" || a == "--ignore-environment") {
            clear_env = true;
        } else if !after_dashdash && a == "-u" {
            i += 1;
            let Some(k) = args.get(i) else {
                let _ = stderr.write_line("env: -u requires a variable name");
                return 125;
            };
            unsets.push(k.clone());
        } else if !after_dashdash && a.starts_with("--unset=") {
            unsets.push(a["--unset=".len()..].to_string());
        } else if !after_dashdash && a.starts_with("-u") && a.len() > 2 {
            unsets.push(a[2..].to_string());
        } else if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            let _ = stderr.write_line(&format!("env: unsupported flag '{a}'"));
            return 125;
        } else if let Some((k, v)) = a.split_once('=') {
            assigns.push((k.to_string(), v.to_string()));
        } else {
            cmd_idx = i;
            break;
        }
        i += 1;
    }

    let mut env_map: HashMap<std::ffi::OsString, std::ffi::OsString> = if clear_env {
        HashMap::new()
    } else {
        env_orig.clone()
    };
    for u in unsets {
        env_map.retain(|key, _| !env_names_equal(key, OsStr::new(&u)));
    }
    for (k, v) in assigns {
        env_map.retain(|key, _| !env_names_equal(key, OsStr::new(&k)));
        env_map.insert(std::ffi::OsString::from(k), std::ffi::OsString::from(v));
    }

    if cmd_idx < args.len() {
        let cmd_name = &args[cmd_idx];
        let cmd_args = &args[cmd_idx + 1..];
        let (code, o, e, used_ext) = dispatch_subcommand(cmd_name, cmd_args, cwd, &env_map, ctx);
        if used_ext {
            ctx.stats.used_external.store(true, Ordering::Relaxed);
        }
        pipe_bytes(stdout, stderr, o.as_bytes(), e.as_bytes());
        code
    } else {
        let mut pairs: Vec<(String, String)> = env_map
            .iter()
            .map(|(k, v)| (k.to_string_lossy().into_owned(), v.to_string_lossy().into_owned()))
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        let mut out = String::new();
        for (k, v) in pairs {
            out.push_str(&format!("{k}={v}\n"));
        }
        pipe_bytes(stdout, stderr, out.as_bytes(), b"");
        0
    }
}

pub struct FoldCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for FoldCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_fold_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

fn wrap_fold_line(line: &str, width: usize, break_spaces: bool, by_bytes: bool, out: &mut String) {
    if line.is_empty() {
        out.push('\n');
        return;
    }
    let mut rest = line;
    while !rest.is_empty() {
        let mut count = 0usize;
        let mut split_idx = None;
        let mut last_space_end = None;
        for (idx, ch) in rest.char_indices() {
            let step = if by_bytes { ch.len_utf8() } else { 1 };
            if count > 0 && count + step > width {
                split_idx = Some(idx);
                break;
            }
            count += step;
            if break_spaces && (ch == ' ' || ch == '\t') {
                last_space_end = Some(idx + ch.len_utf8());
            }
            if count >= width {
                let next_idx = idx + ch.len_utf8();
                if next_idx < rest.len() {
                    split_idx = Some(next_idx);
                }
                break;
            }
        }
        let cut = match split_idx {
            Some(idx) => {
                if break_spaces {
                    if let Some(sp) = last_space_end {
                        if sp > 0 { sp } else { idx }
                    } else {
                        idx
                    }
                } else {
                    idx
                }
            }
            None => rest.len(),
        };
        out.push_str(&rest[..cut]);
        out.push('\n');
        rest = &rest[cut..];
    }
}

pub(crate) fn run_fold_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut width = 80usize;
    let mut break_spaces = false;
    let mut by_bytes = false;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    let mut i = 0;

    while i < args.len() {
        let a = &args[i];
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash {
            match a.as_str() {
                "-s" | "--spaces" => break_spaces = true,
                "-b" | "--bytes" => by_bytes = true,
                "-w" | "--width" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        let _ = stderr.write_line("fold: -w requires a width");
                        return 1;
                    };
                    match v.parse::<usize>() {
                        Ok(w) if w > 0 => width = w,
                        _ => {
                            let _ = stderr.write_line(&format!("fold: invalid width '{v}'"));
                            return 1;
                        }
                    }
                }
                s if s.starts_with("--width=") => {
                    let v = &s["--width=".len()..];
                    match v.parse::<usize>() {
                        Ok(w) if w > 0 => width = w,
                        _ => {
                            let _ = stderr.write_line(&format!("fold: invalid width '{v}'"));
                            return 1;
                        }
                    }
                }
                s if s.starts_with("-w") && s.len() > 2 => {
                    match s[2..].parse::<usize>() {
                        Ok(w) if w > 0 => width = w,
                        _ => {
                            let _ = stderr.write_line(&format!("fold: invalid width '{}'", &s[2..]));
                            return 1;
                        }
                    }
                }
                s if s.starts_with('-') && s.len() > 1 => {
                    for ch in s[1..].chars() {
                        match ch {
                            's' => break_spaces = true,
                            'b' => by_bytes = true,
                            _ => {
                                let _ = stderr.write_line(&format!("fold: unsupported flag '{s}'"));
                                return 1;
                            }
                        }
                    }
                }
                _ => files.push(a.clone()),
            }
        } else {
            files.push(a.clone());
        }
        i += 1;
    }

    let lines = match read_text_inputs(&files, cwd, ctx, &stdin, "fold", stderr) {
        Ok(l) => l,
        Err(c) => return c,
    };
    let mut out = String::new();
    for line in lines {
        wrap_fold_line(line.trim_end_matches('\r'), width, break_spaces, by_bytes, &mut out);
    }
    pipe_bytes(stdout, stderr, out.as_bytes(), b"");
    0
}

pub struct CompactCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for CompactCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_compact_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(1);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

pub(crate) fn run_compact_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut files = Vec::new();
    let mut after_dashdash = false;
    for a in args {
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            continue;
        }
        if !after_dashdash && a.starts_with('-') && a.len() > 1 {
            let _ = stderr.write_line(&format!("compact: unsupported flag '{a}'"));
            return 1;
        }
        files.push(a.clone());
    }
    let lines = match read_text_inputs(&files, cwd, ctx, &stdin, "compact", stderr) {
        Ok(l) => l,
        Err(c) => return c,
    };
    let clean = output::strip_ansi(&lines.join("\n"));
    let folded = output::fold_compact(&clean);
    pipe_bytes(stdout, stderr, folded.as_bytes(), b"");
    if !folded.is_empty() && !folded.ends_with('\n') {
        let _ = stdout.write_all(b"\n");
    }
    0
}

// ============================================================================
// Mini-`awk` (field extraction, regex patterns, associative aggregation)
// ============================================================================

pub struct AwkCommand {
    pub(crate) ctx: ExecCtx,
}

impl ShellCommand for AwkCommand {
    fn execute(&self, context: ShellCommandContext) -> LocalBoxFuture<'static, ExecuteResult> {
        self.ctx.stats.used_builtin.store(true, Ordering::Relaxed);
        let ctx = self.ctx.clone();
        async move {
            let args = arg_strings(&context.args);
            let cwd = context.state.cwd().clone();
            let stdin = context.stdin;
            let mut stdout = context.stdout;
            let mut stderr = context.stderr;
            let code = tokio::task::spawn_blocking(move || {
                run_awk_sync(&args, &cwd, &ctx, stdin, &mut stdout, &mut stderr)
            })
            .await
            .unwrap_or(2);
            ExecuteResult::from_exit_code(code)
        }
        .boxed_local()
    }
}

#[derive(Clone, Debug, PartialEq)]
enum AwkTok {
    Ident(String),
    Str(String),
    Regex(String),
    Num(f64),
    Field(Box<AwkTok>),
    Sym(String),
    Newline,
}

#[derive(Clone, Debug)]
enum AwkPat {
    Always,
    Begin,
    End,
    Regex(grep_regex::RegexMatcher),
    Expr(Vec<AwkTok>),
}

#[derive(Clone, Debug)]
struct AwkRule {
    pat: AwkPat,
    body: Vec<AwkStmt>,
}

#[derive(Clone, Debug)]
enum AwkStmt {
    Print(Vec<Vec<AwkTok>>),
    Printf(Vec<Vec<AwkTok>>),
    Assign { name: String, idx: Option<Vec<AwkTok>>, op: String, rhs: Vec<AwkTok> },
    AssignField { idx_toks: Vec<AwkTok>, op: String, rhs: Vec<AwkTok> },
    Inc { name: String, idx: Option<Vec<AwkTok>>, delta: f64 },
    Delete { arr: String, idx: Option<Vec<AwkTok>> },
    If { cond: Vec<AwkTok>, then_b: Vec<AwkStmt>, else_b: Vec<AwkStmt> },
    ForIn { var: String, arr: String, body: Vec<AwkStmt> },
    ForC {
        init: Option<Box<AwkStmt>>,
        cond: Vec<AwkTok>,
        step: Option<Box<AwkStmt>>,
        body: Vec<AwkStmt>,
    },
    While { cond: Vec<AwkTok>, body: Vec<AwkStmt> },
    Break,
    Continue,
    Next,
    Exit(Option<Vec<AwkTok>>),
    ExprStmt(Vec<AwkTok>),
}

#[derive(Default)]
struct AwkVm {
    vars: HashMap<String, String>,
    arrays: HashMap<String, HashMap<String, String>>,
    num_vars: HashMap<String, f64>,
    num_arrs: HashMap<String, HashMap<String, f64>>,
    pinned: u8,
    fields: Vec<String>,
    nr: usize,
    fnr: usize,
    fs: String,
    ofs: String,
    out: String,
    next_flag: bool,
    break_flag: bool,
    continue_flag: bool,
    exit_code: Option<i32>,
    regex_cache: HashMap<String, Option<grep_regex::RegexMatcher>>,
}

impl AwkVm {
    fn push_field(&mut self, n: &mut usize, s: &str) {
        if *n < self.fields.len() { self.fields[*n].clear(); self.fields[*n].push_str(s); }
        else { self.fields.push(s.to_string()); }
        *n += 1;
    }

    fn split_fields(&mut self, line: &str) {
        let mut n = 0usize;
        self.push_field(&mut n, line);
        if self.fs == " " {
            for part in line.split_whitespace() {
                self.push_field(&mut n, part);
            }
        } else if self.fs.chars().count() == 1 {
            let delim = self.fs.chars().next().unwrap();
            for part in line.split(delim) {
                self.push_field(&mut n, part);
            }
        } else if let Ok(rm) = RegexMatcherBuilder::new().build(&self.fs) {
            let mut last = 0usize;
            let _ = rm.find_iter(line.as_bytes(), |m| {
                if let Some(seg) = line.get(last..m.start()) {
                    self.push_field(&mut n, seg);
                    last = m.end();
                    true
                } else {
                    false
                }
            });
            self.push_field(&mut n, line.get(last..).unwrap_or(""));
        } else {
            for part in line.split(&self.fs.clone()) {
                self.push_field(&mut n, part);
            }
        }
        self.fields.truncate(n);
        self.pinned = 0;
    }

    fn field(&self, idx: usize) -> &str {
        self.fields.get(idx).map(String::as_str).unwrap_or("")
    }

    fn set_field(&mut self, idx: usize, val: String) {
        if idx == 0 {
            self.split_fields(&val);
            return;
        }
        if idx >= self.fields.len() {
            self.fields.resize(idx + 1, String::new());
        }
        self.fields[idx] = val;
        let rebuilt = self.fields[1..].join(&self.ofs);
        if self.fields.is_empty() {
            self.fields.push(rebuilt);
        } else {
            self.fields[0] = rebuilt;
        }
        self.pinned &= !awk_pin("NF");
    }

    fn get_var(&self, name: &str) -> String {
        let pin = awk_pin(name);
        if pin != 0 && (self.pinned & pin) == 0 {
            return match name { "NR" => self.nr.to_string(), "FNR" => self.fnr.to_string(), _ => self.fields.len().saturating_sub(1).to_string() };
        }
        if let Some(n) = self.num_vars.get(name) { return fmt_awk_num(*n); }
        self.vars.get(name).cloned().unwrap_or_default()
    }

    fn set_var(&mut self, name: String, val: String) {
        self.num_vars.remove(&name); self.pinned |= awk_pin(&name); self.vars.insert(name, val);
    }

    fn num_get_var(&self, name: &str) -> f64 {
        let pin = awk_pin(name);
        if pin == 0 || (self.pinned & pin) != 0 { if let Some(n) = self.num_vars.get(name) { return *n; } }
        self.get_var(name).trim().parse().unwrap_or(0.0)
    }

    fn num_set_var(&mut self, name: &str, v: f64) {
        self.pinned |= awk_pin(name);
        if let Some(slot) = self.num_vars.get_mut(name) { *slot = v; } else { self.num_vars.insert(name.to_string(), v); }
    }

    fn get_arr(&self, name: &str, key: &str) -> String {
        if let Some(n) = self.num_arrs.get(name).and_then(|m| m.get(key)) { return fmt_awk_num(*n); }
        self.arrays
            .get(name)
            .and_then(|m| m.get(key))
            .cloned()
            .unwrap_or_default()
    }

    fn set_arr(&mut self, name: &str, key: String, val: String) {
        if let Some(m) = self.num_arrs.get_mut(name) { m.remove(&key); }
        self.arrays.entry(name.to_string()).or_default().insert(key, val);
    }

    fn num_get_arr(&self, name: &str, key: &str) -> f64 {
        self.num_arrs.get(name).and_then(|m| m.get(key)).copied().unwrap_or_else(|| self.get_arr(name, key).trim().parse().unwrap_or(0.0))
    }

    fn num_set_arr(&mut self, name: &str, key: String, v: f64) {
        if let Some(slot) = self.num_arrs.get_mut(name).and_then(|m| m.get_mut(&key)) { *slot = v; return; }
        let _ = self.arrays.entry(name.to_string()).or_default().entry(key.clone()).or_default();
        self.num_arrs.entry(name.to_string()).or_default().insert(key, v);
    }

    fn num_assign(&mut self, name: &str, idx: &Option<Vec<AwkTok>>, op: &str, rval: &str) {
        let b = rval.trim().parse::<f64>().unwrap_or(0.0);
        if let Some(key_toks) = idx {
            let key = self.eval_tokens(key_toks);
            self.num_set_arr(name, key.clone(), awk_binop(op, self.num_get_arr(name, &key), b));
        } else if name == "FS" || name == "OFS" {
            let s = fmt_awk_num(awk_binop(op, self.num_get_var(name), b));
            if name == "FS" { self.fs = s.clone(); } else { self.ofs = s.clone(); }
            self.set_var(name.to_string(), s);
        } else { self.num_set_var(name, awk_binop(op, self.num_get_var(name), b)); }
    }

    fn match_regex(&mut self, pat: &str, hay: &str) -> bool {
        if !self.regex_cache.contains_key(pat) {
            let compiled = RegexMatcherBuilder::new().build(pat).ok();
            self.regex_cache.insert(pat.to_string(), compiled);
        }
        self.regex_cache
            .get(pat)
            .and_then(|opt| opt.as_ref())
            .and_then(|rm| rm.is_match(hay.as_bytes()).ok())
            .unwrap_or(false)
    }

    fn eval_tokens(&mut self, toks: &[AwkTok]) -> String {
        if toks.is_empty() {
            return String::new();
        }
        // Binary logical || / &&
        if let Some(pos) = find_top_sym(toks, "||") {
            let l = is_truthy(&self.eval_tokens(&toks[..pos]));
            let r = if l { true } else { is_truthy(&self.eval_tokens(&toks[pos + 1..])) };
            return if l || r { "1" } else { "0" }.to_string();
        }
        if let Some(pos) = find_top_sym(toks, "&&") {
            let l = is_truthy(&self.eval_tokens(&toks[..pos]));
            if !l {
                return "0".to_string();
            }
            let r = is_truthy(&self.eval_tokens(&toks[pos + 1..]));
            return if r { "1" } else { "0" }.to_string();
        }
        // Regex match ~ / !~
        for op in ["~", "!~"] {
            if let Some(pos) = find_top_sym(toks, op) {
                let lhs = self.eval_tokens(&toks[..pos]);
                let pat = match toks.get(pos + 1) {
                    Some(AwkTok::Regex(r)) => r.clone(),
                    _ => self.eval_tokens(&toks[pos + 1..]),
                };
                let matched = self.match_regex(&pat, &lhs);
                let ok = if op == "~" { matched } else { !matched };
                return if ok { "1" } else { "0" }.to_string();
            }
        }
        // Comparisons
        for op in ["==", "!=", "<=", ">=", "<", ">"] {
            if let Some(pos) = find_top_sym(toks, op) {
                let l = self.eval_tokens(&toks[..pos]);
                let r = self.eval_tokens(&toks[pos + 1..]);
                let res = match (l.trim().parse::<f64>(), r.trim().parse::<f64>()) {
                    (Ok(a), Ok(b)) => match op {
                        "==" => a == b,
                        "!=" => a != b,
                        "<" => a < b,
                        "<=" => a <= b,
                        ">" => a > b,
                        ">=" => a >= b,
                        _ => false,
                    },
                    _ => match op {
                        "==" => l == r,
                        "!=" => l != r,
                        "<" => l < r,
                        "<=" => l <= r,
                        ">" => l > r,
                        ">=" => l >= r,
                        _ => false,
                    },
                };
                return if res { "1" } else { "0" }.to_string();
            }
        }
        // Addition / Subtraction (skip unary leading +/- and +/- right after another operator)
        if let Some(pos) = find_top_add_sub_rev(toks) {
            let a = self.eval_tokens(&toks[..pos]).trim().parse::<f64>().unwrap_or(0.0);
            let b = self.eval_tokens(&toks[pos + 1..]).trim().parse::<f64>().unwrap_or(0.0);
            let v = if matches!(&toks[pos], AwkTok::Sym(s) if s == "+") { a + b } else { a - b };
            return fmt_awk_num(v);
        }
        // Mul / Div / Mod
        if let Some(pos) = find_top_sym_rev(toks, &["*", "/", "%"]) {
            let a = self.eval_tokens(&toks[..pos]).trim().parse::<f64>().unwrap_or(0.0);
            let b = self.eval_tokens(&toks[pos + 1..]).trim().parse::<f64>().unwrap_or(0.0);
            let op = match &toks[pos] {
                AwkTok::Sym(s) => s.as_str(),
                _ => "*",
            };
            let v = match op {
                "*" => a * b,
                "/" => if b != 0.0 { a / b } else { 0.0 },
                "%" if b != 0.0 => a % b,
                _ => 0.0,
            };
            return fmt_awk_num(v);
        }

        // Unary ! or -
        if let Some(AwkTok::Sym(s)) = toks.first() {
            if s == "!" {
                return if is_truthy(&self.eval_tokens(&toks[1..])) { "0" } else { "1" }.to_string();
            }
            if s == "-" && toks.len() > 1 {
                let n = self.eval_tokens(&toks[1..]).trim().parse::<f64>().unwrap_or(0.0);
                return fmt_awk_num(-n);
            }
        }

        // Parenthesized expression (only if outermost parens match the entire slice)
        if matches!(toks.first(), Some(AwkTok::Sym(s)) if s == "(")
            && matching_close(toks, 0, "(", ")") == Some(toks.len() - 1)
        {
            return self.eval_tokens(&toks[1..toks.len() - 1]);
        }

        // Dynamic field $(expr)
        if matches!(toks.first(), Some(AwkTok::Sym(s)) if s == "$") {
            if matches!(toks.get(1), Some(AwkTok::Sym(s)) if s == "(")
                && matching_close(toks, 1, "(", ")") == Some(toks.len() - 1)
            {
                let idx_val = self
                    .eval_tokens(&toks[2..toks.len() - 1])
                    .trim()
                    .parse::<usize>()
                    .unwrap_or(0);
                return self.field(idx_val).to_string();
            }
            if toks.len() == 2 {
                let idx_val = self.eval_tokens(&toks[1..2]).trim().parse::<usize>().unwrap_or(0);
                return self.field(idx_val).to_string();
            }
        }

        // Built-in functions / array indexing
        if toks.len() >= 3 {
            if let (AwkTok::Ident(fn_name), Some(AwkTok::Sym(op)), Some(AwkTok::Sym(cl))) =
                (&toks[0], toks.get(1), toks.last())
            {
                if op == "(" && cl == ")" && matching_close(toks, 1, "(", ")") == Some(toks.len() - 1) {
                    let arg_groups = split_top_commas(&toks[2..toks.len() - 1]);
                    return self.call_builtin(fn_name, &arg_groups);
                }
                if op == "[" && cl == "]" && matching_close(toks, 1, "[", "]") == Some(toks.len() - 1) {
                    let key = self.eval_tokens(&toks[2..toks.len() - 1]);
                    return self.get_arr(fn_name, &key);
                }
            }
        }

        if toks.len() == 1 {
            return match &toks[0] {
                AwkTok::Str(s) => s.clone(),
                AwkTok::Num(n) => fmt_awk_num(*n),
                AwkTok::Regex(r) => {
                    let line = self.field(0).to_string();
                    let m = self.match_regex(r, &line);
                    if m { "1" } else { "0" }.to_string()
                }
                AwkTok::Ident(id) => self.get_var(id),
                AwkTok::Field(inner) => {
                    let idx_val = self
                        .eval_tokens(std::slice::from_ref(inner.as_ref()))
                        .trim()
                        .parse::<usize>()
                        .unwrap_or(0);
                    self.field(idx_val).to_string()
                }
                AwkTok::Sym(_) | AwkTok::Newline => String::new(),
            };
        }

        // Adjacent concatenation of primary expressions
        let mut concat = String::new();
        let mut idx = 0;
        while idx < toks.len() {
            if matches!(toks.get(idx), Some(AwkTok::Sym(s)) if s == "(") {
                if let Some(end) = matching_close(toks, idx, "(", ")") {
                    concat.push_str(&self.eval_tokens(&toks[idx + 1..end]));
                    idx = end + 1;
                    continue;
                }
            }
            if matches!(toks.get(idx), Some(AwkTok::Sym(s)) if s == "$") {
                if matches!(toks.get(idx + 1), Some(AwkTok::Sym(s)) if s == "(") {
                    if let Some(end) = matching_close(toks, idx + 1, "(", ")") {
                        let f_idx = self
                            .eval_tokens(&toks[idx + 2..end])
                            .trim()
                            .parse::<usize>()
                            .unwrap_or(0);
                        concat.push_str(self.field(f_idx));
                        idx = end + 1;
                        continue;
                    }
                } else if idx + 1 < toks.len() {
                    let f_idx = self
                        .eval_tokens(&toks[idx + 1..idx + 2])
                        .trim()
                        .parse::<usize>()
                        .unwrap_or(0);
                    concat.push_str(self.field(f_idx));
                    idx += 2;
                    continue;
                }
            }
            if let Some(AwkTok::Ident(name)) = toks.get(idx) {
                if matches!(toks.get(idx + 1), Some(AwkTok::Sym(s)) if s == "(") {
                    if let Some(end) = matching_close(toks, idx + 1, "(", ")") {
                        let arg_groups = split_top_commas(&toks[idx + 2..end]);
                        concat.push_str(&self.call_builtin(name, &arg_groups));
                        idx = end + 1;
                        continue;
                    }
                }
                if matches!(toks.get(idx + 1), Some(AwkTok::Sym(s)) if s == "[") {
                    if let Some(end) = matching_close(toks, idx + 1, "[", "]") {
                        let k = self.eval_tokens(&toks[idx + 2..end]);
                        concat.push_str(&self.get_arr(name, &k));
                        idx = end + 1;
                        continue;
                    }
                }
            }
            concat.push_str(&self.eval_tokens(&toks[idx..idx + 1]));
            idx += 1;
        }
        concat
    }

    fn call_builtin(&mut self, name: &str, args: &[Vec<AwkTok>]) -> String {
        match name {
            "length" => {
                let s = args.first().map(|a| self.eval_tokens(a)).unwrap_or_else(|| self.field(0).to_string());
                s.chars().count().to_string()
            }
            "tolower" => args.first().map(|a| self.eval_tokens(a).to_lowercase()).unwrap_or_default(),
            "toupper" => args.first().map(|a| self.eval_tokens(a).to_uppercase()).unwrap_or_default(),
            "int" => {
                let v = args.first().map(|a| self.eval_tokens(a)).unwrap_or_default();
                (v.trim().parse::<f64>().unwrap_or(0.0) as i64).to_string()
            }
            "substr" => {
                let s = args.first().map(|a| self.eval_tokens(a)).unwrap_or_default();
                let raw_start = args
                    .get(1)
                    .and_then(|a| self.eval_tokens(a).trim().parse::<f64>().ok())
                    .unwrap_or(1.0) as isize;
                let start = raw_start.max(1) as usize - 1;
                let len = args
                    .get(2)
                    .and_then(|a| self.eval_tokens(a).trim().parse::<f64>().ok())
                    .map(|v| (v as isize).max(0) as usize);
                let chars: Vec<char> = s.chars().collect();
                if start >= chars.len() {
                    String::new()
                } else if let Some(l) = len {
                    let end = start.saturating_add(l).min(chars.len());
                    chars[start..end].iter().collect()
                } else {
                    chars[start..].iter().collect()
                }
            }
            "index" => {
                let hay = args.first().map(|a| self.eval_tokens(a)).unwrap_or_default();
                let needle = args.get(1).map(|a| self.eval_tokens(a)).unwrap_or_default();
                hay.find(&needle).map(|b| hay[..b].chars().count() + 1).unwrap_or(0).to_string()
            }
            "match" => {
                self.num_vars.remove("RSTART"); self.num_vars.remove("RLENGTH");
                let hay = args.first().map(|a| self.eval_tokens(a)).unwrap_or_default();
                let pat = match args.get(1).and_then(|a| a.first()) {
                    Some(AwkTok::Regex(r)) => r.clone(),
                    _ => args.get(1).map(|a| self.eval_tokens(a)).unwrap_or_default(),
                };
                if let Ok(rm) = RegexMatcherBuilder::new().build(&pat) {
                    if let Ok(Some(m)) = rm.find(hay.as_bytes()) {
                        if hay.is_char_boundary(m.start()) && hay.is_char_boundary(m.end()) {
                            let rstart = hay[..m.start()].chars().count() + 1;
                            let rlen = hay[m.start()..m.end()].chars().count();
                            self.vars.insert("RSTART".into(), rstart.to_string());
                            self.vars.insert("RLENGTH".into(), rlen.to_string());
                            return rstart.to_string();
                        }
                    }
                }
                self.vars.insert("RSTART".into(), "0".into());
                self.vars.insert("RLENGTH".into(), "-1".into());
                "0".to_string()
            }
            "split" => {
                let s = args.first().map(|a| self.eval_tokens(a)).unwrap_or_default();
                let arr_name = match args.get(1).and_then(|a| a.first()) {
                    Some(AwkTok::Ident(n)) => n.clone(),
                    _ => return "0".to_string(),
                };
                let (sep, force_regex) = match args.get(2).map(|v| v.as_slice()) {
                    Some([AwkTok::Regex(r)]) => (r.clone(), true),
                    Some(toks) => (self.eval_tokens(toks), false),
                    None => (self.fs.clone(), false),
                };
                let parts: Vec<String> = if s.is_empty() {
                    Vec::new()
                } else if !force_regex && sep == " " {
                    s.split_whitespace().map(|x| x.to_string()).collect()
                } else if !force_regex && sep.chars().count() == 1 {
                    let delim = sep.chars().next().unwrap();
                    s.split(delim).map(|x| x.to_string()).collect()
                } else if let Ok(rm) = RegexMatcherBuilder::new().build(&sep) {
                    let mut list = Vec::new();
                    let mut last = 0usize;
                    let _ = rm.find_iter(s.as_bytes(), |m| {
                        if m.start() >= last && m.end() > m.start() {
                            if let Some(seg) = s.get(last..m.start()) {
                                list.push(seg.to_string());
                                last = m.end();
                                return true;
                            }
                        }
                        false
                    });
                    list.push(s.get(last..).unwrap_or("").to_string());
                    list
                } else {
                    s.split(&sep).map(|x| x.to_string()).collect()
                };
                let count = parts.len();
                self.num_arrs.remove(&arr_name);
                let map = self.arrays.entry(arr_name).or_default();
                map.clear();
                for (idx, part) in parts.into_iter().enumerate() {
                    map.insert((idx + 1).to_string(), part);
                }
                count.to_string()
            }
            "gsub" | "sub" => {
                let global = name == "gsub";
                let pat = match args.first().and_then(|a| a.first()) {
                    Some(AwkTok::Regex(r)) => r.clone(),
                    _ => args.first().map(|a| self.eval_tokens(a)).unwrap_or_default(),
                };
                let repl = args.get(1).map(|a| self.eval_tokens(a)).unwrap_or_default();
                let target_tok = args.get(2);

                enum SubTarget {
                    WholeLine,
                    Var(String),
                    Arr(String, String),
                    Field(usize),
                    None,
                }

                let (orig, target_dest) = match target_tok {
                    None => (self.field(0).to_string(), SubTarget::WholeLine),
                    Some(t)
                        if t.len() >= 4
                            && matches!(t.first(), Some(AwkTok::Ident(_)))
                            && matches!(t.get(1), Some(AwkTok::Sym(s)) if s == "[")
                            && matching_close(t, 1, "[", "]") == Some(t.len() - 1) =>
                    {
                        let AwkTok::Ident(arr) = &t[0] else { unreachable!() };
                        let key = self.eval_tokens(&t[2..t.len() - 1]);
                        let orig = self.get_arr(arr, &key);
                        (orig, SubTarget::Arr(arr.clone(), key))
                    }
                    Some(t) if t.len() == 1 && matches!(&t[0], AwkTok::Ident(_)) => {
                        let AwkTok::Ident(v) = &t[0] else { unreachable!() };
                        (self.get_var(v), SubTarget::Var(v.clone()))
                    }
                    Some(t) if t.len() == 1 && matches!(&t[0], AwkTok::Field(_)) => {
                        let AwkTok::Field(inner) = &t[0] else { unreachable!() };
                        let idx = self
                            .eval_tokens(std::slice::from_ref(inner.as_ref()))
                            .trim()
                            .parse::<usize>()
                            .unwrap_or(0);
                        (self.field(idx).to_string(), SubTarget::Field(idx))
                    }
                    Some(t)
                        if matches!(t.first(), Some(AwkTok::Sym(s)) if s == "$")
                            && matches!(t.get(1), Some(AwkTok::Sym(s)) if s == "(")
                            && matching_close(t, 1, "(", ")") == Some(t.len() - 1) =>
                    {
                        let idx = self
                            .eval_tokens(&t[2..t.len() - 1])
                            .trim()
                            .parse::<usize>()
                            .unwrap_or(0);
                        (self.field(idx).to_string(), SubTarget::Field(idx))
                    }
                    Some(t) => (self.eval_tokens(t), SubTarget::None),
                };

                let mut count = 0usize;
                let mut res = String::new();
                if let Ok(rm) = RegexMatcherBuilder::new().build(&pat) {
                    let mut last = 0usize;
                    let _ = rm.find_iter(orig.as_bytes(), |m| {
                        let (Some(prefix), Some(matched)) = (orig.get(last..m.start()), orig.get(m.start()..m.end())) else {
                            return false;
                        };
                        res.push_str(prefix);
                        res.push_str(&expand_awk_sub_repl(&repl, matched));
                        last = m.end();
                        count += 1;
                        global
                    });
                    res.push_str(orig.get(last..).unwrap_or(""));
                } else {
                    res = orig;
                }
                match target_dest {
                    SubTarget::WholeLine => self.split_fields(&res),
                    SubTarget::Var(v) => {
                        self.set_var(v, res);
                    }
                    SubTarget::Arr(arr, key) => {
                        self.set_arr(&arr, key, res);
                    }
                    SubTarget::Field(idx) => {
                        self.set_field(idx, res);
                    }
                    SubTarget::None => {}
                }
                count.to_string()
            }
            _ => String::new(),
        }
    }

    fn exec_block(&mut self, stmts: &[AwkStmt]) {
        for stmt in stmts {
            if self.next_flag || self.exit_code.is_some() || self.break_flag || self.continue_flag {
                break;
            }
            match stmt {
                AwkStmt::Print(exprs) => {
                    if exprs.is_empty() {
                        let f0 = self.field(0).to_string();
                        self.out.push_str(&f0);
                        self.out.push('\n');
                    } else {
                        let vals: Vec<String> = exprs.iter().map(|e| self.eval_tokens(e)).collect();
                        self.out.push_str(&vals.join(&self.ofs));
                        self.out.push('\n');
                    }
                }
                AwkStmt::Printf(exprs) => {
                    if !exprs.is_empty() {
                        let fmt = self.eval_tokens(&exprs[0]);
                        let vals: Vec<String> = exprs[1..].iter().map(|e| self.eval_tokens(e)).collect();
                        self.out.push_str(&format_printf_inner(&fmt, &vals, false));
                    }
                }
                AwkStmt::Assign { name, idx, op, rhs } => {
                    let rval = self.eval_tokens(rhs);
                    if op != "=" {
                        self.num_assign(name, idx, op, &rval);
                    } else if let Some(key_toks) = idx {
                        let key = self.eval_tokens(key_toks);
                        let new_val = apply_assign_op(&self.get_arr(name, &key), op, &rval);
                        self.set_arr(name, key, new_val);
                    } else {
                        let cur = self.get_var(name);
                        let new_val = apply_assign_op(&cur, op, &rval);
                        if name == "FS" {
                            self.fs = new_val.clone();
                        } else if name == "OFS" {
                            self.ofs = new_val.clone();
                        }
                        self.set_var(name.clone(), new_val);
                    }
                }
                AwkStmt::AssignField { idx_toks, op, rhs } => {
                    let f_idx = self.eval_tokens(idx_toks).trim().parse::<usize>().unwrap_or(0);
                    let rval = self.eval_tokens(rhs);
                    let new_val = apply_assign_op(self.field(f_idx), op, &rval);
                    self.set_field(f_idx, new_val);
                }
                AwkStmt::Inc { name, idx, delta } => {
                    if let Some(key_toks) = idx {
                        let key = self.eval_tokens(key_toks);
                        self.num_set_arr(name, key.clone(), self.num_get_arr(name, &key) + *delta);
                    } else {
                        self.num_set_var(name, self.num_get_var(name) + *delta);
                    }
                }
                AwkStmt::If { cond, then_b, else_b } => {
                    if is_truthy(&self.eval_tokens(cond)) {
                        self.exec_block(then_b);
                    } else {
                        self.exec_block(else_b);
                    }
                }
                AwkStmt::ForIn { var, arr, body } => {
                    let mut keys: Vec<String> = self
                        .arrays
                        .get(arr)
                        .map(|m| m.keys().cloned().collect())
                        .unwrap_or_default();
                    keys.sort();
                    for k in keys {
                        self.set_var(var.clone(), k);
                        self.exec_block(body);
                        if self.break_flag {
                            self.break_flag = false;
                            break;
                        }
                        if self.continue_flag {
                            self.continue_flag = false;
                        }
                        if self.next_flag || self.exit_code.is_some() {
                            break;
                        }
                    }
                }
                AwkStmt::ForC { init, cond, step, body } => {
                    if let Some(init_stmt) = init {
                        self.exec_block(std::slice::from_ref(init_stmt.as_ref()));
                    }
                    let mut guard = 0usize;
                    while guard < 1_000_000 {
                        if self.next_flag || self.exit_code.is_some() {
                            break;
                        }
                        if !cond.is_empty() && !is_truthy(&self.eval_tokens(cond)) {
                            break;
                        }
                        self.exec_block(body);
                        if self.break_flag {
                            self.break_flag = false;
                            break;
                        }
                        if self.continue_flag {
                            self.continue_flag = false;
                        }
                        if self.next_flag || self.exit_code.is_some() {
                            break;
                        }
                        if let Some(step_stmt) = step {
                            self.exec_block(std::slice::from_ref(step_stmt.as_ref()));
                        }
                        guard += 1;
                    }
                }
                AwkStmt::While { cond, body } => {
                    let mut guard = 0usize;
                    while guard < 1_000_000 {
                        if self.next_flag || self.exit_code.is_some() {
                            break;
                        }
                        if !is_truthy(&self.eval_tokens(cond)) {
                            break;
                        }
                        self.exec_block(body);
                        if self.break_flag {
                            self.break_flag = false;
                            break;
                        }
                        if self.continue_flag {
                            self.continue_flag = false;
                        }
                        guard += 1;
                    }
                }
                AwkStmt::Delete { arr, idx } => {
                    if let Some(key_toks) = idx {
                        let key = self.eval_tokens(key_toks);
                        if let Some(m) = self.arrays.get_mut(arr) {
                            m.remove(&key);
                        }
                        if let Some(m) = self.num_arrs.get_mut(arr) { m.remove(&key); }
                    } else {
                        self.arrays.remove(arr);
                        self.num_arrs.remove(arr);
                    }
                }
                AwkStmt::Break => self.break_flag = true,
                AwkStmt::Continue => self.continue_flag = true,
                AwkStmt::Next => self.next_flag = true,
                AwkStmt::Exit(code_toks) => {
                    let c = code_toks
                        .as_ref()
                        .map(|t| self.eval_tokens(t).trim().parse::<f64>().unwrap_or(0.0) as i32)
                        .unwrap_or(0);
                    self.exit_code = Some(c);
                }
                AwkStmt::ExprStmt(toks) => {
                    let _ = self.eval_tokens(toks);
                }
            }
        }
    }
}

fn awk_pin(name: &str) -> u8 { match name { "NF" => 1, "NR" => 2, "FNR" => 4, _ => 0 } }

fn awk_binop(op: &str, a: f64, b: f64) -> f64 {
    match op { "+=" => a + b, "-=" => a - b, "*=" => a * b, "/=" => if b != 0.0 { a / b } else { 0.0 }, _ => b }
}

fn fmt_awk_num(v: f64) -> String {
    if (v - v.round()).abs() < 1e-12 && v.abs() < 1e15 {
        format!("{}", v.round() as i64)
    } else {
        format!("{v}")
    }
}

fn is_truthy(val: &str) -> bool {
    if val.is_empty() {
        return false;
    }
    if let Ok(n) = val.trim().parse::<f64>() {
        n != 0.0
    } else {
        true
    }
}

fn apply_assign_op(cur: &str, op: &str, rhs: &str) -> String {
    if op == "=" {
        return rhs.to_string();
    }
    let a = cur.trim().parse::<f64>().unwrap_or(0.0);
    let b = rhs.trim().parse::<f64>().unwrap_or(0.0);
    let v = match op {
        "+=" => a + b,
        "-=" => a - b,
        "*=" => a * b,
        "/=" => if b != 0.0 { a / b } else { 0.0 },
        _ => b,
    };
    fmt_awk_num(v)
}

fn matching_close(toks: &[AwkTok], open_idx: usize, open_sym: &str, close_sym: &str) -> Option<usize> {
    let mut depth = 0usize;
    for (idx, tok) in toks.iter().enumerate().skip(open_idx) {
        if let AwkTok::Sym(s) = tok {
            if s == open_sym {
                depth += 1;
            } else if s == close_sym {
                depth -= 1;
                if depth == 0 {
                    return Some(idx);
                }
            }
        }
    }
    None
}

fn find_top_sym(toks: &[AwkTok], target: &str) -> Option<usize> {
    let mut paren = 0i32;
    let mut brack = 0i32;
    for (idx, tok) in toks.iter().enumerate() {
        if let AwkTok::Sym(s) = tok {
            match s.as_str() {
                "(" => paren += 1,
                ")" => paren -= 1,
                "[" => brack += 1,
                "]" => brack -= 1,
                other if paren == 0 && brack == 0 && other == target => return Some(idx),
                _ => {}
            }
        }
    }
    None
}

fn expand_awk_sub_repl(repl: &str, matched: &str) -> String {
    let mut out = String::with_capacity(repl.len());
    let mut chars = repl.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            if let Some(&n) = chars.peek() {
                if n == '&' || n == '\\' {
                    out.push(n);
                    chars.next();
                    continue;
                }
            }
            out.push('\\');
        } else if c == '&' {
            out.push_str(matched);
        } else {
            out.push(c);
        }
    }
    out
}

fn find_top_add_sub_rev(toks: &[AwkTok]) -> Option<usize> {
    let mut paren = 0i32;
    let mut brack = 0i32;
    for (idx, tok) in toks.iter().enumerate().rev() {
        if let AwkTok::Sym(s) = tok {
            match s.as_str() {
                ")" => paren += 1,
                "(" => paren -= 1,
                "]" => brack += 1,
                "[" => brack -= 1,
                "+" | "-" if paren == 0 && brack == 0 => {
                    if idx == 0 {
                        continue;
                    }
                    let unary = matches!(
                        toks.get(idx - 1),
                        Some(AwkTok::Sym(prev)) if !matches!(prev.as_str(), ")" | "]")
                    );
                    if !unary {
                        return Some(idx);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn strip_awk_newlines(toks: &[AwkTok]) -> Vec<AwkTok> {
    toks.iter()
        .filter(|t| !matches!(t, AwkTok::Newline))
        .cloned()
        .collect()
}

fn find_top_sym_rev(toks: &[AwkTok], targets: &[&str]) -> Option<usize> {
    let mut paren = 0i32;
    let mut brack = 0i32;
    for (idx, tok) in toks.iter().enumerate().rev() {
        if let AwkTok::Sym(s) = tok {
            match s.as_str() {
                ")" => paren += 1,
                "(" => paren -= 1,
                "]" => brack += 1,
                "[" => brack -= 1,
                other if paren == 0 && brack == 0 && targets.contains(&other) => return Some(idx),
                _ => {}
            }
        }
    }
    None
}

fn split_top_commas(toks: &[AwkTok]) -> Vec<Vec<AwkTok>> {
    if toks.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut paren = 0i32;
    let mut brack = 0i32;
    for tok in toks {
        if let AwkTok::Sym(s) = tok {
            match s.as_str() {
                "(" => paren += 1,
                ")" => paren -= 1,
                "[" => brack += 1,
                "]" => brack -= 1,
                "," if paren == 0 && brack == 0 => {
                    out.push(std::mem::take(&mut cur));
                    continue;
                }
                _ => {}
            }
        }
        cur.push(tok.clone());
    }
    out.push(cur);
    out
}

fn split_top_semicolons(toks: &[AwkTok]) -> Vec<Vec<AwkTok>> {
    let mut out = Vec::new();
    let mut cur = Vec::new();
    let mut paren = 0i32;
    let mut brack = 0i32;
    let mut brace = 0i32;
    for tok in toks {
        if let AwkTok::Sym(s) = tok {
            match s.as_str() {
                "(" => paren += 1,
                ")" => paren -= 1,
                "[" => brack += 1,
                "]" => brack -= 1,
                "{" => brace += 1,
                "}" => brace -= 1,
                ";" if paren == 0 && brack == 0 && brace == 0 => {
                    out.push(std::mem::take(&mut cur));
                    continue;
                }
                _ => {}
            }
        }
        cur.push(tok.clone());
    }
    out.push(cur);
    out
}

fn tokenize_awk(src: &str) -> Result<Vec<AwkTok>, String> {
    let mut toks = Vec::new();
    let bytes = src.as_bytes();
    let mut i = 0;
    let mut expect_regex = true;

    while i < bytes.len() {
        let ch = src[i..].chars().next().unwrap();
        if ch == '\n' {
            toks.push(AwkTok::Newline);
            i += 1;
            expect_regex = true;
            continue;
        }
        if ch.is_whitespace() {
            i += ch.len_utf8();
            continue;
        }
        if ch == '#' {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if ch == '"' {
            i += 1;
            let mut s = String::new();
            while i < bytes.len() {
                let c = src[i..].chars().next().unwrap();
                i += c.len_utf8();
                if c == '"' {
                    break;
                } else if c == '\\' && i < bytes.len() {
                    let n = src[i..].chars().next().unwrap();
                    i += n.len_utf8();
                    match n {
                        'n' => s.push('\n'),
                        't' => s.push('\t'),
                        'r' => s.push('\r'),
                        '\\' => {
                            // Preserve \\ so subsequent chars aren't treated as escaped, and avoid double-unescaping
                            s.push('\\');
                        }
                        other => s.push(other),
                    }
                } else {
                    s.push(c);
                }
            }
            toks.push(AwkTok::Str(s));
            expect_regex = false;
            continue;
        }
        if ch == '/' && expect_regex {
            i += 1;
            let mut r = String::new();
            while i < bytes.len() {
                let c = src[i..].chars().next().unwrap();
                i += c.len_utf8();
                if c == '/' {
                    break;
                } else if c == '\\' && i < bytes.len() {
                    let n = src[i..].chars().next().unwrap();
                    i += n.len_utf8();
                    if n != '/' {
                        r.push('\\');
                    }
                    r.push(n);
                } else {
                    r.push(c);
                }
            }
            toks.push(AwkTok::Regex(r));
            expect_regex = false;
            continue;
        }
        if ch == '$' {
            i += 1;
            if i < bytes.len() && bytes[i].is_ascii_digit() {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                let n: f64 = src[start..i].parse().unwrap_or(0.0);
                toks.push(AwkTok::Field(Box::new(AwkTok::Num(n))));
            } else if i < bytes.len() && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                toks.push(AwkTok::Field(Box::new(AwkTok::Ident(src[start..i].to_string()))));
            } else {
                toks.push(AwkTok::Sym("$".to_string()));
            }
            expect_regex = false;
            continue;
        }
        if ch.is_ascii_digit() {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            let n: f64 = src[start..i].parse().unwrap_or(0.0);
            toks.push(AwkTok::Num(n));
            expect_regex = false;
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == '_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let id = src[start..i].to_string();
            expect_regex = matches!(id.as_str(), "print" | "printf" | "return" | "in");
            toks.push(AwkTok::Ident(id));
            continue;
        }

        let two = src.get(i..i + 2).unwrap_or("");
        if matches!(two, "==" | "!=" | "<=" | ">=" | "&&" | "||" | "++" | "--" | "+=" | "-=" | "*=" | "/=" | "!~") {
            toks.push(AwkTok::Sym(two.to_string()));
            i += 2;
            expect_regex = !matches!(two, "++" | "--");
            continue;
        }

        let sym = ch.to_string();
        i += ch.len_utf8();
        expect_regex = !matches!(sym.as_str(), ")" | "]");
        toks.push(AwkTok::Sym(sym));
    }
    Ok(toks)
}

fn parse_awk_program(src: &str) -> Result<Vec<AwkRule>, String> {
    let toks = tokenize_awk(src)?;
    let mut rules = Vec::new();
    let mut i = 0;

    while i < toks.len() {
        while matches!(toks.get(i), Some(AwkTok::Sym(s)) if s == ";")
            || matches!(toks.get(i), Some(AwkTok::Newline))
        {
            i += 1;
        }
        if i >= toks.len() {
            break;
        }

        let pat = if matches!(toks.get(i), Some(AwkTok::Ident(id)) if id == "BEGIN") {
            i += 1;
            while matches!(toks.get(i), Some(AwkTok::Newline)) {
                i += 1;
            }
            AwkPat::Begin
        } else if matches!(toks.get(i), Some(AwkTok::Ident(id)) if id == "END") {
            i += 1;
            while matches!(toks.get(i), Some(AwkTok::Newline)) {
                i += 1;
            }
            AwkPat::End
        } else if matches!(toks.get(i), Some(AwkTok::Sym(s)) if s == "{") {
            AwkPat::Always
        } else {
            let mut pat_toks = Vec::new();
            while i < toks.len() && !matches!(&toks[i], AwkTok::Sym(s) if s == "{") {
                if matches!(&toks[i], AwkTok::Sym(s) if s == ";")
                    || matches!(&toks[i], AwkTok::Newline)
                {
                    break;
                }
                pat_toks.push(toks[i].clone());
                i += 1;
            }
            if pat_toks.len() == 1 {
                if let AwkTok::Regex(r) = &pat_toks[0] {
                    let rm = RegexMatcherBuilder::new()
                        .build(r)
                        .map_err(|e| format!("awk: invalid regex /{r}/: {e}"))?;
                    AwkPat::Regex(rm)
                } else {
                    AwkPat::Expr(pat_toks)
                }
            } else {
                AwkPat::Expr(pat_toks)
            }
        };

        if matches!(toks.get(i), Some(AwkTok::Sym(s)) if s == "{") {
            let end = matching_close(&toks, i, "{", "}").ok_or("awk: unmatched '{'")?;
            let body = parse_awk_stmts(&toks[i + 1..end])?;
            rules.push(AwkRule { pat, body });
            i = end + 1;
        } else {
            rules.push(AwkRule {
                pat,
                body: vec![AwkStmt::Print(Vec::new())],
            });
            if matches!(toks.get(i), Some(AwkTok::Sym(s)) if s == ";")
                || matches!(toks.get(i), Some(AwkTok::Newline))
            {
                i += 1;
            }
        }
    }
    Ok(rules)
}

fn parse_awk_stmts(toks: &[AwkTok]) -> Result<Vec<AwkStmt>, String> {
    let mut stmts = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        while matches!(toks.get(i), Some(AwkTok::Sym(s)) if s == ";")
            || matches!(toks.get(i), Some(AwkTok::Newline))
        {
            i += 1;
        }
        if i >= toks.len() {
            break;
        }
        let (stmt, next_i) = parse_one_awk_stmt(toks, i)?;
        stmts.push(stmt);
        i = next_i;
    }
    Ok(stmts)
}

fn parse_one_awk_stmt(toks: &[AwkTok], i: usize) -> Result<(AwkStmt, usize), String> {
    if matches!(&toks[i], AwkTok::Ident(id) if id == "if") {
        if !matches!(toks.get(i + 1), Some(AwkTok::Sym(s)) if s == "(") {
            return Err("awk: expected '(' after if".into());
        }
        let c_end = matching_close(toks, i + 1, "(", ")").ok_or("awk: unmatched '(' in if")?;
        let cond = strip_awk_newlines(&toks[i + 2..c_end]);
        let (then_b, mut after) = parse_single_or_block(toks, c_end + 1)?;
        let mut lookahead = after;
        while matches!(toks.get(lookahead), Some(AwkTok::Sym(s)) if s == ";")
            || matches!(toks.get(lookahead), Some(AwkTok::Newline))
        {
            lookahead += 1;
        }
        let mut else_b = Vec::new();
        if matches!(toks.get(lookahead), Some(AwkTok::Ident(id)) if id == "else") {
            let (eb, e_after) = parse_single_or_block(toks, lookahead + 1)?;
            else_b = eb;
            after = e_after;
        }
        return Ok((AwkStmt::If { cond, then_b, else_b }, after));
    }

    if matches!(&toks[i], AwkTok::Ident(id) if id == "while") {
        if !matches!(toks.get(i + 1), Some(AwkTok::Sym(s)) if s == "(") {
            return Err("awk: expected '(' after while".into());
        }
        let c_end = matching_close(toks, i + 1, "(", ")").ok_or("awk: unmatched '(' in while")?;
        let cond = strip_awk_newlines(&toks[i + 2..c_end]);
        let (body, after) = parse_single_or_block(toks, c_end + 1)?;
        return Ok((AwkStmt::While { cond, body }, after));
    }

    if matches!(&toks[i], AwkTok::Ident(id) if id == "for") {
        if !matches!(toks.get(i + 1), Some(AwkTok::Sym(s)) if s == "(") {
            return Err("awk: expected '(' after for".into());
        }
        let c_end = matching_close(toks, i + 1, "(", ")").ok_or("awk: unmatched '(' in for")?;
        let header = strip_awk_newlines(&toks[i + 2..c_end]);
        let (body, after) = parse_single_or_block(toks, c_end + 1)?;
        if header.len() == 3 {
            if let (AwkTok::Ident(v), AwkTok::Ident(kw), AwkTok::Ident(arr)) =
                (&header[0], &header[1], &header[2])
            {
                if kw == "in" {
                    return Ok((
                        AwkStmt::ForIn {
                            var: v.clone(),
                            arr: arr.clone(),
                            body,
                        },
                        after,
                    ));
                }
            }
        }
        let parts = split_top_semicolons(&header);
        if parts.len() != 3 {
            return Err("awk: malformed for(...) header".into());
        }
        let init = if parts[0].is_empty() {
            None
        } else {
            Some(Box::new(parse_awk_simple(&parts[0])?))
        };
        let cond = parts[1].clone();
        let step = if parts[2].is_empty() {
            None
        } else {
            Some(Box::new(parse_awk_simple(&parts[2])?))
        };
        return Ok((AwkStmt::ForC { init, cond, step, body }, after));
    }

    let mut end = i;
    let mut paren = 0i32;
    let mut brack = 0i32;
    while end < toks.len() {
        match &toks[end] {
            AwkTok::Sym(s) if s == "(" => paren += 1,
            AwkTok::Sym(s) if s == ")" => paren -= 1,
            AwkTok::Sym(s) if s == "[" => brack += 1,
            AwkTok::Sym(s) if s == "]" => brack -= 1,
            AwkTok::Sym(s) if (s == ";" || s == "}") && paren <= 0 && brack <= 0 => break,
            AwkTok::Newline if paren <= 0 && brack <= 0 => {
                let cont = end > i
                    && matches!(
                        toks.get(end - 1),
                        Some(AwkTok::Sym(s)) if matches!(s.as_str(), "," | "&&" | "||")
                    );
                if !cont {
                    break;
                }
            }
            _ => {}
        }
        end += 1;
    }
    if end == i {
        return Ok((AwkStmt::ExprStmt(Vec::new()), (end + 1).min(toks.len())));
    }
    let clean_stmt_toks = strip_awk_newlines(&toks[i..end]);
    let stmt = if clean_stmt_toks.is_empty() {
        AwkStmt::ExprStmt(Vec::new())
    } else {
        parse_awk_simple(&clean_stmt_toks)?
    };
    let next_i = if matches!(toks.get(end), Some(AwkTok::Sym(s)) if s == ";")
        || matches!(toks.get(end), Some(AwkTok::Newline))
    {
        end + 1
    } else {
        end
    };
    Ok((stmt, next_i))
}

fn parse_single_or_block(toks: &[AwkTok], mut idx: usize) -> Result<(Vec<AwkStmt>, usize), String> {
    while matches!(toks.get(idx), Some(AwkTok::Newline)) {
        idx += 1;
    }
    if matches!(toks.get(idx), Some(AwkTok::Sym(s)) if s == "{") {
        let end = matching_close(toks, idx, "{", "}").ok_or("awk: unmatched '{'")?;
        Ok((parse_awk_stmts(&toks[idx + 1..end])?, end + 1))
    } else if idx < toks.len() {
        let (stmt, next_i) = parse_one_awk_stmt(toks, idx)?;
        Ok((vec![stmt], next_i))
    } else {
        Ok((Vec::new(), idx))
    }
}

fn parse_awk_simple(toks: &[AwkTok]) -> Result<AwkStmt, String> {
    match &toks[0] {
        AwkTok::Ident(id) if id == "break" => Ok(AwkStmt::Break),
        AwkTok::Ident(id) if id == "continue" => Ok(AwkStmt::Continue),
        AwkTok::Ident(id) if id == "next" => Ok(AwkStmt::Next),
        AwkTok::Ident(id) if id == "delete" => {
            let Some(AwkTok::Ident(arr)) = toks.get(1) else {
                return Err("awk: delete requires an array or element".into());
            };
            let idx_opt = if matches!(toks.get(2), Some(AwkTok::Sym(s)) if s == "[") {
                let end = matching_close(toks, 2, "[", "]").ok_or("awk: unmatched '[' in delete")?;
                Some(toks[3..end].to_vec())
            } else {
                None
            };
            Ok(AwkStmt::Delete {
                arr: arr.clone(),
                idx: idx_opt,
            })
        }
        AwkTok::Sym(op) if (op == "++" || op == "--") && toks.len() >= 2 => {
            if let AwkTok::Ident(name) = &toks[1] {
                let idx_opt = if matches!(toks.get(2), Some(AwkTok::Sym(s)) if s == "[") {
                    matching_close(toks, 2, "[", "]").map(|end| toks[3..end].to_vec())
                } else {
                    None
                };
                return Ok(AwkStmt::Inc {
                    name: name.clone(),
                    idx: idx_opt,
                    delta: if op == "++" { 1.0 } else { -1.0 },
                });
            }
            if let AwkTok::Field(inner) = &toks[1] {
                return Ok(AwkStmt::AssignField {
                    idx_toks: vec![(**inner).clone()],
                    op: if op == "++" { "+=".into() } else { "-=".into() },
                    rhs: vec![AwkTok::Num(1.0)],
                });
            }
            Ok(AwkStmt::ExprStmt(toks.to_vec()))
        }
        AwkTok::Ident(id) if id == "exit" => {
            let expr = if toks.len() > 1 {
                Some(toks[1..].to_vec())
            } else {
                None
            };
            Ok(AwkStmt::Exit(expr))
        }
        AwkTok::Ident(id) if id == "print" => {
            let arg_toks = &toks[1..];
            let exprs = if arg_toks.is_empty() {
                Vec::new()
            } else {
                split_top_commas(arg_toks)
            };
            Ok(AwkStmt::Print(exprs))
        }
        AwkTok::Ident(id) if id == "printf" => {
            let arg_toks = &toks[1..];
            let trimmed = if matches!(arg_toks.first(), Some(AwkTok::Sym(s)) if s == "(")
                && matching_close(arg_toks, 0, "(", ")") == Some(arg_toks.len() - 1)
            {
                &arg_toks[1..arg_toks.len() - 1]
            } else {
                arg_toks
            };
            Ok(AwkStmt::Printf(split_top_commas(trimmed)))
        }
        AwkTok::Field(inner) => {
            if let Some(AwkTok::Sym(op)) = toks.get(1) {
                if op == "++" || op == "--" {
                    return Ok(AwkStmt::AssignField {
                        idx_toks: vec![(**inner).clone()],
                        op: if op == "++" { "+=".into() } else { "-=".into() },
                        rhs: vec![AwkTok::Num(1.0)],
                    });
                }
                if matches!(op.as_str(), "=" | "+=" | "-=" | "*=" | "/=") {
                    return Ok(AwkStmt::AssignField {
                        idx_toks: vec![(**inner).clone()],
                        op: op.clone(),
                        rhs: toks[2..].to_vec(),
                    });
                }
            }
            Ok(AwkStmt::ExprStmt(toks.to_vec()))
        }
        AwkTok::Sym(s) if s == "$" && matches!(toks.get(1), Some(AwkTok::Sym(p)) if p == "(") => {
            let end = matching_close(toks, 1, "(", ")").ok_or("awk: unmatched '(' in $()")?;
            let idx_toks = toks[2..end].to_vec();
            if let Some(AwkTok::Sym(op)) = toks.get(end + 1) {
                if op == "++" || op == "--" {
                    return Ok(AwkStmt::AssignField {
                        idx_toks,
                        op: if op == "++" { "+=".into() } else { "-=".into() },
                        rhs: vec![AwkTok::Num(1.0)],
                    });
                }
                if matches!(op.as_str(), "=" | "+=" | "-=" | "*=" | "/=") {
                    return Ok(AwkStmt::AssignField {
                        idx_toks,
                        op: op.clone(),
                        rhs: toks[end + 2..].to_vec(),
                    });
                }
            }
            Ok(AwkStmt::ExprStmt(toks.to_vec()))
        }
        AwkTok::Ident(name) => {
            let (idx_opt, after_lhs) = if matches!(toks.get(1), Some(AwkTok::Sym(s)) if s == "[") {
                let end = matching_close(toks, 1, "[", "]").ok_or("awk: unmatched '['")?;
                (Some(toks[2..end].to_vec()), end + 1)
            } else {
                (None, 1)
            };
            if let Some(AwkTok::Sym(op)) = toks.get(after_lhs) {
                if op == "++" || op == "--" {
                    return Ok(AwkStmt::Inc {
                        name: name.clone(),
                        idx: idx_opt,
                        delta: if op == "++" { 1.0 } else { -1.0 },
                    });
                }
                if matches!(op.as_str(), "=" | "+=" | "-=" | "*=" | "/=") {
                    return Ok(AwkStmt::Assign {
                        name: name.clone(),
                        idx: idx_opt,
                        op: op.clone(),
                        rhs: toks[after_lhs + 1..].to_vec(),
                    });
                }
            }
            Ok(AwkStmt::ExprStmt(toks.to_vec()))
        }
        _ => Ok(AwkStmt::ExprStmt(toks.to_vec())),
    }
}

pub(crate) fn run_awk_sync(
    args: &[String],
    cwd: &Path,
    ctx: &ExecCtx,
    stdin: ShellPipeReader,
    stdout: &mut ShellPipeWriter,
    stderr: &mut ShellPipeWriter,
) -> i32 {
    let mut vm = AwkVm {
        fs: " ".to_string(),
        ofs: " ".to_string(),
        ..Default::default()
    };
    let mut program: Option<String> = None;
    let mut files = Vec::new();
    let mut after_dashdash = false;
    let mut i = 0;

    while i < args.len() {
        let a = &args[i];
        if !after_dashdash && a == "--" {
            after_dashdash = true;
            i += 1;
            continue;
        }
        if !after_dashdash {
            match a.as_str() {
                "-F" => {
                    i += 1;
                    let Some(v) = args.get(i) else {
                        let _ = stderr.write_line("awk: -F requires a separator");
                        return 2;
                    };
                    vm.fs = v.clone();
                    vm.vars.insert("FS".to_string(), v.clone());
                }
                "-v" => {
                    i += 1;
                    if let Some(v) = args.get(i) {
                        if let Some((k, val)) = v.split_once('=') {
                            if k == "FS" {
                                vm.fs = val.to_string();
                            } else if k == "OFS" {
                                vm.ofs = val.to_string();
                            }
                            vm.set_var(k.to_string(), val.to_string());
                        }
                    }
                }
                s if s.starts_with("-F") && s.len() > 2 => {
                    vm.fs = s[2..].to_string();
                    vm.vars.insert("FS".to_string(), vm.fs.clone());
                }
                s if s.starts_with("-v") && s.len() > 2 => {
                    if let Some((k, val)) = s[2..].split_once('=') {
                        if k == "FS" {
                            vm.fs = val.to_string();
                        } else if k == "OFS" {
                            vm.ofs = val.to_string();
                        }
                        vm.set_var(k.to_string(), val.to_string());
                    }
                }
                s if s.starts_with('-') && s.len() > 1 => {
                    let _ = stderr.write_line(&format!("awk: unsupported flag '{s}'"));
                    return 2;
                }
                _ => {
                    if program.is_none() {
                        program = Some(a.clone());
                    } else {
                        files.push(a.clone());
                    }
                }
            }
        } else if program.is_none() {
            program = Some(a.clone());
        } else {
            files.push(a.clone());
        }
        i += 1;
    }

    let Some(prog_src) = program else {
        let _ = stderr.write_line("awk: missing program");
        return 2;
    };
    let rules = match parse_awk_program(&prog_src) {
        Ok(r) => r,
        Err(e) => {
            let _ = stderr.write_line(&e);
            return 2;
        }
    };

    for r in &rules {
        if vm.exit_code.is_some() {
            break;
        }
        if matches!(r.pat, AwkPat::Begin) {
            vm.exec_block(&r.body);
        }
    }

    let has_non_begin = rules.iter().any(|r| !matches!(r.pat, AwkPat::Begin));
    if vm.exit_code.is_none() && has_non_begin {
        let targets = if files.is_empty() { vec!["-".to_string()] } else { files };
        for f in targets {
            if vm.exit_code.is_some() {
                break;
            }
            let data_arc: Arc<Vec<u8>> = if f == "-" {
                let mut raw = Vec::new();
                if let Err(e) = stdin.clone().pipe_to(&mut raw) {
                    let _ = stderr.write_line(&format!("awk: {f}: {e}"));
                    return 2;
                }
                Arc::new(raw)
            } else {
                let full = match ctx.resolve_path(cwd, &f, PathAccess::Read) {
                    Ok(p) => p,
                    Err(msg) => {
                        let _ = stderr.write_line(&msg);
                        return 1;
                    }
                };
                match workspace_cache::global().read_file_verified(&full) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = stderr.write_line(&format!("awk: {f}: {e}"));
                        return 2;
                    }
                }
            };
            let text = String::from_utf8_lossy(&data_arc);
            vm.fnr = 0;
            for raw_line in text.lines() {
                if vm.exit_code.is_some() {
                    break;
                }
                let line = raw_line.trim_end_matches('\r');
                vm.nr += 1;
                vm.fnr += 1;
                vm.next_flag = false;
                vm.split_fields(line);

                for r in &rules {
                    if vm.next_flag || vm.exit_code.is_some() {
                        break;
                    }
                    let matched = match &r.pat {
                        AwkPat::Always => true,
                        AwkPat::Begin | AwkPat::End => false,
                        AwkPat::Regex(rm) => rm.is_match(line.as_bytes()).unwrap_or(false),
                        AwkPat::Expr(toks) => is_truthy(&vm.eval_tokens(toks)),
                    };
                    if matched {
                        vm.exec_block(&r.body);
                    }
                }
            }
        }
    }

    let pending_exit = vm.exit_code.take();
    for r in &rules {
        if vm.exit_code.is_some() {
            break;
        }
        if matches!(r.pat, AwkPat::End) {
            vm.exec_block(&r.body);
        }
    }

    pipe_bytes(stdout, stderr, vm.out.as_bytes(), b"");
    vm.exit_code.or(pending_exit).unwrap_or(0)
}

// In-process `date`, `hostname`, `whoami` and `printenv`, each ~1 ms cheaper than spawning the
// real tool. Each returns `None` for anything it does not reproduce exactly, so the caller runs
// the real binary instead.

/// Whether the C library's own `strftime` (C locale here, since Rust never calls `setlocale`)
/// prints what `/bin/date` would under the caller's locale: C, POSIX or US English.
#[cfg(target_os = "macos")]
fn time_locale_matches_c() -> bool {
    let effective = ["LC_ALL", "LC_TIME", "LANG"]
        .iter()
        .find_map(|k| std::env::var(k).ok().filter(|v| !v.is_empty()));
    match effective {
        None => true,
        Some(v) => v == "C" || v == "POSIX" || v.starts_with("C.") || v.starts_with("en_US"),
    }
}

/// `date`, `date -u` and `date [-u] +FORMAT`.
#[cfg(target_os = "macos")]
pub(crate) fn run_date_sync(args: &[String]) -> Option<(i32, String, String)> {
    if !time_locale_matches_c() {
        return None;
    }
    let mut utc = false;
    let mut format: Option<&str> = None;
    for a in args {
        match a.as_str() {
            "-u" | "--utc" | "--universal" if format.is_none() => utc = true,
            f if format.is_none() && f.starts_with('+') => format = Some(&f[1..]),
            _ => return None,
        }
    }
    let fmt = format.unwrap_or("%a %b %e %H:%M:%S %Z %Y");
    // `/bin/date -u` switches TZ to UTC; on a `gmtime` struct `strftime` still takes `%z` from
    // the local zone and `%s`/`%+` through `mktime`, so those need the real `date`.
    if utc && ["%z", "%s", "%+"].iter().any(|seq| fmt.contains(seq)) {
        return None;
    }
    if fmt.is_empty() {
        return Some((0, "\n".to_string(), String::new()));
    }
    let c_fmt = std::ffi::CString::new(fmt).ok()?;
    // SAFETY: `time`, `gmtime_r`, `localtime_r` and `strftime` only write the buffers passed in.
    unsafe {
        let now = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        let converted = if utc {
            libc::gmtime_r(&now, &mut tm)
        } else {
            libc::localtime_r(&now, &mut tm)
        };
        if converted.is_null() {
            return None;
        }
        let mut buf = vec![0u8; 256 + fmt.len() * 16];
        let n = libc::strftime(buf.as_mut_ptr().cast(), buf.len(), c_fmt.as_ptr(), &tm);
        if n == 0 {
            // Either an empty expansion or one that did not fit: let `/bin/date` decide.
            return None;
        }
        buf.truncate(n);
        let mut out = String::from_utf8(buf).ok()?;
        out.push('\n');
        Some((0, out, String::new()))
    }
}

/// `hostname`, `hostname -s` and `hostname -f`.
#[cfg(target_os = "macos")]
pub(crate) fn run_hostname_sync(args: &[String]) -> Option<(i32, String, String)> {
    let short = match args {
        [] => false,
        [flag] if flag == "-s" => true,
        [flag] if flag == "-f" => false,
        _ => return None,
    };
    let mut buf = [0u8; 256];
    // SAFETY: `gethostname` writes at most `buf.len()` bytes into `buf`.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
        return None;
    }
    let end = buf.iter().position(|&b| b == 0)?;
    let mut name = String::from_utf8(buf[..end].to_vec()).ok()?;
    if short {
        if let Some(dot) = name.find('.') {
            name.truncate(dot);
        }
    }
    name.push('\n');
    Some((0, name, String::new()))
}

/// `whoami`: the effective user's login name.
#[cfg(target_os = "macos")]
pub(crate) fn run_whoami_sync(args: &[String]) -> Option<(i32, String, String)> {
    if !args.is_empty() {
        return None;
    }
    // SAFETY: `getpwuid_r` fills `pwd` from `buf`; `result` is null unless the entry was found.
    unsafe {
        let mut pwd: libc::passwd = std::mem::zeroed();
        let mut buf = vec![0 as libc::c_char; 4096];
        let mut result: *mut libc::passwd = std::ptr::null_mut();
        let rc = libc::getpwuid_r(libc::geteuid(), &mut pwd, buf.as_mut_ptr(), buf.len(), &mut result);
        if rc != 0 || result.is_null() || pwd.pw_name.is_null() {
            return None;
        }
        let name = std::ffi::CStr::from_ptr(pwd.pw_name).to_str().ok()?;
        Some((0, format!("{name}\n"), String::new()))
    }
}

/// `printenv` and `printenv NAME...` over the environment an external `printenv` would get.
#[cfg(target_os = "macos")]
pub(crate) fn run_printenv_sync(
    args: &[String],
    env: &HashMap<std::ffi::OsString, std::ffi::OsString>,
) -> Option<(i32, String, String)> {
    if args.iter().any(|a| a.starts_with('-')) {
        return None;
    }
    let env = if env.is_empty() {
        runner::cached_process_env_ref()
    } else {
        env
    };
    let mut out = String::new();
    if args.is_empty() {
        for (k, v) in env {
            out.push_str(k.to_str()?);
            out.push('=');
            out.push_str(v.to_str()?);
            out.push('\n');
        }
        return Some((0, out, String::new()));
    }
    let mut code = 0;
    for name in args {
        match env.get(OsStr::new(name)) {
            Some(v) => {
                out.push_str(v.to_str()?);
                out.push('\n');
            }
            None => code = 1,
        }
    }
    Some((code, out, String::new()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn in_process_system_tools_match_the_real_binaries() {
        fn real(cmd: &str, args: &[&str]) -> String {
            let out = std::process::Command::new(cmd).args(args).output().unwrap();
            String::from_utf8(out.stdout).unwrap()
        }
        let s = |v: &[&str]| v.iter().map(|a| a.to_string()).collect::<Vec<_>>();
        if time_locale_matches_c() {
            for args in [&["+%Y %Z %z"][..], &["-u", "+%Y %Z %j"], &["+%j|%e|%a %b"]] {
                let (code, out, _) = run_date_sync(&s(args)).unwrap();
                assert_eq!(code, 0);
                assert_eq!(out, real("/bin/date", args), "date {args:?}");
            }
            assert!(run_date_sync(&s(&[])).unwrap().1.ends_with('\n'));
            // Local epoch seconds are right; UTC offsets and epochs go to /bin/date.
            let epoch: u64 = run_date_sync(&s(&["+%s"])).unwrap().1.trim().parse().unwrap();
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
            assert!(now.abs_diff(epoch) <= 2);
            assert!(run_date_sync(&s(&["-u", "+%z"])).is_none());
            assert!(run_date_sync(&s(&["-u", "+%s"])).is_none());
        }
        assert!(run_date_sync(&s(&["-d", "yesterday"])).is_none());
        assert!(run_date_sync(&s(&["-r", "0"])).is_none());
        for args in [&[][..], &["-s"]] {
            assert_eq!(run_hostname_sync(&s(args)).unwrap().1, real("/bin/hostname", args));
        }
        assert!(run_hostname_sync(&s(&["-x"])).is_none());
        assert_eq!(run_whoami_sync(&[]).unwrap().1, real("/usr/bin/whoami", &[]));
        let (code, out, _) = run_printenv_sync(&s(&["HOME", "FASTSH_SURELY_UNSET_VAR"]), &HashMap::new()).unwrap();
        assert_eq!(code, 1);
        assert_eq!(out, real("/usr/bin/printenv", &["HOME"]));
    }

    #[test]
    fn printf_formatting_reuse_and_no_arg_unescaping() {
        let out = format_printf(
            "%-5s %03d %x\\n",
            &["hi".into(), "7".into(), "255".into()],
        );
        assert_eq!(out, "hi    007 ff\n");

        let reused = format_printf("%s,", &["a".into(), "b".into(), "c".into()]);
        assert_eq!(reused, "a,b,c,");

        // In awk printf (unescape_fmt = false), %s values must never be escape-decoded.
        let awk_out = format_printf_inner("%s\n", &[r"a\nb".into()], false);
        assert_eq!(awk_out, "a\\nb\n");
    }

    #[test]
    fn fold_wraps_spaces_and_multibyte_utf8() {
        let mut out = String::new();
        wrap_fold_line("hello world again", 10, true, false, &mut out);
        assert_eq!(out, "hello \nworld \nagain\n");

        let mut utf = String::new();
        wrap_fold_line("αβγδεζ", 3, false, false, &mut utf);
        assert_eq!(utf, "αβγ\nδεζ\n");
    }

    #[tokio::test]
    async fn printf_handles_over_1024_reuse_passes_and_awk_fs_split_regex() {
        let many: Vec<String> = (1..=1500).map(|i| i.to_string()).collect();
        let out = format_printf("%s\n", &many);
        assert_eq!(out.lines().count(), 1500);
        assert!(out.ends_with("1500\n"));

        let res = crate::shell::run_command(
            r#"printf '%s\n' 'a:b12c:d' | awk -v FS=: -v OFS='|' '{ n = split($2, arr, /[0-9]+/); print $1, arr[1], arr[2], n }'"#,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(res.exit_code, 0, "stderr: {}", res.stderr);
        assert_eq!(res.stdout.trim(), "a|b|c|2");

        let pinned_res = crate::shell::run_command("awk -v NR=5 'BEGIN { print NR }'", None, None)
            .await
            .unwrap();
        assert_eq!(pinned_res.exit_code, 0, "stderr: {}", pinned_res.stderr);
        assert_eq!(pinned_res.stdout, "5\n");
    }
}
