use std::collections::{HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, WaitTimeoutResult};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use deno_task_shell::parser::{self, CommandInner, PipelineInner, Sequence, Word, WordPart};
use grep_matcher::Matcher;
use grep_regex::{RegexMatcher, RegexMatcherBuilder};
use crate::output;
use crate::runner::{self, JobHandle, PipeReader, PipeWriter};
use crate::shell::{self, BatchJob};
use crate::workspace_cache;

const MAX_SESSION_BUF_BYTES: usize = 1024 * 1024;
const EOF_DRAIN_GRACE_MS: u64 = 100;

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn wait_timeout_unpoisoned<'a, T>(
    cvar: &Condvar,
    guard: MutexGuard<'a, T>,
    dur: Duration,
) -> (MutexGuard<'a, T>, WaitTimeoutResult) {
    cvar.wait_timeout(guard, dur)
        .unwrap_or_else(|e| e.into_inner())
}

enum WaitForSpec {
    Port(u16),
    Regex(RegexMatcher),
}

enum SessionLaunch {
    Direct(PathBuf, Vec<OsString>),
    Shell(String),
}

struct SessionOutputState {
    buf: VecDeque<u8>,
    /// Bytes ever removed from the front of `buf`, so offsets stay absolute across drains.
    dropped: u64,
    exited: bool,
    exit_code: Option<i32>,
    stdout_eof: bool,
    stderr_eof: bool,
    generation: u64,
}

impl SessionOutputState {
    fn is_fully_finished(&self) -> bool {
        self.exited && self.stdout_eof && self.stderr_eof
    }

    fn push_bytes(&mut self, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        self.generation = self.generation.wrapping_add(1);
        let skipped = data.len().saturating_sub(MAX_SESSION_BUF_BYTES);
        let data = &data[skipped..];
        let overflow = (self.buf.len() + data.len()).saturating_sub(MAX_SESSION_BUF_BYTES);
        self.buf.drain(..overflow);
        self.dropped += (skipped + overflow) as u64;
        self.buf.extend(data);
    }

    /// Absolute offset of the first buffered byte.
    fn start_offset(&self) -> u64 {
        self.dropped
    }

    /// The buffered bytes from absolute offset `from` (clamped to what is still buffered).
    fn window_bytes(&self, from: u64) -> Vec<u8> {
        let skip = (from.saturating_sub(self.dropped) as usize).min(self.buf.len());
        let (a, b) = self.buf.as_slices();
        let mut bytes = Vec::with_capacity(self.buf.len() - skip);
        if skip < a.len() {
            bytes.extend_from_slice(&a[skip..]);
            bytes.extend_from_slice(b);
        } else {
            bytes.extend_from_slice(&b[skip - a.len()..]);
        }
        bytes
    }

    fn drain_string(&mut self) -> String {
        if self.buf.is_empty() {
            return String::new();
        }
        self.dropped += self.buf.len() as u64;
        let bytes: Vec<u8> = self.buf.drain(..).collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

/// Where the next `wait_for` scan of a window starting at `window_start` should begin: at the
/// start of the window's last, still incomplete line. A `wait_for` match never spans a line
/// break (the matcher treats `\n` as a line terminator), so complete lines need no rescan.
fn next_scan_start(window_start: u64, window: &[u8]) -> u64 {
    let last_line = window.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
    window_start + last_line as u64
}

struct Session {
    pid: u32,
    job: JobHandle,
    stdin_write: Arc<Mutex<Option<PipeWriter>>>,
    shared: Arc<(Mutex<SessionOutputState>, Condvar)>,
    threads: Vec<JoinHandle<()>>,
}

/// Manages long-running background sessions separately from one-shot `run` / `run_batch`.
pub struct SessionManager {
    sessions: Mutex<HashMap<String, Session>>,
    next_id: AtomicU64,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    pub fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    #[allow(dead_code)]
    pub fn start_with_root(
        &self,
        cmd: &str,
        cwd: Option<&str>,
        root: Option<&Path>,
    ) -> Result<String, String> {
        self.start_with_root_opts(cmd, cwd, root, None, None)
    }

    pub fn start_with_root_opts(
        &self,
        cmd: &str,
        cwd: Option<&str>,
        root: Option<&Path>,
        wait_for: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> Result<String, String> {
        let t0 = Instant::now();
        let resolved_cwd = match (root, cwd) {
            (Some(r), None) => shell::canonicalize_clean(r).unwrap_or_else(|_| r.to_path_buf()),
            (Some(r), Some(raw)) if raw.trim().is_empty() => {
                shell::canonicalize_clean(r).unwrap_or_else(|_| r.to_path_buf())
            }
            (Some(r), Some(raw)) => {
                let candidate = shell::resolve_arg_path(r, raw);
                shell::check_path_within_root(r, &candidate)?
            }
            (None, _) => shell::resolve_cwd(cwd).map_err(|e| e.to_string())?,
        };
        if !resolved_cwd.is_dir() {
            return Err(format!(
                "session cwd is not an existing directory: {}",
                resolved_cwd.display()
            ));
        }

        // Validate wait_for BEFORE spawning so an invalid regex or port:0 never leaks a child.
        let wait_spec = match wait_for {
            Some(pattern) => Some(parse_wait_for(pattern)?),
            None => None,
        };

        let env = runner::cached_process_env_ref();
        let launch = resolve_session_command(cmd, &resolved_cwd, env)?;

        let mut spawned = match launch {
            SessionLaunch::Direct(program, args) => {
                runner::spawn_isolated(&program, &args, &resolved_cwd, env)?
            }
            SessionLaunch::Shell(raw_cmd) => {
                runner::spawn_shell_command(&raw_cmd, &resolved_cwd, env)?
            }
        };
        let pid = spawned.pid;
        let stdout_h = spawned.stdout_read.take().expect("stdout_read");
        let stderr_h = spawned.stderr_read.take().expect("stderr_read");
        let stdin_h = spawned.stdin_write.take().expect("stdin_write");
        let process_h = spawned.process;

        let shared = Arc::new((
            Mutex::new(SessionOutputState {
                buf: VecDeque::with_capacity(4096),
                dropped: 0,
                exited: false,
                exit_code: None,
                stdout_eof: false,
                stderr_eof: false,
                generation: 0,
            }),
            Condvar::new(),
        ));

        let out_thread = spawn_session_reader(stdout_h, shared.clone(), true);
        let err_thread = spawn_session_reader(stderr_h, shared.clone(), false);
        let shared_wait = shared.clone();
        let watch_thread = thread::spawn(move || {
            let code = runner::wait_process_exit(process_h);
            let (lock, cvar) = &*shared_wait;
            let mut guard = lock_unpoisoned(lock);
            guard.exited = true;
            guard.exit_code = Some(code);
            guard.generation = guard.generation.wrapping_add(1);
            cvar.notify_all();
            drop(guard);
        });

        let id = format!("s{}", self.next_id.fetch_add(1, Ordering::Relaxed));

        let (initial_output, exited, exit_code, matched) = if let Some(spec) = wait_spec.as_ref() {
            let cap_ms = timeout_ms.unwrap_or(10_000).clamp(50, 30_000);
            wait_for_session_condition(&shared, spec, cap_ms)
        } else {
            let cap_ms = timeout_ms.unwrap_or(50).min(5_000);
            wait_until_output_or_exit(&shared, cap_ms)
        };

        let session = Session {
            pid,
            job: spawned.job,
            stdin_write: Arc::new(Mutex::new(Some(stdin_h))),
            shared,
            threads: vec![out_thread, err_thread, watch_thread],
        };

        lock_unpoisoned(&self.sessions).insert(id.clone(), session);

        let ms = t0.elapsed().as_millis();
        let status = match (exited, exit_code, wait_for.is_some() && !matched) {
            (true, Some(code), _) => format!("exited {code}"),
            (_, _, true) => format!("pid {pid} · wait_for timed out"),
            _ => format!("pid {pid}"),
        };
        let header = format!("session {id} started (pid {pid})\n");
        let footer = format!("[{ms}ms · session {id} · {status}]");
        let max_bytes = output::configured_max_output_bytes(output::DEFAULT_RUN_MAX_OUTPUT_BYTES);
        let clean = if max_bytes == 0 {
            initial_output
        } else {
            output::cap_mcp_output(
                initial_output,
                max_bytes.saturating_sub(header.len() + footer.len() + 2).max(256),
            )
        };
        let mut out = header;
        if !clean.is_empty() {
            out.push_str(&clean);
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push_str(&footer);
        Ok(out)
    }

    #[allow(dead_code)]
    pub fn read(&self, id: &str, wait_ms: Option<u64>) -> Result<String, String> {
        self.read_opts(id, wait_ms, None, None)
    }

    pub fn read_opts(
        &self,
        id: &str,
        wait_ms: Option<u64>,
        wait_for: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> Result<String, String> {
        let t0 = Instant::now();
        let wait_spec = match wait_for {
            Some(pattern) => Some(parse_wait_for(pattern)?),
            None => None,
        };
        let shared = {
            let guard = lock_unpoisoned(&self.sessions);
            let sess = guard
                .get(id)
                .ok_or_else(|| format!("unknown session '{id}'"))?;
            sess.shared.clone()
        };

        let (text, exited, exit_code, matched) = if let Some(spec) = wait_spec.as_ref() {
            let cap_ms = timeout_ms.or(wait_ms).unwrap_or(10_000).clamp(50, 30_000);
            wait_for_session_condition(&shared, spec, cap_ms)
        } else {
            let wait_cap = wait_ms.or(timeout_ms).unwrap_or(0).min(10_000);
            wait_until_output_or_exit(&shared, wait_cap)
        };

        let ms = t0.elapsed().as_millis();
        let status = match (exited, exit_code, wait_for.is_some() && !matched) {
            (true, Some(code), _) => format!("exited {code}"),
            (_, _, true) => "running · wait_for timed out".to_string(),
            _ => "running".to_string(),
        };
        let footer = format!("[{ms}ms · session {id} · {status}]");
        let max_bytes = output::configured_max_output_bytes(output::DEFAULT_RUN_MAX_OUTPUT_BYTES);
        let clean = if max_bytes == 0 {
            text
        } else {
            output::cap_mcp_output(
                text,
                max_bytes.saturating_sub(footer.len() + 2).max(256),
            )
        };
        let mut out = String::new();
        if !clean.is_empty() {
            out.push_str(&clean);
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push_str(&footer);
        Ok(out)
    }

    #[allow(dead_code)]
    pub fn write(&self, id: &str, input: &str) -> Result<String, String> {
        self.write_opts(id, input, None, None, None)
    }

    pub fn write_opts(
        &self,
        id: &str,
        input: &str,
        wait_ms: Option<u64>,
        wait_for: Option<&str>,
        timeout_ms: Option<u64>,
    ) -> Result<String, String> {
        let t0 = Instant::now();
        let wait_spec = match wait_for {
            Some(pattern) => Some(parse_wait_for(pattern)?),
            None => None,
        };
        let (stdin_arc, shared) = {
            let guard = lock_unpoisoned(&self.sessions);
            let sess = guard
                .get(id)
                .ok_or_else(|| format!("unknown session '{id}'"))?;
            (sess.stdin_write.clone(), sess.shared.clone())
        };
        {
            let stdin_guard = lock_unpoisoned(&stdin_arc);
            let stdin_h = stdin_guard
                .as_ref()
                .ok_or_else(|| format!("session '{id}' stdin is closed"))?;
            runner::write_all_handle(stdin_h, input.as_bytes())?;
        }

        if wait_for.is_none() && wait_ms.is_none() && timeout_ms.is_none() {
            let ms = t0.elapsed().as_millis();
            return Ok(format!(
                "wrote {} bytes to session {id}\n[{ms}ms · session {id} · wrote {} bytes]",
                input.len(),
                input.len()
            ));
        }

        let (text, exited, exit_code, matched) = if let Some(spec) = wait_spec.as_ref() {
            let cap_ms = timeout_ms.or(wait_ms).unwrap_or(10_000).clamp(50, 30_000);
            wait_for_session_condition(&shared, spec, cap_ms)
        } else {
            let wait_cap = wait_ms.or(timeout_ms).unwrap_or(200).min(10_000);
            wait_until_output_or_exit(&shared, wait_cap)
        };

        let ms = t0.elapsed().as_millis();
        let status = match (exited, exit_code, wait_for.is_some() && !matched) {
            (true, Some(code), _) => format!("exited {code}"),
            (_, _, true) => "running · wait_for timed out".to_string(),
            _ => "running".to_string(),
        };
        let footer = format!("[{ms}ms · session {id} · {status}]");
        let max_bytes = output::configured_max_output_bytes(output::DEFAULT_RUN_MAX_OUTPUT_BYTES);
        let clean = if max_bytes == 0 {
            text
        } else {
            output::cap_mcp_output(
                text,
                max_bytes.saturating_sub(footer.len() + 2).max(256),
            )
        };
        let mut out = String::new();
        if !clean.is_empty() {
            out.push_str(&clean);
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push_str(&footer);
        Ok(out)
    }

    pub fn kill(&self, id: &str) -> Result<String, String> {
        let t0 = Instant::now();
        let mut sess = {
            let mut guard = lock_unpoisoned(&self.sessions);
            guard
                .remove(id)
                .ok_or_else(|| format!("unknown session '{id}'"))?
        };

        let pid = sess.pid;
        // Terminate before taking the stdin lock to unblock any concurrent writer.
        runner::terminate_job(&sess.job, 1);
        drop(lock_unpoisoned(&sess.stdin_write).take());
        drop(sess.job);

        // Wait for reader/watcher threads to flush final bytes and exit
        for handle in sess.threads.drain(..) {
            let _ = handle.join();
        }

        let tail = {
            let (lock, _) = &*sess.shared;
            let mut guard = lock_unpoisoned(lock);
            guard.drain_string()
        };
        let ms = t0.elapsed().as_millis();
        let footer = format!("session {id} (pid {pid}) killed\n[{ms}ms · session {id} killed]");
        let max_bytes = output::configured_max_output_bytes(output::DEFAULT_RUN_MAX_OUTPUT_BYTES);
        let clean_tail = if max_bytes == 0 {
            tail
        } else {
            output::cap_mcp_output(
                tail,
                max_bytes.saturating_sub(footer.len() + 2).max(256),
            )
        };

        let mut out = String::new();
        if !clean_tail.is_empty() {
            out.push_str(&clean_tail);
            if !out.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push_str(&footer);
        Ok(out)
    }
}

fn parse_wait_for(wait_for: &str) -> Result<WaitForSpec, String> {
    if let Some(port_str) = wait_for.strip_prefix("port:") {
        let port: u16 = port_str
            .trim()
            .parse()
            .map_err(|_| format!("invalid port in wait_for '{wait_for}'"))?;
        if port == 0 {
            return Err("invalid port 0 in wait_for".to_string());
        }
        return Ok(WaitForSpec::Port(port));
    }
    let matcher = RegexMatcherBuilder::new()
        .multi_line(true)
        .crlf(true)
        .size_limit(2 * 1024 * 1024)
        .dfa_size_limit(2 * 1024 * 1024)
        .build(wait_for)
        .map_err(|e| format!("invalid wait_for regex '{wait_for}': {e}"))?;
    Ok(WaitForSpec::Regex(matcher))
}

fn wait_until_output_or_exit(
    shared: &Arc<(Mutex<SessionOutputState>, Condvar)>,
    wait_cap_ms: u64,
) -> (String, bool, Option<i32>, bool) {
    let (lock, cvar) = &**shared;
    let mut guard = lock_unpoisoned(lock);
    if wait_cap_ms > 0 {
        let deadline = Instant::now() + Duration::from_millis(wait_cap_ms);
        while guard.buf.is_empty() && !guard.is_fully_finished() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let (ng, wr) = wait_timeout_unpoisoned(cvar, guard, deadline.duration_since(now));
            guard = ng;
            if wr.timed_out() {
                break;
            }
        }
    }
    // If child already exited while pipe reader is closing, give a short drain grace.
    if guard.exited && !(guard.stdout_eof && guard.stderr_eof) {
        let drain_dl = Instant::now() + Duration::from_millis(EOF_DRAIN_GRACE_MS);
        while !(guard.stdout_eof && guard.stderr_eof) {
            let now = Instant::now();
            if now >= drain_dl {
                break;
            }
            let (ng, wr) = wait_timeout_unpoisoned(cvar, guard, drain_dl.duration_since(now));
            guard = ng;
            if wr.timed_out() {
                break;
            }
        }
    }
    (guard.drain_string(), guard.exited, guard.exit_code, true)
}

fn wait_for_session_condition(
    shared: &Arc<(Mutex<SessionOutputState>, Condvar)>,
    spec: &WaitForSpec,
    cap_ms: u64,
) -> (String, bool, Option<i32>, bool) {
    let deadline = Instant::now() + Duration::from_millis(cap_ms);
    let (lock, cvar) = &**shared;

    match spec {
        WaitForSpec::Port(port) => {
            let addr_v4 = SocketAddr::from((Ipv4Addr::LOCALHOST, *port));
            let addr_v6 = SocketAddr::from((Ipv6Addr::LOCALHOST, *port));
            let mut connected = false;
            loop {
                let rem = deadline.saturating_duration_since(Instant::now());
                let probe_timeout = rem.min(Duration::from_millis(60)).max(Duration::from_millis(1));
                if TcpStream::connect_timeout(&addr_v4, probe_timeout).is_ok()
                    || TcpStream::connect_timeout(&addr_v6, probe_timeout).is_ok()
                {
                    connected = true;
                    break;
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    break;
                }
                let mut guard = lock_unpoisoned(lock);
                if guard.exited {
                    break;
                }
                let wait_step = rem.min(Duration::from_millis(40));
                let (ng, _) = wait_timeout_unpoisoned(cvar, guard, wait_step);
                guard = ng;
                if guard.exited || Instant::now() >= deadline {
                    break;
                }
            }
            let mut guard = lock_unpoisoned(lock);
            if guard.exited && !(guard.stdout_eof && guard.stderr_eof) {
                let drain_dl = Instant::now() + Duration::from_millis(EOF_DRAIN_GRACE_MS);
                while !(guard.stdout_eof && guard.stderr_eof) {
                    let now = Instant::now();
                    if now >= drain_dl {
                        break;
                    }
                    let (ng, wr) = wait_timeout_unpoisoned(cvar, guard, drain_dl.duration_since(now));
                    guard = ng;
                    if wr.timed_out() {
                        break;
                    }
                }
            }
            (guard.drain_string(), guard.exited, guard.exit_code, connected)
        }
        WaitForSpec::Regex(matcher) => {
            let is_hit = |raw: &[u8]| {
                let cleaned = output::strip_ansi(&String::from_utf8_lossy(raw));
                matcher.is_match(cleaned.as_bytes()).unwrap_or(false)
            };
            let matched;
            // Each pass scans only what arrived since the last one, plus the incomplete last
            // line, instead of the whole buffer on every chunk.
            let mut scan_from = 0u64;
            let mut guard = lock_unpoisoned(lock);
            loop {
                let window_start = scan_from.max(guard.start_offset());
                let window = guard.window_bytes(window_start);
                let snap_gen = guard.generation;
                drop(guard);

                if is_hit(&window) {
                    matched = true;
                    guard = lock_unpoisoned(lock);
                    break;
                }
                scan_from = next_scan_start(window_start, &window);

                guard = lock_unpoisoned(lock);
                if guard.generation != snap_gen {
                    continue;
                }
                let now = Instant::now();
                if guard.is_fully_finished() || now >= deadline {
                    matched = false;
                    break;
                }
                let wait_step = deadline.saturating_duration_since(now);
                let (ng, _) = wait_timeout_unpoisoned(cvar, guard, wait_step);
                guard = ng;
            }
            (guard.drain_string(), guard.exited, guard.exit_code, matched)
        }
    }
}

impl Drop for SessionManager {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.sessions.lock() {
            for (_, sess) in guard.drain() {
                runner::terminate_job(&sess.job, 1);
                drop(lock_unpoisoned(&sess.stdin_write).take());
            }
        }
    }
}

fn spawn_session_reader(
    mut handle: PipeReader,
    shared: Arc<(Mutex<SessionOutputState>, Condvar)>,
    is_stdout: bool,
) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut buf = [0u8; 8192];
        while let Some(count) = runner::read_pipe(&mut handle, &mut buf) {
            let (lock, cvar) = &*shared;
            if let Ok(mut guard) = lock.lock() {
                guard.push_bytes(&buf[..count]);
                cvar.notify_all();
            }
        }
        let (lock, cvar) = &*shared;
        if let Ok(mut guard) = lock.lock() {
            if is_stdout {
                guard.stdout_eof = true;
            } else {
                guard.stderr_eof = true;
            }
            guard.generation = guard.generation.wrapping_add(1);
            cvar.notify_all();
        }
        drop(handle);
    })
}

fn resolve_session_command(
    cmd: &str,
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Result<SessionLaunch, String> {
    let normalized = shell::preprocess_command(cmd);
    if let Ok(list) = parser::parse(&normalized) {
        if list.items.len() == 1 && !list.items[0].is_async {
            if let Sequence::Pipeline(p) = &list.items[0].sequence {
                if !p.negated {
                    if let PipelineInner::Command(c) = &p.inner {
                        if c.redirect.is_none() {
                            if let CommandInner::Simple(s) = &c.inner {
                                if s.env_vars.is_empty() && !s.args.is_empty() {
                                    if let Some(parts) = try_literal_args(&s.args) {
                                        let program = runner::resolve_executable(
                                            OsStr::new(&parts[0]),
                                            cwd,
                                            env,
                                        );
                                        match program {
                                            Ok(program) => {
                                                let args = parts.into_iter().skip(1).map(OsString::from).collect();
                                                return Ok(SessionLaunch::Direct(program, args));
                                            }
                                            #[cfg(windows)]
                                            Err(error) => return Err(error),
                                            #[cfg(target_os = "macos")]
                                            Err(_) => return Ok(SessionLaunch::Shell(cmd.to_string())),
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(SessionLaunch::Shell(cmd.to_string()))
}

fn try_literal_args(words: &[Word]) -> Option<Vec<String>> {
    let mut out = Vec::with_capacity(words.len());
    for w in words {
        let mut s = String::new();
        for part in w.parts() {
            match part {
                WordPart::Text(t) => {
                    if t.contains('*') || t.contains('?') || t.contains('[') {
                        return None;
                    }
                    s.push_str(t);
                }
                WordPart::Quoted(inner) => {
                    for p in inner {
                        if let WordPart::Text(t) = p {
                            s.push_str(t);
                        } else {
                            return None;
                        }
                    }
                }
                _ => return None,
            }
        }
        out.push(s);
    }
    Some(out)
}

/// Profiles local command latency and checks tools on PATH.
pub async fn run_doctor() -> String {
    let total_start = Instant::now();
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let exe_path = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    let mut report = String::new();
    report.push_str("fastsh doctor\n");
    report.push_str("=============\n");
    report.push_str(&format!("Binary:   {exe_path}\n"));
    let platform = if cfg!(windows) { "Windows" } else { "macOS" };
    report.push_str(&format!("OS / CPU: {platform} · {cpus} logical threads\n"));
    report.push_str(&format!("CWD:      {}\n", cwd.display()));
    report.push_str(&format!("Web search: {}\n", crate::web::search_provider_status()));

    #[cfg(windows)]
    if let Some((root, fs_name, is_refs)) = runner::inspect_volume(&cwd) {
        if is_refs {
            report.push_str(&format!(
                "Storage:  {root} ({fs_name} Dev Drive — optimal for fast builds & Defender async scan)\n"
            ));
        } else {
            report.push_str(&format!(
                "Storage:  {root} ({fs_name} — tip: a Windows 11 ReFS Dev Drive or Defender folder exclusion cuts antivirus scan pauses on tiny spawns)\n"
            ));
        }
    }

    // Warmup
    let _ = shell::run_command("echo ok", None, None).await;

    // 1. Built-in latency (5 runs)
    let mut builtin_samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let t = Instant::now();
        let _ = shell::run_command("echo ok", None, None).await;
        builtin_samples.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    builtin_samples.sort_by(|a, b| a.total_cmp(b));
    let builtin_med = builtin_samples[2];

    // 2. Built-in 12x parallel burst
    let jobs: Vec<BatchJob> = (0..12)
        .map(|_| BatchJob {
            id: None,
            cmd: "ls . | wc -l".to_string(),
            cwd: None,
            timeout_ms: None,
            after: Vec::new(),
            after_any: Vec::new(),
        })
        .collect();
    let burst_out = shell::run_batch(jobs, None).await;

    // 2b. Piped rg self-check & 6x parallel rg (cold vs warm cache)
    let pipe_rg = shell::run_command("echo fastsh_ok | rg fastsh_ok", None, None).await;
    let pipe_ok = pipe_rg
        .map(|o| o.exit_code == 0 && o.stdout.trim() == "fastsh_ok")
        .unwrap_or(false);
    let rg_jobs: Vec<BatchJob> = (0..6)
        .map(|_| BatchJob {
            id: None,
            cmd: "rg -c \"fastsh\" .".to_string(),
            cwd: None,
            timeout_ms: Some(5000),
            after: Vec::new(),
            after_any: Vec::new(),
        })
        .collect();
    let rg_cold = shell::run_batch(rg_jobs.clone(), None).await;
    let rg_warm = shell::run_batch(rg_jobs, None).await;

    let (external_cmd, external_label) = if cfg!(windows) {
        ("cmd /c exit 0", "cmd /c exit")
    } else {
        ("/usr/bin/true", "/usr/bin/true")
    };
    // 3. External native spawn latency (5 runs)
    let mut ext_samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let t = Instant::now();
        if shell::run_command(external_cmd, None, None).await.is_ok_and(|o| o.exit_code == 0) {
            ext_samples.push(t.elapsed().as_secs_f64() * 1000.0);
        }
    }
    ext_samples.sort_by(|a, b| a.total_cmp(b));
    let external_note = ext_samples.get(ext_samples.len() / 2)
        .map_or_else(|| "unavailable".to_string(), |ms| format!("{ms:.2} ms"));

    let (shell_cmd, shell_label) = if cfg!(windows) {
        ("powershell -NoProfile -NonInteractive -Command exit 0", "powershell 5.1 (-NoProfile)")
    } else {
        ("/bin/zsh -f -c 'exit 0'", "zsh (-f)")
    };
    let shell_start = Instant::now();
    let shell_result = shell::run_command(shell_cmd, None, Some(5000)).await;
    let shell_ms = shell_start.elapsed().as_secs_f64() * 1000.0;
    let shell_note = match shell_result {
        Ok(o) if o.exit_code == 0 => {
            let ratio = shell_ms / builtin_med.max(0.05);
            format!("{shell_ms:.1} ms ({ratio:.0}x slower than fastsh built-in)")
        }
        _ => "unavailable".to_string(),
    };

    let (tc, ec, lb, hits, misses) = workspace_cache::global().stats_summary();
    report.push_str("\nLatency check:\n");
    report.push_str(&format!("  built-in (echo ok, median of 5): {builtin_med:.2} ms\n"));
    report.push_str(&format!(
        "  built-in 12x parallel burst:       {} ms\n",
        burst_out.total_elapsed_ms
    ));
    report.push_str(&format!(
        "  6x parallel rg (cold -> warm):     {} ms -> {} ms\n",
        rg_cold.total_elapsed_ms, rg_warm.total_elapsed_ms
    ));
    report.push_str(&format!(
        "  piped `| rg` self-test:            {}\n",
        if pipe_ok { "PASS" } else { "FAIL" }
    ));
    report.push_str(&format!("  {:<34} {external_note}\n", format!("external ({external_label}, median of 5):")));
    report.push_str(&format!("  {:<34} {shell_note}\n", format!("{shell_label}:")));
    report.push_str(&format!(
        "  workspace cache:                   enabled={} (trees={}, entries={}, lru={}KB, hits={}, misses={})\n",
        workspace_cache::global().is_enabled(),
        tc,
        ec,
        lb / 1024,
        hits,
        misses
    ));

    report.push_str("\nTools on PATH:\n");
    for tool in ["git", "python", "node", "cargo", "rojo"] {
        match which::which(tool) {
            Ok(p) => report.push_str(&format!("  {tool:<7} -> {}\n", p.display())),
            Err(_) => report.push_str(&format!("  {tool:<7} -> not found\n")),
        }
    }

    let total_ms = total_start.elapsed().as_millis();
    report.push_str(&format!("\n[{total_ms}ms · doctor]"));
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_state() -> SessionOutputState {
        SessionOutputState {
            buf: VecDeque::new(),
            dropped: 0,
            exited: false,
            exit_code: None,
            stdout_eof: false,
            stderr_eof: false,
            generation: 0,
        }
    }

    #[test]
    fn output_ring_keeps_the_newest_bytes_and_absolute_offsets() {
        let mut st = empty_state();
        st.push_bytes(&vec![b'a'; MAX_SESSION_BUF_BYTES - 2]);
        st.push_bytes(b"0123");
        assert_eq!(st.buf.len(), MAX_SESSION_BUF_BYTES);
        assert_eq!(st.start_offset(), 2);
        assert!(st.window_bytes(MAX_SESSION_BUF_BYTES as u64).ends_with(b"23"));
        assert_eq!(st.window_bytes(MAX_SESSION_BUF_BYTES as u64 + 1), b"3");
        st.push_bytes(&vec![b'z'; MAX_SESSION_BUF_BYTES + 5]);
        assert_eq!(st.buf.len(), MAX_SESSION_BUF_BYTES);
        assert!(st.buf.iter().all(|&b| b == b'z'));
        let drained = st.drain_string();
        assert_eq!(drained.len(), MAX_SESSION_BUF_BYTES);
        assert_eq!(st.start_offset(), 2 * MAX_SESSION_BUF_BYTES as u64 + 7);
    }

    #[test]
    fn next_scan_start_resumes_at_the_incomplete_last_line() {
        assert_eq!(next_scan_start(100, b"no newline yet"), 100);
        assert_eq!(next_scan_start(100, b"one\ntwo\nthr"), 108);
        assert_eq!(next_scan_start(100, b"one\ntwo\n"), 108);
        // The wait_for matcher cannot span lines, which is what makes skipping them exact.
        let WaitForSpec::Regex(m) = parse_wait_for("(?s)one.*two").unwrap() else {
            panic!("regex spec expected");
        };
        assert!(!m.is_match(b"one\ntwo\n").unwrap());
        assert!(m.is_match(b"one and two\n").unwrap());
    }

    #[test]
    fn wait_for_matches_lines_split_across_chunks_and_long_spans_at_exit() {
        let shared = Arc::new((Mutex::new(empty_state()), Condvar::new()));
        let feeder = {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let (lock, cvar) = &*shared;
                for i in 0..2000 {
                    lock_unpoisoned(lock).push_bytes(format!("noise {i}\n").as_bytes());
                    cvar.notify_all();
                }
                for part in [&b"server rea"[..], b"dy on :80", b"80\n"] {
                    std::thread::sleep(Duration::from_millis(5));
                    lock_unpoisoned(lock).push_bytes(part);
                    cvar.notify_all();
                }
            })
        };
        let spec = parse_wait_for("^server ready on :8080$").unwrap();
        let (text, _, _, matched) = wait_for_session_condition(&shared, &spec, 5000);
        feeder.join().unwrap();
        assert!(matched, "split line was not matched");
        assert!(text.contains("server ready on :8080"));

        // One long line arriving in many chunks is matched once it is complete.
        let shared = Arc::new((Mutex::new(empty_state()), Condvar::new()));
        lock_unpoisoned(&shared.0).push_bytes(b"header\nBEGIN");
        let feeder = {
            let shared = shared.clone();
            std::thread::spawn(move || {
                let (lock, cvar) = &*shared;
                for _ in 0..50 {
                    std::thread::sleep(Duration::from_millis(1));
                    lock_unpoisoned(lock).push_bytes(&[b'.'; 200]);
                    cvar.notify_all();
                }
                let mut st = lock_unpoisoned(lock);
                st.push_bytes(b"END\n");
                st.exited = true;
                st.stdout_eof = true;
                st.stderr_eof = true;
                cvar.notify_all();
            })
        };
        let spec = parse_wait_for("^BEGIN\\.+END$").unwrap();
        let (_, _, _, matched) = wait_for_session_condition(&shared, &spec, 5000);
        feeder.join().unwrap();
        assert!(matched, "a long line split into many chunks must match");
    }

    #[test]
    fn session_start_wait_for_banner_and_kill_work() {
        let mgr = SessionManager::new();
        let cmd = if cfg!(windows) {
            "cmd /c echo BEFORE_TOKEN & ping -n 2 127.0.0.1 >nul"
        } else {
            "echo BEFORE_TOKEN; sleep 2"
        };
        let out = mgr
            .start_with_root_opts(
                cmd,
                None,
                None,
                Some("BEFORE_TOKEN"),
                Some(3000),
            )
            .unwrap();
        assert!(out.contains("BEFORE_TOKEN"));
        assert!(!out.contains("wait_for timed out"));
        let id = out
            .split_whitespace()
            .nth(1)
            .expect("session id")
            .to_string();
        let killed = mgr.kill(&id).unwrap();
        assert!(killed.contains("killed"));
    }

    #[test]
    fn kill_unblocks_full_stdin_pipe_writer_without_deadlock() {
        let mgr = Arc::new(SessionManager::new());
        let cmd = if cfg!(windows) {
            "cmd /c ping -n 4 127.0.0.1 >nul"
        } else {
            "/bin/sleep 4"
        };
        let out = mgr
            .start_with_root_opts(
                cmd,
                None,
                None,
                None,
                Some(200),
            )
            .unwrap();
        let id = out
            .split_whitespace()
            .nth(1)
            .expect("session id")
            .to_string();

        let mgr_writer = mgr.clone();
        let id_writer = id.clone();
        let writer_handle = thread::spawn(move || {
            let big = "x".repeat(128 * 1024);
            mgr_writer.write(&id_writer, &big)
        });

        thread::sleep(Duration::from_millis(120));
        let t0 = Instant::now();
        let killed = mgr.kill(&id).unwrap();
        assert!(killed.contains("killed"));
        assert!(
            t0.elapsed() < Duration::from_secs(3),
            "kill took too long ({:?})",
            t0.elapsed()
        );
        let write_res = writer_handle.join().unwrap();
        assert!(write_res.is_err(), "expected blocked write to fail once killed");
    }
}
