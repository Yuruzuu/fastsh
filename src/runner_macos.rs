use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::ffi::{CString, OsStr, OsString};
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

const ORPHAN_DRAIN: Duration = Duration::from_millis(150);
const STOPPED_PIPE_DRAIN: Duration = Duration::from_millis(25);
const ABORT_POLL_SLICE: Duration = Duration::from_millis(50);

const POSIX_SPAWN_SETPGROUP: libc::c_short = 0x0002;
const POSIX_SPAWN_SETSIGDEF: libc::c_short = 0x0004;
const POSIX_SPAWN_SETSIGMASK: libc::c_short = 0x0008;
const POSIX_SPAWN_CLOEXEC_DEFAULT: libc::c_short = 0x4000;

extern "C" {
    fn posix_spawn_file_actions_addchdir_np(
        file_actions: *mut libc::posix_spawn_file_actions_t,
        path: *const libc::c_char,
    ) -> libc::c_int;
    fn posix_spawn_file_actions_addinherit_np(
        file_actions: *mut libc::posix_spawn_file_actions_t,
        filedes: libc::c_int,
    ) -> libc::c_int;
}

pub(crate) const MAX_PIPE_CAPTURE_BYTES: usize = 16 * 1024 * 1024;

/// When a bounded pipe capture truncates a valid UTF-8 stream mid-codepoint,
/// drop the trailing incomplete 1-3 byte sequence so `decode_vec_smart` stays
/// in UTF-8 mode instead of triggering whole-buffer legacy-fallback mojibake.
pub(crate) fn trim_truncated_utf8_tail(buf: &mut Vec<u8>) {
    if let Err(err) = std::str::from_utf8(buf) {
        if err.error_len().is_none() {
            buf.truncate(err.valid_up_to());
        }
    }
}

// A manual reset event is shared by the foreground runner and session writers.
// kqueue waits check the cancellation flag on each bounded poll.
pub type OwnedHandle = AtomicBool;
pub fn create_manual_reset_event() -> Result<OwnedHandle, String> {
    Ok(AtomicBool::new(false))
}
pub fn signal_event(event: &OwnedHandle) {
    event.store(true, Ordering::Release);
}

pub type JobHandle = Arc<ProcessGroup>;

pub struct ProcessGroup {
    leader: Mutex<Option<libc::pid_t>>,
}

impl ProcessGroup {
    fn terminate(&self) {
        let mut leader = self.leader.lock();
        if let Some(pid) = leader.take() {
            // The leader remains unreaped until this call completes, so its PID cannot be reused.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
    }

    fn stopped(&self) -> bool {
        self.leader.lock().is_none()
    }
}

fn wait_pid_status(pid: libc::pid_t) -> io::Result<i32> {
    let mut status: libc::c_int = 0;
    loop {
        let res = unsafe { libc::waitpid(pid, &mut status, 0) };
        if res >= 0 {
            return Ok(decode_wait_status(status));
        }
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

fn decode_wait_status(status: libc::c_int) -> i32 {
    if libc::WIFEXITED(status) {
        libc::WEXITSTATUS(status)
    } else if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        1
    }
}

pub struct Process {
    pid: Option<libc::pid_t>,
    group: JobHandle,
}

impl Process {
    fn reap(mut self) -> io::Result<i32> {
        self.group.terminate();
        let Some(pid) = self.pid.take() else {
            return Ok(1);
        };
        wait_pid_status(pid)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.group.terminate();
        if let Some(pid) = self.pid.take() {
            let _ = wait_pid_status(pid);
        }
    }
}

pub struct PipeWriter {
    file: File,
    group: JobHandle,
}

pub struct ManagedChild {
    pub job: JobHandle,
    process: Option<Process>,
    script_step: bool,
    helper_grace: Duration,
    pub pid: u32,
    pub stdin_write: Option<PipeWriter>,
    stdout_read: File,
    stderr_read: File,
}

pub struct ExternalResult {
    pub stdout: Vec<u8>,
    pub truncated_stdout_bytes: u64,
    pub truncated_stderr_bytes: u64,
    pub stderr: Vec<u8>,
    pub exit_code: i32,
    pub reaped_helpers: usize,
    pub timed_out: bool,
}

type PathCacheMap = HashMap<(u64, OsString, OsString), PathBuf>;

struct CachedEnvp {
    _storage: Vec<CString>,
    ptrs: Vec<*const libc::c_char>,
}

unsafe impl Send for CachedEnvp {}
unsafe impl Sync for CachedEnvp {}

static ENV_CACHE: OnceLock<HashMap<OsString, OsString>> = OnceLock::new();
static ENVP_CACHE: OnceLock<CachedEnvp> = OnceLock::new();
static PATH_CACHE: OnceLock<Mutex<PathCacheMap>> = OnceLock::new();

pub fn cached_process_env_ref() -> &'static HashMap<OsString, OsString> {
    ENV_CACHE.get_or_init(|| std::env::vars_os().collect())
}

pub fn cached_process_env() -> HashMap<OsString, OsString> {
    cached_process_env_ref().clone()
}

fn build_envp(env: &HashMap<OsString, OsString>) -> CachedEnvp {
    let mut storage = Vec::with_capacity(env.len());
    let mut ptrs = Vec::with_capacity(env.len() + 1);
    for (k, v) in env {
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        if kb.is_empty() || kb.contains(&0) || kb.contains(&b'=') || vb.contains(&0) {
            continue;
        }
        let mut entry = Vec::with_capacity(kb.len() + 1 + vb.len() + 1);
        entry.extend_from_slice(kb);
        entry.push(b'=');
        entry.extend_from_slice(vb);
        if let Ok(cs) = CString::new(entry) {
            ptrs.push(cs.as_ptr());
            storage.push(cs);
        }
    }
    ptrs.push(std::ptr::null());
    CachedEnvp {
        _storage: storage,
        ptrs,
    }
}

fn cached_envp_ref() -> &'static CachedEnvp {
    ENVP_CACHE.get_or_init(|| build_envp(cached_process_env_ref()))
}

fn hash_os_str(s: &OsStr) -> u64 {
    let mut h = DefaultHasher::new();
    s.hash(&mut h);
    h.finish()
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() || (meta.permissions().mode() & 0o111) == 0 {
        return false;
    }
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    unsafe { libc::access(c_path.as_ptr(), libc::X_OK) == 0 }
}

pub fn resolve_executable(
    name: &OsStr,
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Result<PathBuf, String> {
    let raw_bytes = name.as_bytes();
    if raw_bytes.contains(&b'/') {
        let p = Path::new(name);
        let candidate = if p.is_absolute() {
            p.to_path_buf()
        } else {
            cwd.join(p)
        };
        if is_executable_file(&candidate) {
            return Ok(candidate);
        }
        if candidate.is_dir() {
            return Err(format!("{}: Is a directory", name.to_string_lossy()));
        }
        if candidate.exists() {
            return Err(format!("{}: Permission denied", name.to_string_lossy()));
        }
        return Err(format!("command not found: {}", name.to_string_lossy()));
    }

    let path_var = env
        .get(OsStr::new("PATH"))
        .map(OsString::as_os_str)
        .unwrap_or(OsStr::new("/usr/bin:/bin"));
    let path_hash = hash_os_str(path_var);
    let path_has_relative =
        std::env::split_paths(path_var).any(|seg| seg.as_os_str().is_empty() || seg.is_relative());
    let cwd_key = if path_has_relative {
        cwd.as_os_str().to_os_string()
    } else {
        OsString::new()
    };
    let name_key = name.to_os_string();

    let cache = PATH_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let cached = cache
        .lock()
        .get(&(path_hash, cwd_key.clone(), name_key.clone()))
        .cloned();
    if let Some(hit) = cached {
        // A tool installed earlier on PATH takes precedence even when the old
        // executable still exists. Never hold the shared lock across disk I/O.
        for dir in std::env::split_paths(path_var) {
            let candidate = cwd.join(dir).join(name);
            if candidate == hit {
                if is_executable_file(&hit) {
                    return Ok(hit);
                }
                break;
            }
            if is_executable_file(&candidate) {
                break;
            }
        }
    }

    let resolved = which::which_in(name, Some(path_var), cwd)
        .map_err(|_| format!("command not found: {}", name.to_string_lossy()))?;

    let mut guard = cache.lock();
    if guard.len() >= 256 {
        guard.clear();
    }
    guard.insert((path_hash, cwd_key, name_key), resolved.clone());
    Ok(resolved)
}

pub fn resolve_all_executables(
    name: &OsStr,
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Vec<PathBuf> {
    if name.as_bytes().contains(&b'/') {
        return resolve_executable(name, cwd, env).into_iter().collect();
    }
    let path = env
        .get(OsStr::new("PATH"))
        .map(OsString::as_os_str)
        .unwrap_or(OsStr::new("/usr/bin:/bin"));
    let mut hits = Vec::new();
    for dir in std::env::split_paths(path) {
        let candidate = cwd.join(dir).join(name);
        if is_executable_file(&candidate) && !hits.contains(&candidate) {
            hits.push(candidate);
        }
    }
    hits
}

fn create_cloexec_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as RawFd; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    if unsafe { libc::fcntl(read_fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0
        || unsafe { libc::fcntl(write_fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((read_fd, write_fd))
}

struct FileActionsGuard(libc::posix_spawn_file_actions_t);

impl FileActionsGuard {
    fn new() -> Result<Self, String> {
        let mut actions: libc::posix_spawn_file_actions_t = std::ptr::null_mut();
        let rc = unsafe { libc::posix_spawn_file_actions_init(&mut actions) };
        if rc != 0 {
            return Err(format!(
                "posix_spawn_file_actions_init: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        Ok(Self(actions))
    }

    fn add_dup_or_inherit(&mut self, src: RawFd, dst: RawFd) -> Result<(), String> {
        let rc = unsafe {
            if src == dst {
                posix_spawn_file_actions_addinherit_np(&mut self.0, dst)
            } else {
                libc::posix_spawn_file_actions_adddup2(&mut self.0, src, dst)
            }
        };
        if rc != 0 {
            return Err(format!(
                "posix_spawn file action: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        Ok(())
    }

    fn add_open_devnull(&mut self, dst: RawFd) -> Result<(), String> {
        let rc = unsafe {
            libc::posix_spawn_file_actions_addopen(
                &mut self.0,
                dst,
                c"/dev/null".as_ptr(),
                libc::O_RDONLY,
                0,
            )
        };
        if rc != 0 {
            return Err(format!(
                "posix_spawn addopen: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        Ok(())
    }

    fn add_chdir(&mut self, cwd: &CString) -> Result<(), String> {
        let rc = unsafe { posix_spawn_file_actions_addchdir_np(&mut self.0, cwd.as_ptr()) };
        if rc != 0 {
            return Err(format!(
                "posix_spawn addchdir: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        Ok(())
    }
}

impl Drop for FileActionsGuard {
    fn drop(&mut self) {
        unsafe {
            libc::posix_spawn_file_actions_destroy(&mut self.0);
        }
    }
}

struct SpawnAttrGuard(libc::posix_spawnattr_t);

impl SpawnAttrGuard {
    fn new_isolated() -> Result<Self, String> {
        let mut attr: libc::posix_spawnattr_t = std::ptr::null_mut();
        let rc = unsafe { libc::posix_spawnattr_init(&mut attr) };
        if rc != 0 {
            return Err(format!(
                "posix_spawnattr_init: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        let mut guard = Self(attr);
        let flags = POSIX_SPAWN_SETPGROUP
            | POSIX_SPAWN_SETSIGDEF
            | POSIX_SPAWN_SETSIGMASK
            | POSIX_SPAWN_CLOEXEC_DEFAULT;
        let rc = unsafe { libc::posix_spawnattr_setflags(&mut guard.0, flags) };
        if rc != 0 {
            return Err(format!(
                "posix_spawnattr_setflags: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        let rc = unsafe { libc::posix_spawnattr_setpgroup(&mut guard.0, 0) };
        if rc != 0 {
            return Err(format!(
                "posix_spawnattr_setpgroup: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        let mut sigdefault: libc::sigset_t = 0;
        unsafe {
            libc::sigemptyset(&mut sigdefault);
            libc::sigaddset(&mut sigdefault, libc::SIGPIPE);
        }
        let rc = unsafe { libc::posix_spawnattr_setsigdefault(&mut guard.0, &sigdefault) };
        if rc != 0 {
            return Err(format!(
                "posix_spawnattr_setsigdefault: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        let mut sigmask: libc::sigset_t = 0;
        unsafe {
            libc::sigemptyset(&mut sigmask);
        }
        let rc = unsafe { libc::posix_spawnattr_setsigmask(&mut guard.0, &sigmask) };
        if rc != 0 {
            return Err(format!(
                "posix_spawnattr_setsigmask: {}",
                io::Error::from_raw_os_error(rc)
            ));
        }
        Ok(guard)
    }
}

impl Drop for SpawnAttrGuard {
    fn drop(&mut self) {
        unsafe {
            libc::posix_spawnattr_destroy(&mut self.0);
        }
    }
}

/// Take ownership of the child ends. The parent must close them as soon as
/// posix_spawn returns so a finished consumer can deliver SIGPIPE upstream.
fn posix_spawn_isolated(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
    stdin_read: Option<OwnedFd>,
    stdout_write: OwnedFd,
    stderr_write: OwnedFd,
) -> Result<libc::pid_t, String> {
    let prog_c = CString::new(program.as_os_str().as_bytes())
        .map_err(|_| format!("{}: path contains NUL byte", program.display()))?;
    let cwd_c = CString::new(cwd.as_os_str().as_bytes())
        .map_err(|_| format!("{}: cwd contains NUL byte", cwd.display()))?;

    let mut argv_storage = Vec::with_capacity(args.len() + 1);
    let mut argv_ptrs = Vec::with_capacity(args.len() + 2);
    argv_ptrs.push(prog_c.as_ptr());
    argv_storage.push(prog_c);
    for arg in args {
        let cs = CString::new(arg.as_bytes())
            .map_err(|_| format!("{}: argument contains NUL byte", program.display()))?;
        argv_ptrs.push(cs.as_ptr());
        argv_storage.push(cs);
    }
    argv_ptrs.push(std::ptr::null());

    let custom_envp;
    let envp_ptr = if std::ptr::eq(env, cached_process_env_ref()) {
        cached_envp_ref().ptrs.as_ptr()
    } else {
        custom_envp = build_envp(env);
        custom_envp.ptrs.as_ptr()
    };

    let mut actions = FileActionsGuard::new()?;
    if let Some(ref r) = stdin_read {
        actions.add_dup_or_inherit(r.as_raw_fd(), libc::STDIN_FILENO)?;
    } else {
        actions.add_open_devnull(libc::STDIN_FILENO)?;
    }
    actions.add_dup_or_inherit(stdout_write.as_raw_fd(), libc::STDOUT_FILENO)?;
    actions.add_dup_or_inherit(stderr_write.as_raw_fd(), libc::STDERR_FILENO)?;
    actions.add_chdir(&cwd_c)?;

    let attr = SpawnAttrGuard::new_isolated()?;

    let mut pid: libc::pid_t = 0;
    let rc = unsafe {
        libc::posix_spawn(
            &mut pid,
            argv_storage[0].as_ptr(),
            &actions.0,
            &attr.0,
            argv_ptrs.as_ptr() as *const *mut libc::c_char,
            envp_ptr as *const *mut libc::c_char,
        )
    };
    if rc != 0 {
        if rc == libc::ENOENT && program.is_file() {
            return Err(format!(
                "{}: bad interpreter: No such file or directory",
                program.display()
            ));
        }
        let err = io::Error::from_raw_os_error(rc);
        return Err(format!("{}: {err}", program.display()));
    }

    Ok(pid)
}

fn child_pipe(name: &str) -> Result<(OwnedFd, OwnedFd), String> {
    create_cloexec_pipe().map_err(|e| format!("create {name} pipe: {e}"))
}

pub(crate) use crate::child_io::{ChildHooks, ChildMode, ChildOutcome, PipeSink};
use crate::{session::Stream, shell::OutputTap};

impl ManagedChild {
    pub(crate) fn spawn(
        program: &Path,
        args: &[OsString],
        cwd: &Path,
        env: &HashMap<OsString, OsString>,
        _: ChildMode,
    ) -> Result<Self, String> {
        let (read, write) = child_pipe("stdin")?;
        set_nonblocking(write.as_raw_fd()).map_err(|err| err.to_string())?;
        let mut child = Self::spawn_with_stdin_file(program, args, cwd, env, Some(read.into()))?;
        child.script_step = false;
        child.stdin_write = Some(PipeWriter {
            file: write.into(),
            group: child.job.clone(),
        });
        Ok(child)
    }
    pub(crate) fn spawn_cmd_raw(
        cmd: &str,
        cwd: &Path,
        env: &HashMap<OsString, OsString>,
    ) -> Result<Self, String> {
        Self::spawn(
            Path::new("/bin/bash"),
            &["-c".into(), cmd.into()],
            cwd,
            env,
            ChildMode::Session,
        )
    }

    pub(crate) fn spawn_with_stdin_file(
        program: &Path,
        args: &[OsString],
        cwd: &Path,
        env: &HashMap<OsString, OsString>,
        input: Option<File>,
    ) -> Result<Self, String> {
        let (stdout_read, stdout_write) = output_pipe("stdout", None)?;
        let (stderr_read, stderr_write) = output_pipe("stderr", None)?;
        let pid = posix_spawn_isolated(
            program,
            args,
            cwd,
            env,
            input.map(Into::into),
            stdout_write,
            stderr_write,
        )?;
        let job = Arc::new(ProcessGroup {
            leader: Mutex::new(Some(pid)),
        });
        let process = Process {
            pid: Some(pid),
            group: job.clone(),
        };
        let helper_grace = Duration::ZERO;
        #[cfg(test)]
        let helper_grace = env
            .get(OsStr::new("FASTSH_TEST_HELPER_END_PAUSE_MS"))
            .and_then(|v| v.to_str()?.parse().ok())
            .map(Duration::from_millis)
            .unwrap_or(helper_grace);
        Ok(Self {
            job,
            script_step: true,
            helper_grace,
            process: Some(process),
            pid: pid as u32,
            stdin_write: None,
            stdout_read: stdout_read.unwrap(),
            stderr_read: stderr_read.unwrap(),
        })
    }

    pub(crate) fn job(&self) -> &JobHandle {
        &self.job
    }
    pub(crate) fn pid(&self) -> u32 {
        self.pid
    }
    pub(crate) fn take_stdin_write(&mut self) -> Option<PipeWriter> {
        self.stdin_write.take()
    }

    // Do not reap the group leader until its helpers are gone. WNOWAIT keeps its pid
    // reserved, so cancellation can safely signal the group even after the main exit.
    pub(crate) fn drive(
        &mut self,
        mode: ChildMode,
        out: &mut PipeSink,
        err: &mut PipeSink,
        deadline: Option<Instant>,
        (abort, event): (&AtomicBool, Option<&OwnedHandle>),
        mut hooks: ChildHooks<'_>,
    ) -> ChildOutcome {
        let mut primary = None;
        let mut exit_seen = None;
        let mut timed_out = false;
        let mut reaped_helpers = 0;
        let mut stopping = None;
        let mut pipes = [(&mut self.stdout_read, out), (&mut self.stderr_read, err)];
        let mut fds = [0, 1].map(|i| libc::pollfd {
            fd: pipes[i].0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });
        let mut buf = [0; 32768];
        loop {
            let now = Instant::now();
            if primary.is_none() {
                primary = observed_status(self.pid as i32);
                if let Some(code) = primary {
                    exit_seen = Some(now);
                    hooks.notify_primary_exit(code);
                }
            }
            if stopping.is_none() {
                timed_out = deadline.is_some_and(|d| now >= d);
                let cancelled =
                    abort.load(Ordering::Acquire) || event.is_some_and(|e| e.load(Ordering::Acquire));
                if timed_out || cancelled || self.job.stopped() || primary.is_some() {
                    let helpers = live_helper_count(&self.job);
                    let step_ended = self.script_step
                        && fds.iter().all(|fd| fd.fd < 0)
                        && exit_seen.is_some_and(|at| now.duration_since(at) >= self.helper_grace);
                    if step_ended
                        || mode == ChildMode::OneShot
                        || timed_out
                        || cancelled
                        || self.job.stopped()
                        || helpers == 0
                    {
                        reaped_helpers = helpers;
                        self.job.terminate();
                        stopping = Some(now + STOPPED_PIPE_DRAIN);
                    }
                }
            }
            let drained = fds.iter().all(|fd| fd.fd < 0);
            if stopping.is_some_and(|end| drained || now >= end) {
                break;
            }
            // A bounded poll also observes cancellation and children that closed both pipes.
            let timeout = if drained || primary.is_some() { 10 } else { 3 };
            if unsafe { libc::poll(fds.as_mut_ptr(), 2, timeout) } < 0 {
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            for (i, fd) in fds.iter_mut().enumerate() {
                if fd.revents == 0 {
                    continue;
                }
                let (file, sink) = &mut pipes[i];
                match file.read(&mut buf) {
                    Ok(0) => {}
                    Ok(n) => {
                        sink.push(&buf[..n]);
                        continue;
                    }
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                        ) =>
                    {
                        continue
                    }
                    Err(_) => {}
                }
                fd.fd = -1;
                hooks.notify_pipe_eof(i == 0);
            }
        }
        let code = self.process.take().unwrap().reap().unwrap_or(1);
        if primary.is_none() {
            hooks.notify_primary_exit(code);
        }
        ChildOutcome {
            exit_code: if timed_out { 124 } else { code },
            reaped_helpers,
            timed_out,
        }
    }
}

fn observed_status(pid: i32) -> Option<i32> {
    // SAFETY: the child is ours and waitid initializes the status on success.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        let rc = libc::waitid(
            libc::P_PID,
            pid as _,
            &mut info,
            libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
        );
        if rc != 0 || info.si_pid == 0 {
            return None;
        }
        Some(if info.si_code == libc::CLD_EXITED {
            info.si_status
        } else {
            128 + info.si_status
        })
    }
}

fn group_members(pid: i32) -> Vec<i32> {
    let mut pids = vec![0i32; 256];
    // SAFETY: Darwin writes at most the buffer size in bytes and returns a pid count.
    let n = unsafe {
        libc::proc_listpgrppids(
            pid,
            pids.as_mut_ptr().cast(),
            std::mem::size_of_val(&pids[..]) as i32,
        )
    };
    pids.truncate(n.max(0) as usize);
    pids
}

pub(crate) fn live_helper_count(job: &ProcessGroup) -> usize {
    job.leader.lock().map_or(0, |pid| {
        group_members(pid).iter().filter(|&&p| p > 0 && p != pid).count()
    })
}

pub(crate) fn active_process_count(job: &ProcessGroup) -> Option<u32> {
    Some(job.leader.lock().map_or(0, |pid| group_members(pid).len() as u32))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_external_with_cap<R: Into<OwnedFd>>(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
    stdin: Option<R>,
    deadline: Option<Instant>,
    abort: &AtomicBool,
    event: Option<&OwnedHandle>,
    cap: usize,
    tap: Option<&OutputTap>,
) -> Result<ExternalResult, String> {
    if cap == MAX_PIPE_CAPTURE_BYTES && tap.is_none() {
        return run_external(program, args, cwd, env, stdin, deadline, abort, event);
    }
    let mut child = ManagedChild::spawn_with_stdin_file(
        program,
        args,
        cwd,
        env,
        stdin.map(|v| File::from(v.into())),
    )?;
    let sink = |stream| PipeSink::tapped(cap, tap.cloned().map(|t| (t, stream)));
    let mut out = sink(Stream::Stdout);
    let mut err = sink(Stream::Stderr);
    let result = child.drive(
        ChildMode::OneShot,
        &mut out,
        &mut err,
        deadline,
        (abort, event),
        ChildHooks::default(),
    );
    Ok(ExternalResult {
        stdout: out.take_bytes(),
        stderr: err.take_bytes(),
        truncated_stdout_bytes: out.dropped_bytes(),
        truncated_stderr_bytes: err.dropped_bytes(),
        exit_code: result.exit_code,
        reaped_helpers: result.reaped_helpers,
        timed_out: result.timed_out,
    })
}

pub(crate) fn free_stack_bytes() -> usize {
    let marker = 0u8;
    // SAFETY: both queries refer to this running thread, whose stack grows down.
    unsafe {
        let thread = libc::pthread_self();
        let bottom = (libc::pthread_get_stackaddr_np(thread) as usize)
            .saturating_sub(libc::pthread_get_stacksize_np(thread));
        (std::ptr::addr_of!(marker) as usize).saturating_sub(bottom)
    }
}

pub(crate) fn inspect_volume(path: &Path) -> Option<(String, String, bool)> {
    let path = CString::new(path.as_os_str().as_bytes()).ok()?;
    // SAFETY: statfs initializes both NUL-terminated name fields on success.
    unsafe {
        let mut st: libc::statfs = std::mem::zeroed();
        if libc::statfs(path.as_ptr(), &mut st) != 0 {
            return None;
        }
        let name = |p| std::ffi::CStr::from_ptr(p).to_string_lossy().into_owned();
        Some((
            name(st.f_mntonname.as_ptr()),
            name(st.f_fstypename.as_ptr()),
            false,
        ))
    }
}

// Darwin resolves interpreters in the kernel and only searches cwd when PATH asks for it.
pub fn with_interpreter(
    typed: &str,
    exe: PathBuf,
    mut args: Vec<OsString>,
    _: &Path,
    _: &HashMap<OsString, OsString>,
) -> Result<(PathBuf, Vec<OsString>), String> {
    // An executable shell script without a shebang needs the shell to interpret it.
    // Keep the spelling of an explicit path for $0. Let Darwin handle real shebangs.
    if exe.extension().is_some_and(|ext| ext == "sh" || ext == "bash")
        && first_line(&exe).is_some_and(|line| line.is_empty())
    {
        let path = if typed.contains('/') {
            OsString::from(typed)
        } else {
            exe.into_os_string()
        };
        args.insert(0, path);
        args.insert(0, "--".into());
        return Ok(("/bin/bash".into(), args));
    }
    Ok((exe, args))
}
pub fn only_in_cwd(_: &Path, _: &Path, _: &HashMap<OsString, OsString>) -> bool {
    false
}
pub fn unresolved_status(message: &str) -> i32 {
    if message.contains("command not found") {
        127
    } else {
        126
    }
}

pub(crate) fn first_line(file: &Path) -> Option<String> {
    let mut start = Vec::new();
    let opened = std::fs::File::open(file).ok()?;
    opened.take(512).read_to_end(&mut start).ok()?;
    let line = start.split(|b| *b == b'\n').next()?;
    if let Some(command) = line.strip_prefix(b"#!") {
        return Some(String::from_utf8_lossy(command).trim().to_string());
    }
    let is_shell = file.extension().is_some_and(|ext| ext == "sh" || ext == "bash");
    is_shell.then(String::new)
}

fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteAbortReason {
    TimedOut,
    Cancelled,
    Shutdown,
    Io,
}

#[derive(Debug)]
pub struct WriteError {
    pub bytes_written: usize,
    pub reason: WriteAbortReason,
    pub message: String,
    pub delivery_uncertain: bool,
}

/// Nonblocking writes with a stall deadline. Once any bytes have reached the
/// child the caller must mark a failed write as desynchronized.
pub fn write_session_input(
    pipe: &PipeWriter,
    input: &[u8],
    stall_timeout: Duration,
    cancel: Option<&AtomicBool>,
    shutdown: Option<&OwnedHandle>,
) -> Result<(), WriteError> {
    let mut written = 0;
    let mut progress = Instant::now();
    while written < input.len() {
        let fail = |reason, message: &str| WriteError {
            bytes_written: written,
            reason,
            message: message.to_owned(),
            delivery_uncertain: false,
        };
        if pipe.group.stopped() || shutdown.is_some_and(|f| f.load(Ordering::Acquire)) {
            return Err(fail(WriteAbortReason::Shutdown, "interrupted by shutdown"));
        }
        if cancel.is_some_and(|f| f.load(Ordering::Relaxed)) {
            return Err(fail(WriteAbortReason::Cancelled, "write cancelled"));
        }
        match (&pipe.file).write(&input[written..]) {
            Ok(0) => return Err(fail(WriteAbortReason::Io, "closed")),
            Ok(n) => {
                written += n;
                progress = Instant::now();
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let remaining = stall_timeout.saturating_sub(progress.elapsed());
                if remaining.is_zero() {
                    return Err(fail(WriteAbortReason::TimedOut, "write timed out"));
                }
                let mut fd = libc::pollfd {
                    fd: pipe.file.as_raw_fd(),
                    events: libc::POLLOUT,
                    revents: 0,
                };
                let wait_ms = remaining.as_millis().clamp(1, 25) as i32;
                // The pipe stays open for as long as the caller holds its input lock.
                if unsafe { libc::poll(&mut fd, 1, wait_ms) } < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() != io::ErrorKind::Interrupted {
                        return Err(fail(WriteAbortReason::Io, &err.to_string()));
                    }
                }
            }
            Err(e) => return Err(fail(WriteAbortReason::Io, &e.to_string())),
        }
    }
    Ok(())
}

pub fn terminate_job(job: &JobHandle, _exit_code: u32) {
    job.terminate();
}

/// Ensures the child's process group is killed and the child is reaped on any early exit.
struct ChildCleanup {
    pid: Option<libc::pid_t>,
}

impl ChildCleanup {
    fn new(pid: libc::pid_t) -> Self {
        Self { pid: Some(pid) }
    }

    fn kill_group(&self) {
        if let Some(pid) = self.pid {
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
    }

    fn reap(mut self) -> io::Result<i32> {
        self.kill_group();
        let Some(pid) = self.pid.take() else {
            return Ok(1);
        };
        wait_pid_status(pid)
    }
}

impl Drop for ChildCleanup {
    fn drop(&mut self) {
        if let Some(pid) = self.pid.take() {
            unsafe { libc::kill(-pid, libc::SIGKILL) };
            let _ = wait_pid_status(pid);
        }
    }
}

fn child_has_exited_nowait(pid: libc::pid_t) -> bool {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let res = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOWAIT | libc::WNOHANG,
        )
    };
    res == 0 && info.si_pid != 0
}

#[derive(Default)]
struct Capture {
    bytes: Vec<u8>,
    omitted: u64,
    binary: bool,
}

impl Capture {
    fn push(&mut self, chunk: &[u8]) {
        self.binary |= chunk.contains(&0);
        let take = chunk.len().min(MAX_PIPE_CAPTURE_BYTES - self.bytes.len());
        self.bytes.extend_from_slice(&chunk[..take]);
        self.omitted += (chunk.len() - take) as u64;
    }

    fn finish(mut self) -> (Vec<u8>, u64) {
        if self.omitted != 0 && !self.binary {
            let before = self.bytes.len();
            trim_truncated_utf8_tail(&mut self.bytes);
            self.omitted += (before - self.bytes.len()) as u64;
        }
        (self.bytes, self.omitted)
    }
}

fn drain_nonblocking(file: &mut File, out: &mut Capture) -> bool {
    let mut buf = [0u8; 16 * 1024];
    // Yield to deadline checks even when a producer can fill the pipe continuously.
    for _ in 0..64 {
        match file.read(&mut buf) {
            Ok(0) => return false,
            Ok(n) => out.push(&buf[..n]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return true,
            Err(_) => return false,
        }
    }
    true
}

fn duration_to_timespec(dur: Duration) -> libc::timespec {
    libc::timespec {
        tv_sec: dur.as_secs().min(i64::MAX as u64) as libc::time_t,
        tv_nsec: dur.subsec_nanos() as libc::c_long,
    }
}

fn drain_after_kill(
    kq_fd: RawFd,
    stdout_file: &mut Option<File>,
    stderr_file: &mut Option<File>,
    stdout_buf: &mut Capture,
    stderr_buf: &mut Capture,
) {
    if let Some(f) = stdout_file.as_mut() {
        if !drain_nonblocking(f, stdout_buf) {
            *stdout_file = None;
        }
    }
    if let Some(f) = stderr_file.as_mut() {
        if !drain_nonblocking(f, stderr_buf) {
            *stderr_file = None;
        }
    }
    if stdout_file.is_none() && stderr_file.is_none() {
        return;
    }

    let drain_end = Instant::now() + STOPPED_PIPE_DRAIN;
    let mut events: [libc::kevent; 4] = unsafe { std::mem::zeroed() };
    while stdout_file.is_some() || stderr_file.is_some() {
        let rem = drain_end.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            break;
        }
        let ts = duration_to_timespec(rem);
        let n = unsafe {
            libc::kevent(
                kq_fd,
                std::ptr::null(),
                0,
                events.as_mut_ptr(),
                events.len() as libc::c_int,
                &ts,
            )
        };
        if n < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if n == 0 {
            break;
        }
        for ev in &events[..n as usize] {
            match ev.udata as usize {
                1 => {
                    if let Some(f) = stdout_file.as_mut() {
                        if !drain_nonblocking(f, stdout_buf) {
                            *stdout_file = None;
                        }
                    }
                }
                2 => {
                    if let Some(f) = stderr_file.as_mut() {
                        if !drain_nonblocking(f, stderr_buf) {
                            *stderr_file = None;
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn run_external<R: Into<OwnedFd>>(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
    stdin_reader: Option<R>,
    deadline: Option<Instant>,
    abort_flag: &AtomicBool,
    abort_event: Option<&OwnedHandle>,
) -> Result<ExternalResult, String> {
    run_external_with_pipes(
        program,
        args,
        cwd,
        env,
        stdin_reader.map(Into::into),
        deadline,
        abort_flag,
        abort_event,
        None,
        None,
    )
}

/// For a pipeline the shell already owns a pipe to the next stage. Let the
/// kernel apply backpressure there. Only allocate and drain private pipes
/// when the caller needs the output returned in ExternalResult.
fn output_pipe(name: &str, direct: Option<OwnedFd>) -> Result<(Option<File>, OwnedFd), String> {
    if let Some(writer) = direct {
        return Ok((None, writer));
    }
    let (reader, writer) = child_pipe(name)?;
    set_nonblocking(reader.as_raw_fd()).map_err(|e| format!("configure {name} pipe: {e}"))?;
    Ok((Some(File::from(reader)), writer))
}

#[allow(clippy::too_many_arguments)]
pub fn run_external_with_pipes(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
    stdin: Option<OwnedFd>,
    deadline: Option<Instant>,
    abort_flag: &AtomicBool,
    abort_event: Option<&OwnedHandle>,
    stdout: Option<OwnedFd>,
    stderr: Option<OwnedFd>,
) -> Result<ExternalResult, String> {
    let mut stdout_capture = Capture::default();
    let mut stderr_capture = Capture::default();
    let mut result = ExternalResult {
        truncated_stdout_bytes: 0,
        truncated_stderr_bytes: 0,
        stdout: Vec::new(),
        stderr: Vec::new(),
        exit_code: 124,
        reaped_helpers: 0,
        timed_out: true,
    };
    if abort_flag.load(Ordering::Relaxed) || deadline.is_some_and(|end| Instant::now() >= end) {
        return Ok(result);
    }

    let (mut stdout_file, stdout_write) = output_pipe("stdout", stdout)?;
    let (mut stderr_file, stderr_write) = output_pipe("stderr", stderr)?;
    let pid = posix_spawn_isolated(program, args, cwd, env, stdin, stdout_write, stderr_write)?;
    let guard = ChildCleanup::new(pid);

    let kq_raw = unsafe { libc::kqueue() };
    if kq_raw < 0 {
        return Err(format!("kqueue failed: {}", io::Error::last_os_error()));
    }
    let kq = unsafe { OwnedFd::from_raw_fd(kq_raw) };
    let _ = unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };

    let proc_event = libc::kevent {
        ident: pid as usize,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: std::ptr::without_provenance_mut(3),
    };
    let mut changes = [proc_event; 3];
    let mut count = 1;
    for (tag, file) in [(1, &stdout_file), (2, &stderr_file)] {
        if let Some(file) = file {
            changes[count] = libc::kevent {
                ident: file.as_raw_fd() as usize,
                filter: libc::EVFILT_READ,
                flags: libc::EV_ADD,
                fflags: 0,
                data: 0,
                udata: std::ptr::without_provenance_mut(tag),
            };
            count += 1;
        }
    }

    let mut events: [libc::kevent; 8] = unsafe { std::mem::zeroed() };
    let zero_ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let n = loop {
        let n = unsafe {
            libc::kevent(
                kq.as_raw_fd(),
                changes.as_ptr(),
                count as libc::c_int,
                events.as_mut_ptr(),
                events.len() as libc::c_int,
                &zero_ts,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("kevent register failed: {err}"));
        }
        break n as usize;
    };

    let mut exited = false;
    let mut proc_filter_error = false;
    for ev in &events[..n] {
        if (ev.flags & libc::EV_ERROR) != 0 {
            if ev.udata as usize == 3 || ev.filter == libc::EVFILT_PROC {
                if ev.data == libc::ESRCH as isize || child_has_exited_nowait(pid) {
                    exited = true;
                } else {
                    proc_filter_error = true;
                }
            }
            continue;
        }
        match ev.udata as usize {
            1 => {
                if let Some(f) = stdout_file.as_mut() {
                    if !drain_nonblocking(f, &mut stdout_capture) {
                        stdout_file = None;
                    }
                }
            }
            2 => {
                if let Some(f) = stderr_file.as_mut() {
                    if !drain_nonblocking(f, &mut stderr_capture) {
                        stderr_file = None;
                    }
                }
            }
            3 => exited = true,
            _ => {}
        }
    }

    if !exited && proc_filter_error && child_has_exited_nowait(pid) {
        exited = true;
    }

    let mut orphan_deadline: Option<Instant> = None;
    let mut timed_out = false;

    loop {
        if exited {
            if let Some(f) = stdout_file.as_mut() {
                if !drain_nonblocking(f, &mut stdout_capture) {
                    stdout_file = None;
                }
            }
            if let Some(f) = stderr_file.as_mut() {
                if !drain_nonblocking(f, &mut stderr_capture) {
                    stderr_file = None;
                }
            }
            if stdout_file.is_none() && stderr_file.is_none() {
                break;
            }
            let now = Instant::now();
            let drain_end = *orphan_deadline.get_or_insert_with(|| {
                let target = now + ORPHAN_DRAIN;
                deadline.map_or(target, |end| end.min(target))
            });
            if now >= drain_end {
                result.reaped_helpers = 1;
                guard.kill_group();
                drain_after_kill(
                    kq.as_raw_fd(),
                    &mut stdout_file,
                    &mut stderr_file,
                    &mut stdout_capture,
                    &mut stderr_capture,
                );
                break;
            }
            let ts = duration_to_timespec(drain_end.saturating_duration_since(now));
            let n = unsafe {
                libc::kevent(
                    kq.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    events.as_mut_ptr(),
                    events.len() as libc::c_int,
                    &ts,
                )
            };
            if n < 0 {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(format!("kevent drain failed: {err}"));
            }
            for ev in &events[..n as usize] {
                match ev.udata as usize {
                    1 => {
                        if let Some(f) = stdout_file.as_mut() {
                            if !drain_nonblocking(f, &mut stdout_capture) {
                                stdout_file = None;
                            }
                        }
                    }
                    2 => {
                        if let Some(f) = stderr_file.as_mut() {
                            if !drain_nonblocking(f, &mut stderr_capture) {
                                stderr_file = None;
                            }
                        }
                    }
                    _ => {}
                }
            }
            continue;
        }

        if abort_flag.load(Ordering::Relaxed) || abort_event.is_some_and(|ev| ev.load(Ordering::Acquire))
        {
            timed_out = true;
            guard.kill_group();
            drain_after_kill(
                kq.as_raw_fd(),
                &mut stdout_file,
                &mut stderr_file,
                &mut stdout_capture,
                &mut stderr_capture,
            );
            break;
        }

        let wait_dur = match deadline {
            Some(end) => {
                let rem = end.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    timed_out = true;
                    guard.kill_group();
                    drain_after_kill(
                        kq.as_raw_fd(),
                        &mut stdout_file,
                        &mut stderr_file,
                        &mut stdout_capture,
                        &mut stderr_capture,
                    );
                    break;
                }
                if proc_filter_error {
                    rem.min(Duration::from_millis(10))
                } else {
                    rem.min(ABORT_POLL_SLICE)
                }
            }
            None => {
                if proc_filter_error {
                    Duration::from_millis(10)
                } else {
                    ABORT_POLL_SLICE
                }
            }
        };

        let ts = duration_to_timespec(wait_dur);
        let n = unsafe {
            libc::kevent(
                kq.as_raw_fd(),
                std::ptr::null(),
                0,
                events.as_mut_ptr(),
                events.len() as libc::c_int,
                &ts,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("kevent wait failed: {err}"));
        }

        for ev in &events[..n as usize] {
            match ev.udata as usize {
                1 => {
                    if let Some(f) = stdout_file.as_mut() {
                        if !drain_nonblocking(f, &mut stdout_capture) {
                            stdout_file = None;
                        }
                    }
                }
                2 => {
                    if let Some(f) = stderr_file.as_mut() {
                        if !drain_nonblocking(f, &mut stderr_capture) {
                            stderr_file = None;
                        }
                    }
                }
                3 => exited = true,
                _ => {}
            }
        }

        if !exited
            && (proc_filter_error || (stdout_file.is_none() && stderr_file.is_none()))
            && child_has_exited_nowait(pid)
        {
            exited = true;
        }
    }

    let exit_code = guard.reap().map_err(|error| format!("wait for child: {error}"))?;
    if !timed_out && !abort_flag.load(Ordering::Relaxed) {
        result.exit_code = exit_code;
        result.timed_out = false;
    }
    (result.stdout, result.truncated_stdout_bytes) = stdout_capture.finish();
    (result.stderr, result.truncated_stderr_bytes) = stderr_capture.finish();
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capped_capture_counts_split_utf8_bytes_but_keeps_binary_prefix() {
        for binary in [false, true] {
            let mut capture = Capture::default();
            capture.push(&vec![b'x'; MAX_PIPE_CAPTURE_BYTES - 1]);
            capture.push("€".as_bytes());
            if binary {
                capture.push(&[0]);
            }
            let (bytes, dropped) = capture.finish();
            assert_eq!(bytes.len(), MAX_PIPE_CAPTURE_BYTES - usize::from(!binary));
            assert_eq!(dropped, 3);
            assert_eq!(bytes.last(), Some(if binary { &0xe2 } else { &b'x' }));
        }
    }
}
