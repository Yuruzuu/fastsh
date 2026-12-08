use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

const ORPHAN_DRAIN: Duration = Duration::from_millis(150);
const STOPPED_PIPE_DRAIN: Duration = Duration::from_millis(25);

pub type AbortEvent = ();
pub type JobHandle = Arc<ProcessGroup>;

pub struct ProcessGroup {
    leader: Mutex<Option<libc::pid_t>>,
    stop_read: UnixStream,
    stop_write: UnixStream,
}

impl ProcessGroup {
    fn terminate(&self) {
        let mut leader = self.leader.lock();
        if let Some(pid) = leader.take() {
            // The leader remains unreaped until this call completes, so its PID cannot be reused.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
            let _ = self.stop_write.shutdown(Shutdown::Write);
        }
    }

    fn stopped(&self) -> bool {
        self.leader.lock().is_none()
    }
}

pub struct Process {
    child: Child,
    group: JobHandle,
}

impl Process {
    fn observe_exit(&self) -> io::Result<()> {
        let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::uninit();
        // WNOWAIT observes exit without allowing the group leader's PID to be reused.
        loop {
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    self.child.id(),
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOWAIT,
                )
            };
            if result == 0 {
                return Ok(());
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }

    fn reap(mut self) -> io::Result<i32> {
        self.group.terminate();
        let status = self.child.wait()?;
        Ok(status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or_default()))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.group.terminate();
        let _ = self.child.wait();
    }
}

pub struct PipeReader {
    file: File,
    group: JobHandle,
    finish_at: Option<Instant>,
}

impl PipeReader {
    fn new(fd: OwnedFd, group: JobHandle) -> io::Result<Self> {
        set_nonblocking(fd.as_raw_fd())?;
        Ok(Self {
            file: File::from(fd),
            group,
            finish_at: None,
        })
    }
}

impl Read for PipeReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.group.stopped() {
                let finish_at = self
                    .finish_at
                    .get_or_insert_with(|| Instant::now() + STOPPED_PIPE_DRAIN);
                if Instant::now() >= *finish_at {
                    return Ok(0);
                }
            }
            match self.file.read(buf) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if self.finish_at.is_some() {
                        return Ok(0);
                    }
                    poll_pipe(self.file.as_raw_fd(), libc::POLLIN, &self.group)?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => return result,
            }
        }
    }
}

pub struct PipeWriter {
    file: File,
    group: JobHandle,
}

pub struct SpawnedProcess {
    pub job: JobHandle,
    pub process: Process,
    pub pid: u32,
    pub stdin_write: Option<PipeWriter>,
    pub stdout_read: Option<PipeReader>,
    pub stderr_read: Option<PipeReader>,
}

pub struct ExternalResult {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: i32,
    pub reaped_helpers: usize,
    pub timed_out: bool,
}

pub fn cached_process_env() -> HashMap<OsString, OsString> {
    static ENV: OnceLock<HashMap<OsString, OsString>> = OnceLock::new();
    ENV.get_or_init(|| std::env::vars_os().collect()).clone()
}

pub fn resolve_executable(
    name: &OsStr,
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Result<PathBuf, String> {
    let paths = env.get(OsStr::new("PATH")).map(OsString::as_os_str);
    which::which_in(name, paths.or(Some(OsStr::new("/usr/bin:/bin"))), cwd)
        .map_err(|_| format!("command not found: {}", name.to_string_lossy()))
}

pub fn spawn_isolated(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Result<SpawnedProcess, String> {
    let (stop_read, stop_write) = UnixStream::pair().map_err(|error| error.to_string())?;
    let child = Command::new(program)
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(env)
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("{}: {error}", program.display()))?;
    let pid = child.id();
    let job = Arc::new(ProcessGroup {
        leader: Mutex::new(Some(pid as libc::pid_t)),
        stop_read,
        stop_write,
    });
    let mut process = Process {
        child,
        group: job.clone(),
    };

    let pipes = (|| -> io::Result<_> {
        let stdout = PipeReader::new(process.child.stdout.take().unwrap().into(), job.clone())?;
        let stderr = PipeReader::new(process.child.stderr.take().unwrap().into(), job.clone())?;
        let stdin = process.child.stdin.take().unwrap();
        set_nonblocking(stdin.as_raw_fd())?;
        let fd: OwnedFd = stdin.into();
        Ok((
            PipeWriter {
                file: File::from(fd),
                group: job.clone(),
            },
            stdout,
            stderr,
        ))
    })();
    let (stdin, stdout, stderr) =
        pipes.map_err(|error| format!("configure child pipes: {error}"))?;

    Ok(SpawnedProcess {
        job,
        process,
        pid,
        stdin_write: Some(stdin),
        stdout_read: Some(stdout),
        stderr_read: Some(stderr),
    })
}

pub fn spawn_shell_command(
    command: &str,
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
) -> Result<SpawnedProcess, String> {
    spawn_isolated(
        Path::new("/bin/sh"),
        &["-c".into(), command.into()],
        cwd,
        env,
    )
}

fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn poll_pipe(fd: RawFd, events: libc::c_short, group: &ProcessGroup) -> io::Result<()> {
    let mut descriptors = [
        libc::pollfd {
            fd,
            events,
            revents: 0,
        },
        libc::pollfd {
            fd: group.stop_read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    if unsafe {
        libc::poll(
            descriptors.as_mut_ptr(),
            descriptors.len() as libc::nfds_t,
            -1,
        )
    } < 0
    {
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(())
}

pub fn read_pipe(pipe: &mut PipeReader, buf: &mut [u8]) -> Option<usize> {
    pipe.read(buf).ok().filter(|count| *count > 0)
}

pub fn write_all_handle(pipe: &PipeWriter, mut bytes: &[u8]) -> Result<(), String> {
    let mut file = &pipe.file;
    while !bytes.is_empty() {
        if pipe.group.stopped() {
            return Err("child stdin closed".to_string());
        }
        match file.write(bytes) {
            Ok(0) => return Err("child stdin wrote zero bytes".to_string()),
            Ok(count) => bytes = &bytes[count..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                poll_pipe(file.as_raw_fd(), libc::POLLOUT, &pipe.group)
                    .map_err(|err| err.to_string())?;
            }
            Err(error) => return Err(error.to_string()),
        }
    }
    Ok(())
}

pub fn terminate_job(job: &JobHandle, _exit_code: u32) {
    job.terminate();
}

pub fn wait_process_exit(process: Process) -> i32 {
    let _ = process.observe_exit();
    process.reap().unwrap_or(1)
}

enum Completion {
    ProcessExited(io::Result<()>),
    PipeClosed,
}

fn collect_pipe(
    mut pipe: PipeReader,
    ready: mpsc::Sender<Completion>,
) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = pipe.read_to_end(&mut bytes);
        let _ = ready.send(Completion::PipeClosed);
        bytes
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_external<R: Read + Send + 'static>(
    program: &Path,
    args: &[OsString],
    cwd: &Path,
    env: &HashMap<OsString, OsString>,
    stdin_reader: Option<R>,
    deadline: Option<Instant>,
    abort_flag: &AtomicBool,
    _abort_event: Option<&AbortEvent>,
) -> Result<ExternalResult, String> {
    let mut result = ExternalResult {
        stdout: Vec::new(),
        stderr: Vec::new(),
        exit_code: 124,
        reaped_helpers: 0,
        timed_out: true,
    };
    if abort_flag.load(Ordering::Relaxed) || deadline.is_some_and(|end| Instant::now() >= end) {
        return Ok(result);
    }

    let mut spawned = spawn_isolated(program, args, cwd, env)?;
    let (ready, completions) = mpsc::channel();
    let stdout = collect_pipe(spawned.stdout_read.take().unwrap(), ready.clone());
    let stderr = collect_pipe(spawned.stderr_read.take().unwrap(), ready.clone());
    let stdin = spawned.stdin_write.take().unwrap();
    if let Some(mut input) = stdin_reader {
        thread::spawn(move || {
            let mut buf = [0; 16 * 1024];
            while let Ok(count @ 1..) = input.read(&mut buf) {
                if write_all_handle(&stdin, &buf[..count]).is_err() {
                    break;
                }
            }
        });
    } else {
        drop(stdin);
    }
    let process = spawned.process;
    let watcher = thread::spawn(move || {
        let _ = ready.send(Completion::ProcessExited(process.observe_exit()));
        process
    });

    let mut pipes_open = 2;
    let mut observed_exit = None;
    while let Ok(completion) = match deadline {
        Some(end) => completions.recv_timeout(end.saturating_duration_since(Instant::now())),
        None => completions
            .recv()
            .map_err(|_| mpsc::RecvTimeoutError::Disconnected),
    } {
        match completion {
            Completion::PipeClosed => pipes_open -= 1,
            Completion::ProcessExited(status) => {
                observed_exit = Some(status);
                break;
            }
        }
    }

    if matches!(observed_exit, Some(Ok(()))) {
        let drain_end = Instant::now() + ORPHAN_DRAIN;
        let drain_end = deadline.map_or(drain_end, |end| end.min(drain_end));
        while pipes_open > 0 {
            if completions
                .recv_timeout(drain_end.saturating_duration_since(Instant::now()))
                .is_err()
            {
                break;
            }
            pipes_open -= 1;
        }
    }

    spawned.job.terminate();
    let process = watcher
        .join()
        .map_err(|_| "child watcher failed".to_string())?;
    let exit_code = process
        .reap()
        .map_err(|error| format!("wait for child: {error}"))?;
    result.stdout = stdout.join().unwrap_or_default();
    result.stderr = stderr.join().unwrap_or_default();
    if let Some(status) = observed_exit {
        status.map_err(|error| format!("observe child exit: {error}"))?;
        if !abort_flag.load(Ordering::Relaxed) {
            result.exit_code = exit_code;
            result.timed_out = false;
        }
    }
    Ok(result)
}
