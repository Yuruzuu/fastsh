use crate::{runner_win::trim_truncated_utf8_tail, session::Stream, shell::OutputTap};

pub(crate) type StreamChunkCb = Box<dyn FnMut(&[u8]) + Send>;

/// Sink for child pipe reads (`run_external` uses `Capped`, `session.rs` uses `Stream`).
pub(crate) enum PipeSink {
    Capped {
        buf: Vec<u8>,
        max_bytes: usize,
        dropped_bytes: u64,
        skip_utf8_trim: bool,
        tap: Option<(OutputTap, Stream)>,
    },
    Stream(StreamChunkCb),
}

impl PipeSink {
    pub(crate) fn capped(max_bytes: usize) -> Self {
        Self::tapped(max_bytes, None)
    }

    pub(crate) fn tapped(max_bytes: usize, tap: Option<(OutputTap, Stream)>) -> Self {
        Self::Capped {
            buf: Vec::new(),
            max_bytes,
            dropped_bytes: 0,
            skip_utf8_trim: false,
            tap,
        }
    }

    pub(crate) fn stream<F: FnMut(&[u8]) + Send + 'static>(f: F) -> Self {
        Self::Stream(Box::new(f))
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        match self {
            Self::Capped {
                buf,
                max_bytes,
                dropped_bytes,
                skip_utf8_trim,
                tap,
            } => {
                if let Some((tap, stream)) = tap {
                    tap.send(*stream, chunk);
                }
                let take = chunk.len().min(*max_bytes - buf.len());
                buf.extend_from_slice(&chunk[..take]);
                *dropped_bytes += (chunk.len() - take) as u64;
                // Preserve possible binary stdout for decode_vec_smart_preserving_binary.
                if !*skip_utf8_trim && memchr::memchr(0, chunk).is_some() {
                    *skip_utf8_trim = true;
                }
            }
            Self::Stream(cb) => cb(chunk),
        }
    }

    pub(crate) fn take_bytes(&mut self) -> Vec<u8> {
        match self {
            Self::Capped {
                buf,
                dropped_bytes,
                skip_utf8_trim,
                ..
            } => {
                let mut out = std::mem::take(buf);
                if *dropped_bytes != 0 && !*skip_utf8_trim {
                    let before = out.len();
                    trim_truncated_utf8_tail(&mut out);
                    *dropped_bytes += (before - out.len()) as u64;
                }
                out
            }
            Self::Stream(_) => Vec::new(),
        }
    }

    pub(crate) fn dropped_bytes(&self) -> u64 {
        match self {
            Self::Capped { dropped_bytes, .. } => *dropped_bytes,
            Self::Stream(_) => 0,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildMode {
    OneShot,
    Session,
}

#[derive(Default)]
pub(crate) struct ChildHooks<'a> {
    pub(crate) on_primary_exit: Option<&'a mut (dyn FnMut(i32) + Send)>,
    pub(crate) on_stdout_eof: Option<&'a mut (dyn FnMut() + Send)>,
    pub(crate) on_stderr_eof: Option<&'a mut (dyn FnMut() + Send)>,
}

impl ChildHooks<'_> {
    pub(crate) fn notify_primary_exit(&mut self, code: i32) {
        if let Some(cb) = self.on_primary_exit.as_mut() {
            cb(code);
        }
    }

    pub(crate) fn notify_pipe_eof(&mut self, is_stdout: bool) {
        if is_stdout {
            if let Some(cb) = self.on_stdout_eof.as_mut() {
                cb();
            }
        } else if let Some(cb) = self.on_stderr_eof.as_mut() {
            cb();
        }
    }
}

pub(crate) struct ChildOutcome {
    pub(crate) exit_code: i32,
    pub(crate) reaped_helpers: usize,
    pub(crate) timed_out: bool,
}
