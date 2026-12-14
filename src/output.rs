use std::borrow::Cow;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::digest::{self, JumpHint};
use crate::shell::{BatchJob, BatchOutput, RunOutput, SourceRef};
use crate::web;

pub const DEFAULT_RUN_MAX_OUTPUT_BYTES: usize = 16_384;
pub const DEFAULT_BATCH_MAX_OUTPUT_BYTES: usize = 8_800;
// The model wrote the command, so a header only needs enough of it to tell jobs apart.
const MAX_CMD_HEADER_CHARS: usize = 40;
const COMPACT_CMD_HEADER_CHARS: usize = 24;
const NO_OUTPUT: &str = "(no output)\n";

static OVERFLOW_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn configured_max_output_bytes(default_bytes: usize) -> usize {
    std::env::var("FASTSH_MAX_OUTPUT_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(default_bytes)
}

pub fn save_overflow_file(text: &str) -> Result<PathBuf, std::io::Error> {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let seq = OVERFLOW_SEQ.fetch_add(1, Ordering::Relaxed);
    let save_path = std::env::temp_dir().join(format!("fastsh-out-{ms}-{seq}.txt"));
    std::fs::write(&save_path, text.as_bytes())?;
    Ok(save_path)
}

/// Strips ANSI/VT CSI and OSC escape sequences while preserving plain UTF-8 text.
pub fn strip_ansi_cow(input: &str) -> Cow<'_, str> {
    if memchr::memchr(0x1b, input.as_bytes()).is_none() {
        return Cow::Borrowed(input);
    }
    Cow::Owned(strip_ansi_slow(input))
}

pub fn strip_ansi_owned(input: String) -> String {
    if memchr::memchr(0x1b, input.as_bytes()).is_none() {
        return input;
    }
    strip_ansi_slow(&input)
}

pub fn strip_ansi(input: &str) -> String {
    strip_ansi_cow(input).into_owned()
}

fn strip_ansi_slow(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            if i + 1 >= bytes.len() {
                break;
            }
            match bytes[i + 1] {
                b'[' => {
                    // CSI: ESC [ (params 0x30..=0x3f)* (inter 0x20..=0x2f)* (final 0x40..=0x7e)
                    let mut j = i + 2;
                    while j < bytes.len() && (0x20..=0x3f).contains(&bytes[j]) {
                        j += 1;
                    }
                    if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                        i = j + 1;
                    } else {
                        i = j;
                    }
                }
                b']' => {
                    // OSC: ESC ] ... BEL (0x07) or ST (ESC \)
                    let mut j = i + 2;
                    let mut closed = false;
                    while j < bytes.len() {
                        if bytes[j] == 0x07 {
                            j += 1;
                            closed = true;
                            break;
                        }
                        if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                            j += 2;
                            closed = true;
                            break;
                        }
                        if bytes[j] == b'\n' {
                            break;
                        }
                        j += 1;
                    }
                    i = if closed { j } else { i + 2 };
                }
                _ => {
                    let b1 = bytes[i + 1];
                    if (0x20..=0x2f).contains(&b1) {
                        // ECMA-48 intermediate bytes (e.g. `ESC ( B` ISO-2022 charset switch) + final byte
                        let mut j = i + 2;
                        while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                            j += 1;
                        }
                        if j < bytes.len() && (0x30..=0x7e).contains(&bytes[j]) {
                            j += 1;
                        }
                        i = j;
                    } else if (0x30..=0x7e).contains(&b1) {
                        i += 2;
                    } else {
                        // Do not eat lead byte of a following UTF-8 char or control sequence.
                        i += 1;
                    }
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

fn contains_ascii_ci(haystack: &str, needle_lower: &[u8]) -> bool {
    let h = haystack.as_bytes();
    let n = needle_lower.len();
    if n == 0 || h.len() < n {
        return n == 0;
    }
    let first_lo = needle_lower[0];
    let first_hi = first_lo.to_ascii_uppercase();
    let last_start = h.len() - n;
    let mut i = 0;
    while i <= last_start {
        let b = h[i];
        if (b == first_lo || b == first_hi)
            && h[i + 1..i + n]
                .iter()
                .zip(&needle_lower[1..])
                .all(|(&hb, &nb)| hb.to_ascii_lowercase() == nb)
        {
            return true;
        }
        i += 1;
    }
    false
}

pub(crate) fn is_critical_signal_line(trimmed: &str) -> bool {
    let b = trimmed.as_bytes();
    let starts_fail = b.len() >= 5 && b[..5].eq_ignore_ascii_case(b"fail ");
    starts_fail
        || contains_ascii_ci(trimmed, b"failed")
        || contains_ascii_ci(trimmed, b"error")
        || contains_ascii_ci(trimmed, b"panic")
        || contains_ascii_ci(trimmed, b"warning:")
        || contains_ascii_ci(trimmed, b"traceback")
        || contains_ascii_ci(trimmed, b"assertion")
        || contains_ascii_ci(trimmed, b" exit ")
}

pub(crate) fn is_build_chatter(trimmed: &str) -> bool {
    (trimmed.starts_with("Compiling ")
        || trimmed.starts_with("Downloading ")
        || trimmed.starts_with("Downloaded ")
        || trimmed.starts_with("Updating ")
        || trimmed.starts_with("Blocking waiting for file lock")
        || trimmed.starts_with("Locking ")
        || trimmed.starts_with("Fresh ")
        || trimmed.starts_with("Checking "))
        && !is_critical_signal_line(trimmed)
}

pub(crate) fn is_passing_test_line(trimmed: &str) -> bool {
    ((trimmed.starts_with("test ") && trimmed.ends_with("... ok"))
        || trimmed.starts_with("PASS ")
        || trimmed.starts_with("PASSED ")
        || trimmed.ends_with(" PASSED")
        || (trimmed.contains(" PASSED [") && trimmed.ends_with("%]"))
        || trimmed.starts_with("--- PASS")
        || (trimmed.starts_with("ok  ") && trimmed.contains('\t'))
        || trimmed.starts_with("✓ "))
        && !is_critical_signal_line(trimmed)
}

/// Deterministic CLI noise compressor: folds verbose build/test chatter and exact duplicates
/// while preserving 100% of failure/error/panic diagnostics.
pub fn fold_compact(input: &str) -> String {
    let raw_lines: Vec<&str> = input.lines().collect();
    if raw_lines.is_empty() {
        return String::new();
    }

    let mut out = String::with_capacity(input.len().min(4096));
    let mut first = true;

    let mut i = 0;
    while i < raw_lines.len() {
        let trimmed = raw_lines[i].trim();

        if is_build_chatter(trimmed) {
            let start = i;
            while i < raw_lines.len() && is_build_chatter(raw_lines[i].trim()) {
                i += 1;
            }
            let count = i - start;
            if count > 4 {
                if !first {
                    out.push('\n');
                }
                first = false;
                let _ = write!(out, "[folded {count} build/compile progress lines]");
            } else {
                for l in &raw_lines[start..i] {
                    if !first {
                        out.push('\n');
                    }
                    first = false;
                    out.push_str(l);
                }
            }
            continue;
        }

        if is_passing_test_line(trimmed) {
            let start = i;
            while i < raw_lines.len() && is_passing_test_line(raw_lines[i].trim()) {
                i += 1;
            }
            let count = i - start;
            if count > 5 {
                if !first {
                    out.push('\n');
                }
                first = false;
                let _ = write!(out, "[folded {count} passing test lines]");
            } else {
                for l in &raw_lines[start..i] {
                    if !first {
                        out.push('\n');
                    }
                    first = false;
                    out.push_str(l);
                }
            }
            continue;
        }

        let line = raw_lines[i];
        let mut rep = 1usize;
        while i + rep < raw_lines.len() && raw_lines[i + rep] == line {
            rep += 1;
        }
        if !first {
            out.push('\n');
        }
        first = false;
        out.push_str(line);
        if rep > 2 {
            out.push('\n');
            let _ = write!(out, "... [repeated {} more times]", rep - 1);
        } else if rep == 2 {
            out.push('\n');
            out.push_str(line);
        }
        i += rep;
    }

    if input.ends_with('\n') && !out.is_empty() {
        out.push('\n');
    }
    out
}

pub fn truncate_cmd_header(cmd: &str, max_chars: usize) -> String {
    let single_line: String = cmd.split_whitespace().collect::<Vec<_>>().join(" ");
    let count = single_line.chars().count();
    if count <= max_chars || max_chars < 4 {
        return single_line;
    }
    let prefix: String = single_line.chars().take(max_chars - 1).collect();
    format!("{prefix}…")
}

pub(crate) fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

pub(crate) fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Strictly truncates UTF-8 `text` keeping head and tail so the returned string is NEVER longer
/// than `max_bytes` (when `max_bytes > 0`).
pub(crate) fn truncate_head_tail_strict(text: &str, max_bytes: usize, note: &str) -> String {
    if max_bytes == 0 || text.len() <= max_bytes {
        return text.to_string();
    }

    let total = text.len();
    let probe_marker = format!(
        "\n\n... [output capped: {total} bytes total, {total} bytes omitted; {note}] ...\n\n"
    );
    if max_bytes > probe_marker.len() + 32 {
        let body_budget = max_bytes - probe_marker.len();
        let head_target = body_budget / 2;
        let tail_target = body_budget - head_target;

        let mut head_end = floor_char_boundary(text, head_target);
        if let Some(nl) = text[..head_end].rfind('\n') {
            if nl > head_end / 3 {
                head_end = nl + 1;
            }
        }

        let raw_tail_start = total.saturating_sub(tail_target);
        let mut tail_start = ceil_char_boundary(text, raw_tail_start.max(head_end));
        if let Some(nl) = text[tail_start..].find('\n') {
            if tail_start + nl + 1 < total {
                tail_start += nl + 1;
            }
        }

        let head = text[..head_end].trim_end_matches('\n');
        let tail = text[tail_start..].trim_start_matches('\n');
        let omitted = total.saturating_sub(head.len() + tail.len());
        let candidate = if tail.is_empty() {
            format!("{head}\n\n... [output capped: {total} bytes total, {omitted} bytes omitted; {note}] ...")
        } else {
            format!("{head}\n\n... [output capped: {total} bytes total, {omitted} bytes omitted; {note}] ...\n\n{tail}")
        };
        if candidate.len() <= max_bytes {
            return candidate;
        }
    }

    let compact_marker = if note.is_empty() {
        format!("\n... [capped: {total}B] ...\n")
    } else {
        format!("\n... [capped: {total}B; {note}] ...\n")
    };
    if max_bytes > compact_marker.len() + 8 {
        let keep = max_bytes - compact_marker.len();
        let head_end = floor_char_boundary(text, keep);
        let candidate = format!("{}{}", &text[..head_end], compact_marker);
        if candidate.len() <= max_bytes {
            return candidate;
        }
    }

    let short = format!("[capped: {total}B; {note}]");
    if short.len() <= max_bytes {
        return short;
    }
    let minimal = format!("[capped: {total}B]");
    if minimal.len() <= max_bytes {
        return minimal;
    }
    text[..floor_char_boundary(text, max_bytes)].to_string()
}

pub fn cap_mcp_output(text: String, max_bytes: usize) -> String {
    let cleaned = strip_ansi_owned(text);
    if max_bytes == 0 || cleaned.len() <= max_bytes {
        return cleaned;
    }
    let saved_note = match save_overflow_file(&cleaned) {
        Ok(p) => format!(
            "full output saved to: {} — inspect with rg/head/slice",
            p.display()
        ),
        Err(e) => format!("failed to save full output: {e}"),
    };
    truncate_head_tail_strict(&cleaned, max_bytes, &saved_note)
}

fn prepare_run_body(out: &RunOutput, compact: bool) -> String {
    let extra = if !out.stderr.is_empty() { 16 } else { 2 };
    let mut body = String::with_capacity(out.stdout.len() + out.stderr.len() + extra);
    if !out.stdout.is_empty() {
        body.push_str(&out.stdout);
        if !body.ends_with('\n') {
            body.push('\n');
        }
    }
    if !out.stderr.is_empty() {
        if !body.is_empty() {
            body.push_str("[stderr]\n");
        }
        body.push_str(&out.stderr);
        if !body.ends_with('\n') {
            body.push('\n');
        }
    }
    let clean = strip_ansi_owned(body);
    if compact {
        fold_compact(&clean)
    } else {
        clean
    }
}

pub struct FormattedOutput {
    pub text: String,
    pub raw_bytes: usize,
    pub sent_bytes: usize,
    pub spilled: bool,
}

#[cfg(test)]
pub fn format_capped_run(out: &RunOutput, max_bytes: usize, compact: bool) -> String {
    format_capped_run_measured(out, max_bytes, compact).text
}

pub fn format_capped_run_measured(out: &RunOutput, max_bytes: usize, compact: bool) -> FormattedOutput {
    let mut body = prepare_run_body(out, compact);
    let footer = out.model_footer().unwrap_or_default();
    if footer.is_empty() && body.trim().is_empty() {
        body = NO_OUTPUT.to_string();
    }
    let sep_len = usize::from(!body.is_empty() && !body.ends_with('\n'));
    let raw_bytes = body.len() + sep_len + footer.len();

    if max_bytes == 0 || raw_bytes <= max_bytes {
        let text = if body.is_empty() {
            footer
        } else {
            if !body.ends_with('\n') {
                body.push('\n');
            }
            body.push_str(&footer);
            body
        };
        let sent_bytes = text.len();
        return FormattedOutput {
            text,
            raw_bytes,
            sent_bytes,
            spilled: false,
        };
    }

    let body_budget = max_bytes.saturating_sub(footer.len() + 1);
    let is_web_source = out.source_ref.is_some();
    if body_budget >= 32 {
        let mut capped = digest_for_run(out, &body, body_budget);
        let assembled = if capped.is_empty() {
            footer.clone()
        } else {
            if !capped.ends_with('\n') {
                capped.push('\n');
            }
            capped.push_str(&footer);
            capped
        };
        if assembled.len() <= max_bytes {
            let sent_bytes = assembled.len();
            return FormattedOutput {
                text: assembled,
                raw_bytes,
                sent_bytes,
                spilled: !is_web_source,
            };
        }
    }
    if !body.is_empty() && !body.ends_with('\n') {
        body.push('\n');
    }
    body.push_str(&footer);
    let text = truncate_head_tail_strict(&body, max_bytes, "");
    let sent_bytes = text.len();
    FormattedOutput {
        text,
        raw_bytes,
        sent_bytes,
        spilled: !is_web_source,
    }
}

fn digest_for_run(out: &RunOutput, body: &str, body_budget: usize) -> String {
    if body_budget == 0 {
        return String::new();
    }
    let rendered = if let Some(ref src) = out.source_ref {
        let hint = JumpHint::Web {
            url: src.url.clone(),
            compact_only: body_budget < 1_500,
        };
        if let Some(ref q) = src.query {
            if let Some(full) = web::read_cached_display_body(
                &src.url,
                false,
                src.keep_links,
                src.cache_path.as_deref(),
            ) {
                digest::extract_query_chunks(
                    &full,
                    q,
                    body_budget,
                    Some(&src.kind),
                    0,
                    &hint,
                )
            } else {
                digest::smart_digest(body, body_budget, Some(&src.kind), 0, &hint)
            }
        } else {
            digest::smart_digest(body, body_budget, Some(&src.kind), 0, &hint)
        }
    } else {
        let cleaned = strip_ansi_cow(body);
        let hint = match save_overflow_file(&cleaned) {
            Ok(p) => JumpHint::SpillFile {
                path: p.display().to_string(),
                is_batch: false,
            },
            Err(_) => JumpHint::None,
        };
        digest::smart_digest(&cleaned, body_budget, None, 0, &hint)
    };
    if rendered.len() > body_budget {
        truncate_head_tail_strict(&rendered, body_budget, "")
    } else {
        rendered
    }
}

/// Appends one job's body and footer. Without a footer the body's trailing newline is dropped,
/// so jobs stay separated by exactly one blank line. Returns how many newlines were added.
fn push_job_body(out: &mut String, body: &str, footer: &str) -> usize {
    let start = out.len();
    if footer.is_empty() {
        out.push_str(body.trim_end_matches('\n'));
    } else {
        if !body.is_empty() {
            out.push_str(body);
            if !body.ends_with('\n') {
                out.push('\n');
            }
        }
        out.push_str(footer);
    }
    out[start..].bytes().filter(|&c| c == b'\n').count()
}

/// Formats `run_batch` output while enforcing an optional total byte budget across all jobs
/// with proportional per-job fairness (short jobs stay 100% verbatim).
#[cfg(test)]
pub fn format_budgeted_batch(
    batch: &BatchOutput,
    jobs: &[BatchJob],
    total_budget: usize,
    compact: bool,
) -> String {
    format_budgeted_batch_measured(batch, jobs, total_budget, compact).text
}

pub fn format_budgeted_batch_measured(
    batch: &BatchOutput,
    jobs: &[BatchJob],
    total_budget: usize,
    compact: bool,
) -> FormattedOutput {
    let mut headers = Vec::with_capacity(jobs.len());
    let mut bodies = Vec::with_capacity(jobs.len());
    let mut footers = Vec::with_capacity(jobs.len());
    let mut src_refs: Vec<Option<&SourceRef>> = Vec::with_capacity(jobs.len());

    let mut error_count = 0usize;
    let mut skipped_count = 0usize;

    let build_headers = |limit: usize| -> Vec<String> {
        jobs.iter()
            .enumerate()
            .map(|(i, job)| {
                let short_cmd = truncate_cmd_header(&job.cmd, limit);
                match &job.id {
                    Some(id) => format!("=== [{} · {id}] {short_cmd}\n", i + 1),
                    None => format!("=== [{}] {short_cmd}\n", i + 1),
                }
            })
            .collect()
    };
    headers.extend(build_headers(MAX_CMD_HEADER_CHARS));

    for res in &batch.results {
        match res {
            Ok(run) => {
                if run.exit_code != 0 || run.timed_out {
                    error_count += 1;
                }
                let footer = run.model_footer().unwrap_or_default();
                let mut body = prepare_run_body(run, compact);
                if footer.is_empty() && body.trim().is_empty() {
                    body = NO_OUTPUT.to_string();
                }
                bodies.push(body);
                footers.push(footer);
                src_refs.push(run.source_ref.as_ref());
            }
            Err(err) => {
                error_count += 1;
                if err.starts_with("skipped:") {
                    skipped_count += 1;
                }
                bodies.push(format!("{err}\n"));
                footers.push("[error]".to_string());
                src_refs.push(None);
            }
        }
    }

    // Only say something about the batch as a whole when part of it went wrong.
    let total = batch.results.len();
    let batch_footer = if error_count > 0 || skipped_count > 0 {
        let mut parts = vec![format!("{error_count} of {total} failed")];
        if skipped_count > 0 {
            parts.push(format!("{skipped_count} skipped"));
        }
        format!("\n\n[{}]", parts.join(" · "))
    } else {
        String::new()
    };

    let raw_len: usize = headers.iter().map(|h| h.len()).sum::<usize>()
        + bodies.iter().map(|b| b.len()).sum::<usize>()
        + footers.iter().map(|f| f.len() + 1).sum::<usize>()
        + jobs.len().saturating_sub(1) * 2
        + batch_footer.len();

    let assemble_with = |hdrs: &[String], cur_bodies: &[String], extra_note: Option<&str>| -> String {
        let mut out = String::new();
        for i in 0..jobs.len() {
            if i > 0 {
                out.push_str("\n\n");
            }
            out.push_str(&hdrs[i]);
            push_job_body(&mut out, &cur_bodies[i], &footers[i]);
        }
        out.push_str(&batch_footer);
        if let Some(note) = extra_note {
            out.push('\n');
            out.push_str(note);
        }
        out
    };

    if total_budget == 0 || raw_len <= total_budget {
        let text = assemble_with(&headers, &bodies, None);
        let len = text.len();
        return FormattedOutput {
            text,
            raw_bytes: len,
            sent_bytes: len,
            spilled: false,
        };
    }

    // Build complete raw output once AND record exact 0-based line offset for each job body
    let mut raw_full = String::with_capacity(raw_len);
    let mut job_line_offsets = Vec::with_capacity(jobs.len());
    let mut cur_lines = 0usize;
    for i in 0..jobs.len() {
        if i > 0 {
            raw_full.push_str("\n\n");
            cur_lines += 2;
        }
        raw_full.push_str(&headers[i]);
        cur_lines += headers[i].bytes().filter(|&c| c == b'\n').count();
        job_line_offsets.push(cur_lines);
        cur_lines += push_job_body(&mut raw_full, &bodies[i], &footers[i]);
    }
    raw_full.push_str(&batch_footer);

    let raw_full_bytes = raw_full.len();
    let spill_path = save_overflow_file(&raw_full);
    let (spill_path_str, spill_note) = match &spill_path {
        Ok(p) => {
            let s = p.display().to_string();
            (Some(s.clone()), format!("full batch saved to: {s}"))
        }
        Err(e) => (None, format!("failed to save batch: {e}")),
    };
    let footer_hint =
        format!("[batch output capped at {total_budget}B from {raw_len}B — {spill_note}]");

    let calc_fixed_overhead = |hdrs: &[String]| -> usize {
        hdrs.iter().map(|h| h.len()).sum::<usize>()
            + footers.iter().map(|f| f.len() + 1).sum::<usize>()
            + jobs.len().saturating_sub(1) * 2
            + batch_footer.len()
            + footer_hint.len()
            + 8
    };

    let mut fixed_overhead = calc_fixed_overhead(&headers);
    if fixed_overhead.saturating_mul(2) > total_budget && jobs.len() >= 8 {
        headers = build_headers(COMPACT_CMD_HEADER_CHARS);
        fixed_overhead = calc_fixed_overhead(&headers);
    }

    let body_budget = total_budget.saturating_sub(fixed_overhead);

    // Two-pass water-filling allocation so short outputs never lose bytes to one huge job
    let mut alloc = vec![None::<usize>; jobs.len()];
    let mut rem_budget = body_budget;
    let mut remaining = jobs.len();

    loop {
        if remaining == 0 {
            break;
        }
        let fair_share = rem_budget / remaining;
        let mut changed = false;
        for i in 0..jobs.len() {
            if alloc[i].is_none() && bodies[i].len() <= fair_share {
                alloc[i] = Some(bodies[i].len());
                rem_budget = rem_budget.saturating_sub(bodies[i].len());
                remaining -= 1;
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    let capped_bodies: Vec<String> = match rem_budget.checked_div(remaining) {
        None => bodies,
        Some(share) => bodies
            .into_iter()
            .enumerate()
            .map(|(i, b)| {
                if alloc[i].is_some() || b.len() <= share {
                    b
                } else if share == 0 {
                    String::new()
                } else if let Some(src) = src_refs[i] {
                    // The model wrote this job's `fetch <url>` itself, so the re-run hint
                    // doesn't repeat the (often long) URL.
                    let hint = JumpHint::Web {
                        url: src.url.clone(),
                        compact_only: true,
                    };
                    let d = if let Some(ref q) = src.query {
                        if let Some(full) = web::read_cached_display_body(
                            &src.url,
                            false,
                            src.keep_links,
                            src.cache_path.as_deref(),
                        ) {
                            digest::extract_query_chunks(
                                &full,
                                q,
                                share,
                                Some(&src.kind),
                                0,
                                &hint,
                            )
                        } else {
                            digest::smart_digest(&b, share, Some(&src.kind), 0, &hint)
                        }
                    } else {
                        digest::smart_digest(&b, share, Some(&src.kind), 0, &hint)
                    };
                    if d.len() > share {
                        truncate_head_tail_strict(&d, share, "")
                    } else {
                        d
                    }
                } else {
                    let hint = match &spill_path_str {
                        Some(p) => JumpHint::SpillFile {
                            path: p.clone(),
                            is_batch: true,
                        },
                        None => JumpHint::None,
                    };
                    let d = digest::smart_digest(&b, share, None, job_line_offsets[i], &hint);
                    if d.len() > share {
                        truncate_head_tail_strict(&d, share, "")
                    } else {
                        d
                    }
                }
            })
            .collect(),
    };

    let assembled = assemble_with(&headers, &capped_bodies, Some(&footer_hint));
    if assembled.len() <= total_budget {
        let sent_bytes = assembled.len();
        return FormattedOutput {
            text: assembled,
            raw_bytes: raw_full_bytes,
            sent_bytes,
            spilled: true,
        };
    }

    // Tight budget fallback: preserve short jobs (alloc[i].is_some()) and only shrink oversized bodies
    let compacted_bodies: Vec<String> = capped_bodies
        .iter()
        .enumerate()
        .map(|(i, b)| {
            if alloc[i].is_some() && b.len() <= 256 {
                b.clone()
            } else if b.len() > 128 {
                truncate_head_tail_strict(b, 128, "")
            } else {
                b.clone()
            }
        })
        .collect();
    let retry = assemble_with(&headers, &compacted_bodies, Some(&footer_hint));
    if retry.len() <= total_budget {
        let sent_bytes = retry.len();
        return FormattedOutput {
            text: retry,
            raw_bytes: raw_full_bytes,
            sent_bytes,
            spilled: true,
        };
    }
    let text = truncate_head_tail_strict(&assembled, total_budget, &spill_note);
    let sent_bytes = text.len();
    FormattedOutput {
        text,
        raw_bytes: raw_full_bytes,
        sent_bytes,
        spilled: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_run(stdout: &str) -> RunOutput {
        RunOutput {
            stdout: stdout.to_string(),
            stderr: String::new(),
            exit_code: 0,
            elapsed_ms: 5,
            elapsed_us: 5000,
            used_builtin: true,
            used_external: false,
            reaped_helpers: 0,
            timed_out: false,
            web_tag: None,
            hint: None,
            source_ref: None,
            web_raw_bytes: 0,
            web_hits: 0,
            web_cached_hits: 0,
        }
    }

    fn mk_job(cmd: &str) -> BatchJob {
        BatchJob {
            id: None,
            cmd: cmd.to_string(),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        }
    }

    #[test]
    fn model_output_drops_routine_footers_but_keeps_news() {
        // A fast, successful command: just its output, no `[5ms · built-in]`.
        assert_eq!(format_capped_run(&mk_run("hello\n"), 16_384, false), "hello\n");
        assert_eq!(format_capped_run(&mk_run(""), 16_384, false), NO_OUTPUT);

        // Failures, timeouts and slow commands still say so.
        let mut failed = mk_run("boom\n");
        failed.exit_code = 2;
        assert!(format_capped_run(&failed, 16_384, false).ends_with("exit 2]"));
        let mut slow = mk_run("done\n");
        slow.elapsed_ms = 1_500;
        assert!(format_capped_run(&slow, 16_384, false).contains("1500ms"));

        // A clean batch: short headers, one blank line between jobs, no summary line.
        let jobs = vec![mk_job("rg -c TODO src"), mk_job(&format!("echo {}", "x".repeat(80)))];
        let clean = BatchOutput {
            results: vec![Ok(mk_run("3\n")), Ok(mk_run(""))],
            total_elapsed_ms: 7,
        };
        let text = format_budgeted_batch(&clean, &jobs, 8_800, false);
        assert!(text.starts_with("=== [1] rg -c TODO src\n3\n\n=== [2] echo "), "{text}");
        assert!(text.ends_with("(no output)"), "{text}");
        assert!(!text.contains("built-in") && !text.contains("ms]"), "{text}");
        assert!(text.lines().all(|l| l.len() <= 60), "header not truncated: {text}");

        // A batch with a failure gets that job's footer and a one-line tally.
        let mut bad = mk_run("nope\n");
        bad.exit_code = 1;
        let mixed = BatchOutput {
            results: vec![Ok(mk_run("3\n")), Ok(bad)],
            total_elapsed_ms: 7,
        };
        let text = format_budgeted_batch(&mixed, &jobs, 8_800, false);
        assert!(text.contains("nope\n[5ms · built-in · exit 1]"), "{text}");
        assert!(text.ends_with("[1 of 2 failed]"), "{text}");
    }

    #[test]
    fn strip_ansi_removes_colors_and_osc() {
        let raw = "\x1b[31merror\x1b[0m: plain \x1b]0;title\x07text\n";
        assert_eq!(strip_ansi(raw), "error: plain text\n");
    }

    #[test]
    fn fold_compact_collapses_chatter_but_keeps_errors() {
        let mut lines = Vec::new();
        for i in 0..10 {
            lines.push(format!("   Compiling crate_{i} v0.1.0"));
        }
        lines.push("error[E0308]: mismatched types".to_string());
        for _ in 0..8 {
            lines.push("test mod::ok_test ... ok".to_string());
        }
        let folded = fold_compact(&lines.join("\n"));
        assert!(folded.contains("folded 10 build/compile"));
        assert!(folded.contains("error[E0308]: mismatched types"));
        assert!(folded.contains("folded 8 passing test lines"));
    }

    #[test]
    fn fold_compact_pytest_passes_but_keeps_all_failures() {
        let mut lines = Vec::new();
        for i in 0..400 {
            lines.push(format!("PASSED tests/test_mod{}.py::test_case_{i}", i % 40));
        }
        lines.push("FAILED tests/test_mod0.py::test_case_0 - AssertionError: expected 200, got 500".to_string());
        for i in 400..800 {
            lines.push(format!("tests/test_mod{}.py::test_case_{i} PASSED [ 50%]", i % 40));
        }
        let folded = fold_compact(&lines.join("\n"));
        assert_eq!(
            folded.matches("folded 400 passing test lines").count(),
            2,
            "{folded}"
        );
        assert!(folded.contains("FAILED tests/test_mod0.py::test_case_0"), "{folded}");
        assert!(folded.len() < 800, "pytest log should fold to a few lines, got {}", folded.len());
    }

    #[test]
    fn budgeted_batch_preserves_short_jobs_and_caps_total() {
        let jobs = vec![
            BatchJob { id: None, cmd: "short_one".into(), cwd: None, timeout_ms: None, after: vec![], after_any: vec![] },
            BatchJob { id: None, cmd: "huge_one".into(), cwd: None, timeout_ms: None, after: vec![], after_any: vec![] },
            BatchJob { id: None, cmd: "short_two".into(), cwd: None, timeout_ms: None, after: vec![], after_any: vec![] },
        ];
        let huge = (0..1000).map(|i| format!("HUGE_LINE_{i:04}_ABCDEFGHIJKLMNOPQRSTUVWXYZ\n")).collect::<String>();
        let batch = BatchOutput {
            results: vec![
                Ok(mk_run("EXACT_SHORT_1\n")),
                Ok(mk_run(&huge)),
                Ok(mk_run("EXACT_SHORT_2\n")),
            ],
            total_elapsed_ms: 12,
        };

        let out = format_budgeted_batch(&batch, &jobs, 4096, false);
        assert!(out.len() <= 4096, "got {}", out.len());
        assert!(out.contains("EXACT_SHORT_1"));
        assert!(out.contains("EXACT_SHORT_2"));
        assert!(out.contains("full batch saved to:"));

        // Clean up spill file
        if let Some(start) = out.find("full batch saved to: ") {
            let rest = &out[start + "full batch saved to: ".len()..];
            let end = rest.find(']').unwrap_or(rest.len());
            let _ = std::fs::remove_file(rest[..end].trim());
        }
    }

    #[test]
    fn strict_caps_never_exceed_budget() {
        let big = "αβγδεζηθικλμνξοπρστυφχψω\n".repeat(400);
        let run = mk_run(&big);
        let cleanup_spill = |s: &str| {
            if let Some(start) = s.find("full output saved to: ") {
                let rest = &s[start + "full output saved to: ".len()..];
                if let Some(end) = rest.find(" — ") {
                    let _ = std::fs::remove_file(rest[..end].trim());
                }
            }
        };
        for cap in [200usize, 512, 1024, 4096] {
            let formatted = format_capped_run(&run, cap, false);
            cleanup_spill(&formatted);
            assert!(formatted.len() <= cap, "run cap {cap} exceeded: {}", formatted.len());
            let capped_only = cap_mcp_output(big.clone(), cap);
            cleanup_spill(&capped_only);
            assert!(capped_only.len() <= cap, "mcp cap {cap} exceeded: {}", capped_only.len());
        }
    }

    #[test]
    fn format_capped_run_with_source_ref_avoids_duplicate_spill_file() {
        let mut big_md = String::from("# Web Guide\n\n");
        for i in 0..80 {
            big_md.push_str(&format!(
                "## Topic {i}\nDetailed explanation of subsystem {i} with concrete examples and APIs.\n\n"
            ));
        }
        assert!(big_md.len() > 5_000);
        let mut run = mk_run(&big_md);
        run.source_ref = Some(SourceRef {
            url: "https://docs.example.test/guide".into(),
            cache_path: None,
            kind: "md".into(),
            query: None,
            keep_links: false,
            filtered: false,
        });
        let formatted = format_capped_run(&run, 2_200, false);
        assert!(formatted.len() <= 2_200, "got {}B", formatted.len());
        assert!(formatted.contains("https://docs.example.test/guide"));
        assert!(!formatted.contains("full output saved to:"));
    }

    #[test]
    fn mixed_17_job_batch_at_8800_keeps_short_verbatim_compacts_urls_and_maps_spill_lines() {
        let mut jobs = Vec::new();
        let mut results = Vec::new();

        // 12 short jobs
        for i in 0..12 {
            let cmd = format!("echo short_{i:02}");
            let body = format!("SHORT_OK_{i:02}\n");
            jobs.push(BatchJob {
                id: Some(format!("s{i:02}")),
                cmd,
                cwd: None,
                timeout_ms: None,
                after: vec![],
                after_any: vec![],
            });
            results.push(Ok(mk_run(&body)));
        }

        // Job 13 (idx 12): huge local build log
        let mut build_log = String::new();
        for i in 0..90 {
            build_log.push_str(&format!("   Compiling crate_{i:02} v0.1.0\n"));
        }
        build_log.push_str("error[E0308]: mismatched types in core/src/lib.rs:42\n");
        jobs.push(BatchJob {
            id: Some("bld".into()),
            cmd: "cargo build".into(),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        });
        results.push(Ok(mk_run(&build_log)));

        // Job 14 (idx 13): huge local Markdown doc
        let mut local_md = String::from("# Local Spec\n\nIntro summary line.\n\n");
        for i in 0..36 {
            local_md.push_str(&format!("## Section {i:02}\nBody paragraph {i} describing config options and benchmarks in detail.\nLine extra A{i}.\nLine extra B{i}.\n\n"));
        }
        jobs.push(BatchJob {
            id: Some("md".into()),
            cmd: "cat spec.md".into(),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        });
        results.push(Ok(mk_run(&local_md)));

        // Job 15 (idx 14): huge local Rust source
        let mut local_rs = String::from("pub mod core_engine {\n");
        for i in 0..140 {
            local_rs.push_str(&format!(
                "    pub fn handler_{i:03}(x: usize) -> usize {{\n        x + {i}\n    }}\n"
            ));
        }
        local_rs.push_str("}\n");
        jobs.push(BatchJob {
            id: Some("rs".into()),
            cmd: "cat src/engine.rs".into(),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        });
        results.push(Ok(mk_run(&local_rs)));

        // Job 16 (idx 15): huge web doc (non-query) with 140+ char URL
        let long_url_a = format!(
            "https://docs.very-long-domain.example.test/api/v2/reference/{}",
            "segment_alpha_".repeat(8)
        );
        assert!(long_url_a.len() > 140);
        let mut web_a = String::from("# Remote API Reference\n\n");
        for i in 0..32 {
            web_a.push_str(&format!("## Endpoint {i}\nReturns JSON payload {i} for orchestration.\n\n"));
        }
        let mut run_web_a = mk_run(&web_a);
        run_web_a.source_ref = Some(SourceRef {
            url: long_url_a.clone(),
            cache_path: None,
            kind: "md".into(),
            query: None,
            keep_links: false,
            filtered: false,
        });
        jobs.push(BatchJob {
            id: Some("wa".into()),
            cmd: format!("fetch {long_url_a}"),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        });
        results.push(Ok(run_web_a));

        // Job 17 (idx 16): huge web doc with query + cached .txt file (rendered once at exact batch share)
        let long_url_b = format!(
            "https://wiki.very-long-domain.example.test/articles/system/{}",
            "watcher_notes_".repeat(8)
        );
        assert!(long_url_b.len() > 140);
        let full_cached_b = "# System Notes\n\nFiller intro.\n\n## File Watcher\nUses ReadDirectoryChangesW overlapped IO and queue_events cleanly.\n\n## Footer\nEnd notes.\n".to_string()
            + &"More unrelated filler text paragraph here.\n\n".repeat(60);
        let tmp_txt = std::env::temp_dir().join(format!("fastsh-batch-query-{}.txt", std::process::id()));
        std::fs::write(&tmp_txt, &full_cached_b).unwrap();
        let mut run_web_b = mk_run(&"x".repeat(4000));
        run_web_b.source_ref = Some(SourceRef {
            url: long_url_b.clone(),
            cache_path: Some(tmp_txt.clone()),
            kind: "md".into(),
            query: Some("ReadDirectoryChangesW watcher".into()),
            keep_links: false,
            filtered: true,
        });
        jobs.push(BatchJob {
            id: Some("wb".into()),
            cmd: format!("fetch {long_url_b} --query watcher"),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
        });
        results.push(Ok(run_web_b));

        let batch = BatchOutput {
            results,
            total_elapsed_ms: 42,
        };
        let rendered = format_budgeted_batch(&batch, &jobs, DEFAULT_BATCH_MAX_OUTPUT_BYTES, false);
        assert!(
            rendered.len() <= DEFAULT_BATCH_MAX_OUTPUT_BYTES,
            "exceeded 8800B: got {}B",
            rendered.len()
        );
        for i in 0..12 {
            assert!(
                rendered.contains(&format!("SHORT_OK_{i:02}")),
                "short job {i} was lost!"
            );
        }
        assert!(rendered.contains("error[E0308]"));
        // Web digest cards must stay compact and NOT repeat long URLs inside the body
        assert!(!rendered.contains(&long_url_a));
        assert!(!rendered.contains(&long_url_b));
        assert!(rendered.contains("ReadDirectoryChangesW"));

        // Verify spill file L<s-e> offsets match exact lines in saved batch spill file
        let marker = "full batch saved to: ";
        let s_pos = rendered.find(marker).expect("missing batch spill marker") + marker.len();
        let e_pos = rendered[s_pos..].find(']').unwrap() + s_pos;
        let spill_path = PathBuf::from(rendered[s_pos..e_pos].trim());
        let spill_text = std::fs::read_to_string(&spill_path).unwrap();
        let spill_lines: Vec<&str> = spill_text.lines().collect();

        // Extract job [14 · md] section from rendered output and verify every L<s-e> marker!
        let j14_start = rendered.find("=== [14").unwrap();
        let j15_start = rendered.find("=== [15").unwrap();
        let j14_slice = &rendered[j14_start..j15_start];
        let mut checked = 0usize;
        for line in j14_slice.lines() {
            if let Some(rest) = line.strip_prefix('L') {
                if let Some((range, heading)) = rest.split_once(' ') {
                    if let Some((s_str, _)) = range.split_once('-') {
                        if let Ok(line_no) = s_str.parse::<usize>() {
                            let hd = heading.split(" — ").next().unwrap_or(heading).trim();
                            let hd_clean = hd.split(" [").next().unwrap_or(hd).trim();
                            if hd_clean.starts_with('#') {
                                assert_eq!(
                                    spill_lines[line_no - 1].trim(),
                                    hd_clean,
                                    "spill L{line_no} mismatch for {hd_clean}"
                                );
                                checked += 1;
                            }
                        }
                    }
                }
            }
        }
        assert!(checked >= 1, "expected at least 1 L<s-e> heading check in j14:\n{j14_slice}");

        let _ = std::fs::remove_file(&spill_path);
        let _ = std::fs::remove_file(&tmp_txt);
    }

    #[test]
    fn strip_ansi_preserves_utf8_and_strips_iso2022_and_zero_share_batch_caps() {
        assert_eq!(strip_ansi("\x1b(Bhello\x1bé world\x1b[31m!"), "helloé world!");

        let long = "line\n".repeat(400);
        let jobs: Vec<BatchJob> = (0..10)
            .map(|i| BatchJob {
                id: Some(format!("j{i}")),
                cmd: format!("echo {i}"),
                cwd: None,
                timeout_ms: None,
                after: vec![],
                after_any: vec![],
            })
            .collect();
        let batch = BatchOutput {
            results: (0..10).map(|_| Ok(mk_run(&long))).collect(),
            total_elapsed_ms: 10,
        };
        // Very tight budget where remaining share can hit 0: must never emit full untruncated bodies.
        let rendered = format_budgeted_batch(&batch, &jobs, 160, false);
        assert!(rendered.len() <= 160, "rendered len {}", rendered.len());
    }
}
