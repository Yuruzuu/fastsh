//! Literal command output. Preserve text independently of the usual digest and compact paths.
use crate::output::{save_overflow_file_registered, truncate_head_tail_strict, FormattedOutput};
use crate::shell::{BatchJob, BatchOutput, RunOutput};
use std::fmt::Write;

fn append(text: &mut String, run: &RunOutput) {
    text.push_str(&run.stdout);
    if !run.stderr.is_empty() {
        if !run.stdout.is_empty() && !run.stdout.ends_with('\n') {
            text.push('\n');
        }
        text.push_str("[stderr]\n");
        text.push_str(&run.stderr);
    }
    if run.exit_code != 0 || run.timed_out {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
        if run.timed_out {
            text.push_str("[timed out]");
        } else {
            let _ = write!(text, "[exit {}]", run.exit_code);
        }
    }
}

fn finish(mut text: String, cap: usize) -> FormattedOutput {
    let raw_bytes = text.len();
    let mut spilled = false;
    if cap != 0 && raw_bytes > cap {
        let note = match save_overflow_file_registered(&text) {
            Ok((path, id, _, _)) => {
                spilled = true;
                match id {
                    Some(id) => format!("@{id} · full output saved to: {}", path.display()),
                    None => format!("full output saved to: {}", path.display()),
                }
            }
            Err(e) => format!("failed to save full output: {e}"),
        };
        text = truncate_head_tail_strict(&text, cap, &note);
    }
    FormattedOutput {
        raw_bytes,
        sent_bytes: text.len(),
        text,
        spilled,
    }
}

pub fn run(out: &RunOutput, cap: usize) -> FormattedOutput {
    let mut text = String::new();
    append(&mut text, out);
    finish(text, cap)
}

pub fn batch(out: &BatchOutput, jobs: &[BatchJob], cap: usize) -> FormattedOutput {
    let mut text = String::new();
    for (i, (result, job)) in out.results.iter().zip(jobs).enumerate() {
        if i != 0 {
            text.push('\n');
        }
        match &job.id {
            Some(id) => {
                let _ = writeln!(text, "=== [{}: {id}]", i + 1);
            }
            None => {
                let _ = writeln!(text, "=== [{}]", i + 1);
            }
        }
        match result {
            Ok(out) => append(&mut text, out),
            Err(err) => {
                let _ = write!(text, "[error] {err}");
            }
        }
    }
    finish(text, cap)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> RunOutput {
        RunOutput {
            stdout: "\x1b[31m  α\r\n\n  β \t\x1b[0m".into(),
            raw_stdout_bytes: None,
            stderr: String::new(),
            exit_code: 0,
            elapsed_ms: 7,
            elapsed_us: 7000,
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

    #[test]
    fn keeps_literal_text_and_errors() {
        let mut out = sample();
        assert_eq!(run(&out, 0).text, out.stdout);
        assert_eq!(run(&out, out.stdout.len()).text, out.stdout);
        out.stderr = "bad\n".into();
        out.exit_code = 3;
        assert_eq!(
            run(&out, 0).text,
            format!("{}\n[stderr]\nbad\n[exit 3]", out.stdout)
        );
    }

    #[test]
    fn literal_wire_spill_retains_exact_bytes_and_obeys_zero_cap() {
        let mut out = sample();
        out.stdout = "\"\t\\\n".repeat(2000);
        let render = |cap| crate::output::render_within_wire(cap, |limit| run(&out, limit));
        assert_eq!(render(0).text, out.stdout);
        let limited = render(8800);
        assert!(limited.spilled);
        assert_eq!(limited.sent_bytes, limited.text.len());
        assert_eq!(limited.raw_bytes, out.stdout.len());
        assert!(
            crate::output::json_escaped_len(&limited.text)
                <= crate::output::ANTIGRAVITY_MAX_WIRE_BYTES
        );
        let path = limited
            .text
            .split_once("full output saved to: ")
            .unwrap()
            .1
            .split_once("] ...")
            .unwrap()
            .0;
        assert_eq!(std::fs::read_to_string(path).unwrap(), out.stdout);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn batch_spills_without_mapping_or_folding() {
        let mut out = sample();
        out.stdout = "fn testing() { /* ✨ */ }\n".repeat(200);
        let jobs = [BatchJob {
            id: Some("read".into()),
            cmd: "echo".into(),
            cwd: None,
            timeout_ms: None,
            after: vec![],
            after_any: vec![],
            reserve_output_bytes: None,
        }];
        let expected = format!("=== [1: read]\n{}", out.stdout);
        let result = BatchOutput {
            results: vec![Ok(out)],
            total_elapsed_ms: 0,
        };
        assert_eq!(batch(&result, &jobs, 0).text, expected);
        let page = batch(&result, &jobs, 700);
        assert!(page.spilled && page.sent_bytes <= 700);
        assert!(page.text.starts_with("=== [1: read]\nfn testing"));
        let path = page
            .text
            .split_once("full output saved to: ")
            .unwrap()
            .1
            .split_once("] ...")
            .unwrap()
            .0;
        assert_eq!(std::fs::read_to_string(path).unwrap(), expected);
        std::fs::remove_file(path).unwrap();
    }
}
