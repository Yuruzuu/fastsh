use std::path::Path;

use crate::builtins_code;

const MAX_OUTLINE_ITEMS: usize = 12;
const MAX_ITEM_CHARS: usize = 72;

/// Summarizes code declarations found in omitted trailing lines of a `cat` spill.
/// Returns `None` when the file extension has no outline rules or no declarations are found.
pub(crate) fn summarize_omitted_code_outline(
    omitted_lines: &[&str],
    file_path: &str,
    first_omitted_line: usize,
    max_bytes: usize,
) -> Option<String> {
    if omitted_lines.is_empty() || max_bytes < 64 {
        return None;
    }
    let ext = Path::new(file_path)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)?;
    if !builtins_code::has_outline_rules(&ext) || matches!(ext.as_str(), "md" | "markdown") {
        return None;
    }

    let mut items: Vec<String> = Vec::new();
    let mut total_found = 0usize;
    for (idx, &raw) in omitted_lines.iter().enumerate() {
        if !builtins_code::is_outline_line(&ext, raw) {
            continue;
        }
        total_found += 1;
        if items.len() < MAX_OUTLINE_ITEMS {
            let line_no = first_omitted_line + idx;
            let trimmed = truncate_chars(raw.trim(), MAX_ITEM_CHARS);
            items.push(format!("L{line_no}: {trimmed}"));
        }
    }
    if items.is_empty() {
        return None;
    }

    let mut out = format!("[omitted outline ({total_found} symbols):");
    let mut shown = 0usize;
    for item in &items {
        let sep = if shown == 0 { " " } else { " | " };
        // Leave room for a closing ` (+N more)]` suffix.
        if out.len() + sep.len() + item.len() + 16 > max_bytes {
            break;
        }
        out.push_str(sep);
        out.push_str(item);
        shown += 1;
    }
    if shown == 0 {
        return None;
    }
    let remaining = total_found.saturating_sub(shown);
    if remaining > 0 {
        out.push_str(&format!(" (+{remaining} more)"));
    }
    out.push(']');
    Some(out)
}

fn truncate_chars(s: &str, max_chars: usize) -> &str {
    match s.char_indices().nth(max_chars) {
        Some((idx, _)) => &s[..idx],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarizes_omitted_rust_and_java_outline() {
        let lines = vec![
            "    let x = 1;",
            "pub fn alpha(a: i32) -> i32 {",
            "    a + 1",
            "}",
            "pub struct Beta {",
            "    field: String,",
            "}",
        ];
        let summary = summarize_omitted_code_outline(&lines, "src/demo.rs", 50, 400).unwrap();
        assert!(summary.contains("omitted outline (2 symbols)"), "{summary}");
        assert!(summary.contains("L51: pub fn alpha"), "{summary}");
        assert!(summary.contains("L54: pub struct Beta"), "{summary}");
    }

}
