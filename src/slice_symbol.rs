use std::path::Path;

use crate::builtins_code;

pub(crate) const MAX_SYMBOL_LINES: usize = 200;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SliceSelectors<'a> {
    Ranges(Vec<(usize, usize)>),
    Symbols(Vec<&'a str>),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SliceTarget<'a> {
    pub file: &'a str,
    pub selectors: SliceSelectors<'a>,
}

/// Parses `file:start-end[,start2-end2,...]`, `file:line`, or `file#symbol[,sym2,...]`.
/// Preserves Windows drive prefixes like `C:/foo/bar.rs:10-20,50-60` and `C:/foo/bar.rs#fn_name`.
pub(crate) fn parse_slice_target(spec: &str, default_ctx: usize) -> Option<SliceTarget<'_>> {
    // A valid range suffix wins even if the Windows filename contains '#'.
    if let Some((file, suffix)) = spec.rsplit_once(':') {
        if !file.is_empty() {
            if let Some(ranges) = suffix
                .split(',')
                .map(|s| parse_single_range(s.trim(), default_ctx))
                .collect::<Option<Vec<_>>>()
            {
                return Some(SliceTarget {
                    file,
                    selectors: SliceSelectors::Ranges(ranges),
                });
            }
        }
    }

    let (file, suffix) = spec.rsplit_once('#')?;
    if file.is_empty() || suffix.contains(['/', '\\']) {
        return None;
    }
    let symbols: Vec<_> = suffix.split(',').map(str::trim).collect();
    if symbols.iter().any(|s| s.is_empty()) {
        return None;
    }
    Some(SliceTarget {
        file,
        selectors: SliceSelectors::Symbols(symbols),
    })
}

fn parse_single_range(seg: &str, default_ctx: usize) -> Option<(usize, usize)> {
    if let Some((a, b)) = seg.split_once('-') {
        let s = a.trim().parse::<usize>().ok()?.max(1);
        let e = if b.trim().is_empty() {
            s.saturating_add(50)
        } else {
            b.trim().parse::<usize>().ok()?.max(s)
        };
        Some((s, e))
    } else {
        let center = seg.parse::<usize>().ok()?.max(1);
        Some((
            center.saturating_sub(default_ctx).max(1),
            center.saturating_add(default_ctx),
        ))
    }
}

/// Scan declarations once, preserving the requested order and all overloads.
/// Each pair is a 1-based inclusive range. Cancellation discards the partial result.
pub(crate) fn resolve_symbols(
    lines: &[&str],
    file_path: &str,
    symbols: &[&str],
    abort: &std::sync::atomic::AtomicBool,
) -> Option<Vec<Vec<(usize, usize)>>> {
    let ext = Path::new(file_path)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let markdown = matches!(ext.as_str(), "md" | "markdown");
    let mut fence = crate::digest::FenceTracker::default();
    let mut matches = vec![Vec::new(); symbols.len()];
    for (idx, &raw) in lines.iter().enumerate() {
        if abort.load(std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        let line = raw.trim_start_matches('\u{feff}');
        if markdown && fence.feed_line(line) {
            continue;
        }
        let Some(name) = declaration_name(line, &ext, lines.get(idx + 1).copied()) else {
            continue;
        };
        for (&symbol, ranges) in symbols.iter().zip(&mut matches) {
            if name == symbol
                || (markdown && name.eq_ignore_ascii_case(symbol))
                || (matches!(ext.as_str(), "lua" | "luau")
                    && name.rsplit(['.', ':']).next() == Some(symbol))
            {
                ranges.push((idx + 1, find_symbol_end_line(lines, idx, &ext)));
            }
        }
    }
    Some(matches)
}

// Compare only the declared name. A type, argument or call in the same line
// is not a second definition. All slices here use UTF-8 character boundaries.
fn declaration_name<'a>(line: &'a str, ext: &str, next: Option<&str>) -> Option<&'a str> {
    let trimmed = line.trim();
    if matches!(ext, "yaml" | "yml") {
        let (key, _) = trimmed.split_once(':')?;
        return (!key.starts_with('#')).then(|| key.trim().trim_matches(['"', '\'']));
    }
    if !builtins_code::is_outline_line(ext, line) {
        // outline omits most class methods. Require a body to exclude bare calls.
        if !is_brace_language(ext) || matches!(ext, "rs" | "go") {
            return None;
        }
        let (prefix, params) = trimmed.split_once('(')?;
        if prefix.contains(['=', '.', '/', '*', '{', ';'])
            || prefix.ends_with("->")
            || prefix.ends_with("::")
            || matches!(
                prefix.split_whitespace().next()?,
                "return" | "throw" | "new" | "if" | "for" | "while" | "switch" | "catch" | "else"
            )
            || !(params.contains('{') || next.is_some_and(|s| s.trim_start().starts_with('{')))
        {
            return None;
        }
        return prefix.split_whitespace().next_back();
    }
    let decl = match ext {
        "md" | "markdown" => return Some(trimmed.trim_start_matches('#').trim()),
        "rs" => builtins_code::strip_rust_visibility(trimmed),
        "go" if trimmed.starts_with("func (") => trimmed.split_once(')')?.1.trim_start(),
        "lua" | "luau" => {
            let decl = trimmed
                .strip_prefix("local ")
                .or_else(|| trimmed.strip_prefix("export "))
                .unwrap_or(trimmed);
            let name = decl.split_whitespace().nth(1)?;
            return name.split(['(', '<', '=']).next();
        }
        _ => trimmed,
    };
    let header = decl
        .split(['(', '<', '[', ':', '=', '{', ';', '/'])
        .next()?;
    let name = header.split_whitespace().next_back()?;
    // An extends/implements clause belongs to the declared class, not its base.
    let mut tokens = header.split_whitespace();
    while let Some(word) = tokens.next() {
        if matches!(word, "class" | "struct" | "interface" | "enum" | "trait") {
            return tokens.next();
        }
    }
    Some(name)
}

fn find_symbol_end_line(lines: &[&str], start_idx: usize, ext: &str) -> usize {
    let max_idx = (start_idx + MAX_SYMBOL_LINES - 1).min(lines.len().saturating_sub(1));
    if matches!(ext, "md" | "markdown") {
        return find_markdown_end(lines, start_idx, max_idx);
    }
    if matches!(ext, "py" | "pyi" | "yaml" | "yml" | "lua" | "luau") {
        let header = lines[start_idx].trim();
        if matches!(ext, "lua" | "luau") {
            if header.starts_with("type ") || header.starts_with("export type ") {
                return if header.contains('{') {
                    find_brace_end(lines, start_idx, max_idx, ext)
                } else {
                    start_idx + 1
                };
            }
            if header.ends_with(" end") {
                return start_idx + 1;
            }
        }
        return find_indent_end(lines, start_idx, max_idx, ext);
    }
    if is_brace_language(ext) {
        return find_brace_end(lines, start_idx, max_idx, ext);
    }
    (start_idx + 30).min(max_idx) + 1
}

fn is_brace_language(ext: &str) -> bool {
    matches!(
        ext,
        "rs" | "java"
            | "kt"
            | "kts"
            | "cs"
            | "ts"
            | "tsx"
            | "js"
            | "jsx"
            | "mjs"
            | "cjs"
            | "go"
            | "c"
            | "h"
            | "cc"
            | "cpp"
            | "hpp"
            | "cxx"
    )
}

fn find_brace_end(lines: &[&str], start_idx: usize, max_idx: usize, ext: &str) -> usize {
    let mut depth = 0i32;
    let mut saw_open = false;
    let mut block_comment = false;
    for (idx, &raw) in lines.iter().enumerate().take(max_idx + 1).skip(start_idx) {
        // A semicolon-free JS/TS expression must not swallow the following declaration.
        if !saw_open
            && !block_comment
            && idx > start_idx
            && matches!(ext, "ts" | "tsx" | "js" | "jsx" | "mjs" | "cjs")
            && leading_spaces(raw) <= leading_spaces(lines[start_idx])
            && builtins_code::is_outline_line(ext, raw)
        {
            return idx;
        }
        let (opens, closes, ends_semi) = scan_line_braces(raw, &mut block_comment, ext == "rs");
        if opens > 0 {
            saw_open = true;
        }
        depth += opens - closes;
        if saw_open && depth <= 0 {
            return idx + 1;
        }
        if !saw_open && ends_semi {
            return idx + 1;
        }
    }
    max_idx + 1
}

fn scan_line_braces(line: &str, block_comment: &mut bool, rust: bool) -> (i32, i32, bool) {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut opens = 0i32;
    let mut closes = 0i32;
    let mut in_str: Option<u8> = None;
    let mut last_code_byte = 0u8;

    while i < bytes.len() {
        let b = bytes[i];
        if *block_comment {
            if b == b'*' && bytes.get(i + 1) == Some(&b'/') {
                *block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if let Some(q) = in_str {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_str = None;
            }
            i += 1;
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'/') {
            break;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            *block_comment = true;
            i += 2;
            continue;
        }
        // A Rust lifetime ('a, 'static) does not start a quoted character.
        let lifetime = rust
            && b == b'\''
            && bytes
                .get(i + 1)
                .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
            && bytes.get(i + 2) != Some(&b'\'');
        if b == b'"' || (b == b'\'' && !lifetime) || b == b'`' {
            in_str = Some(b);
            i += 1;
            continue;
        }
        if b == b'{' {
            opens += 1;
        } else if b == b'}' {
            closes += 1;
        }
        if !b.is_ascii_whitespace() {
            last_code_byte = b;
        }
        i += 1;
    }
    (opens, closes, last_code_byte == b';')
}

fn find_indent_end(lines: &[&str], start_idx: usize, max_idx: usize, ext: &str) -> usize {
    let base_indent = leading_spaces(lines[start_idx]);
    let mut last_non_empty = start_idx;
    for (idx, &raw) in lines
        .iter()
        .enumerate()
        .take(max_idx + 1)
        .skip(start_idx + 1)
    {
        if raw.trim().is_empty() {
            continue;
        }
        if leading_spaces(raw) <= base_indent {
            if matches!(ext, "lua" | "luau") && raw.split_whitespace().next() == Some("end") {
                return idx + 1;
            }
            if matches!(ext, "py" | "pyi") && raw.trim_start().starts_with(')') {
                last_non_empty = idx;
                continue;
            }
            return last_non_empty + 1;
        }
        last_non_empty = idx;
    }
    last_non_empty + 1
}

fn leading_spaces(line: &str) -> usize {
    line.bytes()
        .take_while(|&b| b == b' ' || b == b'\t')
        .map(|b| if b == b'\t' { 4 } else { 1 })
        .sum()
}

fn find_markdown_end(lines: &[&str], start_idx: usize, max_idx: usize) -> usize {
    let mut fence = crate::digest::FenceTracker::default();
    let base_level = lines[start_idx]
        .trim_start_matches('\u{feff}')
        .trim_start()
        .bytes()
        .take_while(|&b| b == b'#')
        .count();
    for (idx, &raw) in lines
        .iter()
        .enumerate()
        .take(max_idx + 1)
        .skip(start_idx + 1)
    {
        let trimmed = raw.trim_start();
        if !fence.feed_line(raw) && builtins_code::is_outline_line("md", raw) {
            let level = trimmed.bytes().take_while(|&b| b == b'#').count();
            if level > 0 && level <= base_level {
                return idx;
            }
        }
    }
    max_idx + 1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve_symbol_ranges(lines: &[&str], path: &str, symbol: &str) -> Vec<(usize, usize)> {
        resolve_symbols(lines, path, &[symbol], &false.into())
            .unwrap()
            .pop()
            .unwrap()
    }

    #[test]
    fn parses_multi_range_and_symbol_specs_including_windows_paths() {
        assert_eq!(
            parse_slice_target("C:/repo/Foo.java:10-20,50-60,80", 5),
            Some(SliceTarget {
                file: "C:/repo/Foo.java",
                selectors: SliceSelectors::Ranges(vec![(10, 20), (50, 60), (75, 85)]),
            })
        );
        assert_eq!(
            parse_slice_target("C:/repo/Foo.java#saveConvoi,deleteConvoi", 10),
            Some(SliceTarget {
                file: "C:/repo/Foo.java",
                selectors: SliceSelectors::Symbols(vec!["saveConvoi", "deleteConvoi"]),
            })
        );
        assert_eq!(parse_slice_target("no_range.rs", 10), None);
    }

    #[test]
    fn hash_in_path_preserves_ranges_and_empty_selectors_are_rejected() {
        assert_eq!(
            parse_slice_target(r"C:\a#b\file#1.rs:3,6-7", 0),
            Some(SliceTarget {
                file: r"C:\a#b\file#1.rs",
                selectors: SliceSelectors::Ranges(vec![(3, 3), (6, 7)]),
            })
        );
        for invalid in [
            "a.rs:",
            "a.rs:3,",
            "a.rs:1,,2",
            "a.rs#",
            "a.rs#fn,",
            "a.rs#,fn",
        ] {
            assert_eq!(parse_slice_target(invalid, 0), None);
        }
    }

    #[test]
    fn declarations_ignore_calls_parameters_and_multibyte_prefixes() {
        let rs = [
            "fn 更新版() {}",
            "pub(crate) fn 更新<'a>(name: &'a str) {",
            "    /* }",
            "    } */",
            "    log(name);",
            "}",
            "fn other(更新: u8) {",
            "    更新()",
            "}",
        ];
        assert_eq!(resolve_symbol_ranges(&rs, "a.rs", "更新"), [(2, 6)]);
        assert!(resolve_symbol_ranges(&rs, "a.rs", "name").is_empty());
        assert!(resolve_symbols(&rs, "a.rs", &["更新"], &true.into()).is_none());
        let py = ["def name(): pass", "def other(name): pass"];
        assert_eq!(resolve_symbol_ranges(&py, "a.py", "name"), [(1, 1)]);
        let ts = ["export function work() {", "    return 1;", "}", "work()"];
        assert_eq!(resolve_symbol_ranges(&ts, "a.ts", "work"), [(1, 3)]);
    }

    #[test]
    fn javascript_strings_and_python_signatures_stay_in_their_blocks() {
        let ts = [
            "export const id = (v) => v",
            "export function log() {",
            "    console.log('a }');",
            "}",
            "export const next = 1",
        ];
        assert_eq!(resolve_symbol_ranges(&ts, "m.ts", "id"), [(1, 1)]);
        assert_eq!(resolve_symbol_ranges(&ts, "m.ts", "log"), [(2, 4)]);
        let py = [
            "def first(",
            "    x: str,",
            ") -> str:",
            "    return x",
            "def next(): pass",
        ];
        assert_eq!(resolve_symbol_ranges(&py, "m.py", "first"), [(1, 4)]);
    }

    #[test]
    fn markdown_uses_outline_fences_and_stops_at_sibling_headings() {
        let md = [
            "# Start",
            "~~~",
            "# Example",
            "~~~",
            "## Nested",
            "body",
            "# Next",
        ];
        assert_eq!(resolve_symbol_ranges(&md, "a.md", "start"), [(1, 6)]);
        assert!(resolve_symbol_ranges(&md, "a.md", "Example").is_empty());
    }

    #[test]
    fn slices_luau_methods_without_the_next_function() {
        let lua = [
            "function Player:Jump()",
            "    self:Move()",
            "end",
            "local function next() end",
        ];
        for name in ["Jump", "Player:Jump"] {
            assert_eq!(resolve_symbol_ranges(&lua, "m.luau", name), [(1, 3)]);
        }
    }

    #[test]
    fn symbol_scan_limits_each_match_and_keeps_overloads() {
        let mut lines = vec!["fn same() {"];
        lines.extend(vec!["    body();"; 210]);
        lines.extend(["}", "fn same() {}"]);
        assert_eq!(
            resolve_symbol_ranges(&lines, "a.rs", "same"),
            [(1, 200), (213, 213)]
        );
    }

    #[test]
    fn resolves_java_and_rust_method_blocks() {
        let java = vec![
            "public class Demo {",
            "    public void first() {",
            "        System.out.println(\"}\");",
            "    }",
            "    public int second(int x) {",
            "        if (x > 0) {",
            "            return x;",
            "        }",
            "        return 0;",
            "    }",
            "}",
        ];
        assert_eq!(
            resolve_symbol_ranges(&java, "Demo.java", "first"),
            vec![(2, 4)]
        );
        assert_eq!(
            resolve_symbol_ranges(&java, "Demo.java", "second"),
            vec![(5, 10)]
        );
        assert!(resolve_symbol_ranges(&java, "Demo.java", "missing").is_empty());
    }

    #[test]
    fn resolves_python_indent_block() {
        let py = vec![
            "def alpha():",
            "    x = 1",
            "    return x",
            "",
            "def beta():",
            "    return 2",
        ];
        assert_eq!(resolve_symbol_ranges(&py, "app.py", "alpha"), vec![(1, 3)]);
        assert_eq!(resolve_symbol_ranges(&py, "app.py", "beta"), vec![(5, 6)]);
    }
}
