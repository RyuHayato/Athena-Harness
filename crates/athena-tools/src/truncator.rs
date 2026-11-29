/// Truncates long output while reserving space for an explicit omission count.
/// The returned string is always UTF-8 valid and no longer than max_bytes.
pub fn smart_truncate(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    if max_bytes == 0 {
        return String::new();
    }
    let short_notice = format!("+{}B", text.len());
    if max_bytes < 32 {
        if max_bytes >= short_notice.len() {
            return short_notice;
        }
        if max_bytes >= 3 {
            return "...".into();
        }
        let mut prefix = String::new();
        for ch in text.chars() {
            if prefix.len() + ch.len_utf8() > max_bytes {
                break;
            }
            prefix.push(ch);
        }
        return prefix;
    }

    // Keep line terminators attached to their source line so omitted_bytes is
    // an exact count of bytes from the original text that were not retained.
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let notice_reserve = format!("\n[... omitted {} bytes ...]\n", text.len()).len();
    let content_budget = max_bytes.saturating_sub(notice_reserve);
    let head_budget = content_budget * 35 / 100;
    let tail_budget = content_budget * 35 / 100;
    let error_budget = content_budget.saturating_sub(head_budget + tail_budget);
    let mut selected = vec![false; lines.len()];
    let mut head = String::new();
    let mut head_bytes = 0;
    for (index, line) in lines.iter().enumerate() {
        if head_bytes + line.len() > head_budget {
            break;
        }
        selected[index] = true;
        head.push_str(line);
        head_bytes += line.len();
    }
    let mut tail_lines = Vec::new();
    let mut tail_bytes = 0;
    for index in (0..lines.len()).rev() {
        if selected[index] || tail_bytes + lines[index].len() > tail_budget {
            break;
        }
        selected[index] = true;
        tail_lines.push(index);
        tail_bytes += lines[index].len();
    }
    tail_lines.reverse();

    let mut error_lines = Vec::new();
    let mut error_bytes = 0;
    for (index, line) in lines.iter().enumerate() {
        let lower = line.to_ascii_lowercase();
        let is_error = [
            "error",
            "failed",
            "panic",
            "exception",
            "assertion",
            "warning:",
        ]
        .iter()
        .any(|marker| lower.contains(marker));
        if is_error && !selected[index] && error_bytes + line.len() <= error_budget {
            selected[index] = true;
            error_lines.push(index);
            error_bytes += line.len();
        }
    }

    let kept_bytes = head_bytes + tail_bytes + error_bytes;
    let omitted_bytes = text.len().saturating_sub(kept_bytes);
    let notice = format!("\n[... omitted {omitted_bytes} bytes ...]\n");
    let mut out = head;
    out.push_str(&notice);
    for index in error_lines {
        out.push_str(lines[index]);
    }
    for index in tail_lines {
        out.push_str(lines[index]);
    }
    // The reserved header budget should make this unnecessary, but preserve
    // the byte bound if a future notice format changes.
    if out.len() > max_bytes {
        let safe_end = text
            .char_indices()
            .map(|(index, ch)| index + ch.len_utf8())
            .take_while(|end| *end <= max_bytes)
            .last()
            .unwrap_or(0);
        return text[..safe_end].to_owned();
    }
    out
}
