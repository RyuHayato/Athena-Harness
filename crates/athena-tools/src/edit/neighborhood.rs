use super::read_file::line_hash;
use athena_contract::AthenaError;
use std::path::Path;

/// A small live-file window, centered on the strongest matching context line.
pub(super) fn window(text: &str, context: &str, line_hint: Option<usize>) -> String {
    let lines: Vec<_> = text.lines().collect();
    if lines.is_empty() {
        return "[empty file]".into();
    }
    let hint = line_hint
        .unwrap_or(1)
        .saturating_sub(1)
        .min(lines.len() - 1);
    let contexts: Vec<_> = context
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let mut best = (0, hint);
    for (index, line) in lines.iter().enumerate() {
        let candidate = line.trim();
        let score = contexts
            .iter()
            .map(|needle| {
                if candidate == *needle {
                    10_000 + needle.len().min(1_000)
                } else if candidate.contains(*needle)
                    || needle.contains(candidate) && !candidate.is_empty()
                {
                    1_000 + candidate.len().min(needle.len()).min(500)
                } else {
                    let tokens = needle.split(|ch: char| !ch.is_alphanumeric() && ch != '_');
                    tokens
                        .filter(|token| token.len() > 2 && candidate.contains(token))
                        .count()
                        * 10
                        + candidate
                            .chars()
                            .zip(needle.chars())
                            .take_while(|(a, b)| a == b)
                            .count()
                            .min(9)
                }
            })
            .max()
            .unwrap_or(0);
        if score > best.0 || score == best.0 && index.abs_diff(hint) < best.1.abs_diff(hint) {
            best = (score, index);
        }
    }
    let center = best.1;
    let lo = center.saturating_sub(3);
    let hi = (center + 4).min(lines.len());
    (lo..hi)
        .map(|index| {
            let line = lines[index];
            let mut shown: String = line.chars().take(180).collect();
            if shown.len() < line.len() {
                shown.push('…');
            }
            format!("{}:{}| {}", index + 1, line_hash(line), shown)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(super) fn attach(
    error: AthenaError,
    tool: &str,
    path: &Path,
    text: &str,
    context: &str,
    line_hint: Option<usize>,
) -> AthenaError {
    if matches!(error, AthenaError::StaleEditHash { .. })
        || error.to_string().contains("Live file neighborhood")
    {
        return error;
    }
    AthenaError::Tool {
        tool: tool.into(),
        message: format!(
            "{error}\nLive file neighborhood ({}):\n{}",
            path.display(),
            window(text, context, line_hint)
        ),
    }
}
