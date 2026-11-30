//! Shared text-encoding helpers: binary detection and line-ending preservation.

/// Heuristic binary detection: any NUL byte in the first 8 KiB marks the file
/// as binary, matching the convention used by `grep` and Git.
pub fn is_binary(bytes: &[u8]) -> bool {
    bytes.iter().take(8192).any(|&b| b == 0)
}

/// Return the file's dominant line ending: `"\r\n"` when at least half of the
/// line feeds belong to CRLF pairs, `"\n"` otherwise. Files without any line
/// feed default to `"\n"` so replacements never invent carriage returns.
pub fn detect_dominant_newline(text: &str) -> &'static str {
    let total = text.matches('\n').count();
    if total == 0 {
        return "\n";
    }
    if text.matches("\r\n").count() * 2 >= total {
        "\r\n"
    } else {
        "\n"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_detection_scans_only_the_first_8k() {
        assert!(is_binary(b"plain text\x00with nul"));
        assert!(!is_binary(b"plain text with no nul"));
        let mut late_nul = vec![b'a'; 8192];
        late_nul.push(0);
        assert!(!is_binary(&late_nul));
        assert!(is_binary(&vec![0u8; 8192]));
        assert!(!is_binary(b""));
    }

    #[test]
    fn dominant_newline_prefers_the_majority_ending() {
        assert_eq!(detect_dominant_newline("a\r\nb\r\nc\r\n"), "\r\n");
        assert_eq!(detect_dominant_newline("a\nb\r\nc\nd\ne\n"), "\n");
        assert_eq!(detect_dominant_newline("a\nb\nc\r\n"), "\n");
        // One stray CRLF in a mostly-LF file must not flip the whole file.
        assert_eq!(detect_dominant_newline("a\r\nb\nc\nd\ne\nf\n"), "\n");
        // One stray LF in a mostly-CRLF file stays CRLF.
        assert_eq!(detect_dominant_newline("a\r\nb\r\nc\r\nd\r\ne\n"), "\r\n");
        assert_eq!(detect_dominant_newline("no newlines"), "\n");
        assert_eq!(detect_dominant_newline(""), "\n");
    }
}
