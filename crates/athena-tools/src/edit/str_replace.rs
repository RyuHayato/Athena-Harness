use athena_contract::AthenaError;
use std::{fs, path::Path};
pub fn str_replace(path: impl AsRef<Path>, old: &str, new: &str) -> Result<(), AthenaError> {
    let p = path.as_ref();
    let bytes = fs::read(p)?;
    let text = String::from_utf8(bytes).map_err(|e| AthenaError::Tool {
        tool: "str_replace".into(),
        message: e.to_string(),
    })?;
    let count = text.match_indices(old).count();
    if count != 1 {
        let lines = text
            .match_indices(old)
            .map(|(i, _)| text[..i].bytes().filter(|b| *b == b'\n').count() + 1)
            .collect::<Vec<_>>();
        return Err(AthenaError::Tool {
            tool: "str_replace".into(),
            message: format!("expected one match, found {count} at lines {lines:?}"),
        });
    }
    fs::write(p, text.replacen(old, new, 1))?;
    Ok(())
}
