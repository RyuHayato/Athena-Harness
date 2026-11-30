pub mod apply_patch;
pub mod batch;
pub mod hashline;
mod neighborhood;
pub mod read_file;
pub mod str_replace;

use athena_contract::AthenaError;

/// Include structured stale-anchor context in errors sent to the model.
pub fn render_error(error: AthenaError) -> AthenaError {
    if let AthenaError::StaleEditHash {
        ref neighborhood, ..
    } = error
    {
        AthenaError::Tool {
            tool: "hashline_edit".into(),
            message: format!("{error}\nLive file neighborhood:\n{neighborhood}"),
        }
    } else {
        error
    }
}

/// Attach compact live context to validation failures at the tool boundary.
pub fn error_with_neighborhood(
    tool: &str,
    error: AthenaError,
    text: &str,
    needle: &str,
    line: Option<usize>,
) -> AthenaError {
    let error = render_error(error);
    if error.to_string().contains("Live file neighborhood") {
        return error;
    }
    AthenaError::Tool {
        tool: tool.into(),
        message: format!(
            "{error}\nLive file neighborhood:\n{}",
            neighborhood::window(text, needle, line)
        ),
    }
}
