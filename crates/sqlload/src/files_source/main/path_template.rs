//! Compile a `path_columns` template into a pattern over the keys below a files source's path.

use crate::column_types::models::Warehouse;
use crate::files_source::_helpers::plan::template::keys_pattern;
use crate::files_source::models::PathTemplate;

/// `text` as a pattern over whole keys below the source's path: `/` separates folders, `*` matches any text inside one segment, a `**` segment any number of folders, and `{name}`, `{name:type}` or `{name:type:format}` captures a value inside one segment (`text` by default; types as `destinations` take them).
pub fn path_template(text: &str, destinations: &[Warehouse]) -> Result<PathTemplate, String> {
    let fail = |reason: String| format!("path_columns {text:?}: {reason}");
    let relative = text.trim_start_matches('/');
    if relative.is_empty() {
        return Err(fail("the template is empty".to_owned()));
    }
    if relative.ends_with('/') {
        return Err(fail(
            "it must match whole file keys, so it cannot end in /; end it with * to match any file name"
                .to_owned(),
        ));
    }
    let (body, captures, formats) = keys_pattern(relative, destinations).map_err(fail)?;
    if captures.is_empty() {
        return Err(fail(
            "it captures nothing; name a value with {column} or {column:type}".to_owned(),
        ));
    }
    let pattern =
        regex::Regex::new(&format!("^{body}$")).map_err(|error| fail(error.to_string()))?;
    Ok(PathTemplate {
        text: text.to_owned(),
        pattern,
        captures,
        formats,
    })
}
