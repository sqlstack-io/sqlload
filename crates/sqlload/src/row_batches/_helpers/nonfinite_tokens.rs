//! Snowflake's `NaN`, `Infinity` and `-Infinity` tokens in JSON text, which a standard JSON parser refuses: found where a value starts, outside strings, and masked as numbers of the same length so the text parses and each value's place in it stays the same.

use std::borrow::Cow;

/// The tokens, each with the number of the same length that masks it.
const TOKENS: [(&str, &str, f64); 3] = [
    ("-Infinity", "-0e000000", f64::NEG_INFINITY),
    ("Infinity", "0e000000", f64::INFINITY),
    ("NaN", "0e0", f64::NAN),
];

/// Whether `text` may hold a token: a cheap test before [`masked`] or [`first_nonfinite`] scan it.
pub(crate) fn holds_tokens(text: &str) -> bool {
    text.contains("NaN") || text.contains("Infinity")
}

/// `text` with each token where a value starts masked by a number of the same length (`0e0`, `0e000000`, `-0e000000`), so a standard JSON parser reads it and every value keeps its byte offsets; borrowed when nothing is masked. Text such as `1NaN` stays, and fails as JSON.
pub(crate) fn masked(text: &str) -> Cow<'_, str> {
    if !holds_tokens(text) {
        return Cow::Borrowed(text);
    }
    let mut found: Vec<(usize, &str)> = Vec::new();
    scan(text, |offset, (_, mask, _)| {
        found.push((offset, mask));
        true
    });
    if found.is_empty() {
        return Cow::Borrowed(text);
    }
    let mut out = text.to_owned();
    for (offset, mask) in found {
        out.replace_range(offset..offset + mask.len(), mask);
    }
    Cow::Owned(out)
}

/// The first token where a value starts in `text`, as the float it stands for.
pub(crate) fn first_nonfinite(text: &str) -> Option<f64> {
    if !holds_tokens(text) {
        return None;
    }
    let mut first = None;
    scan(text, |_, (_, _, value)| {
        first = Some(value);
        false
    });
    first
}

/// The value a whole scalar `text` stands for when it is one token.
pub(crate) fn token_value(text: &str) -> Option<f64> {
    TOKENS
        .iter()
        .find(|(token, _, _)| *token == text)
        .map(|(_, _, value)| *value)
}

/// Call `found` with the byte offset of each token where a value starts (first, or after `[`, `,` or `:`), outside strings, until it returns `false`.
fn scan(text: &str, mut found: impl FnMut(usize, (&str, &'static str, f64)) -> bool) {
    let (mut quoted, mut escaped, mut starts_value) = (false, false, true);
    let mut offset = 0;
    while let Some(character) = text[offset..].chars().next() {
        let rest = &text[offset..];
        if !quoted
            && starts_value
            && let Some((token, mask, value)) =
                TOKENS.iter().find(|(token, _, _)| rest.starts_with(token))
        {
            if !found(offset, (token, mask, *value)) {
                return;
            }
            offset += token.len();
            starts_value = false;
            continue;
        }
        match (quoted, escaped, character) {
            (true, true, _) => escaped = false,
            (true, false, '\\') => escaped = true,
            (_, false, '"') => quoted = !quoted,
            _ => {}
        }
        if !quoted && !character.is_whitespace() {
            starts_value = matches!(character, '[' | ',' | ':');
        }
        offset += character.len_utf8();
    }
}
