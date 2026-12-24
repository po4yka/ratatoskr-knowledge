//! U+0000, the one character that `PostgreSQL` stores neither in `text` nor in `jsonb`.
//!
//! A source loses it before its context is built, so the model, the citations, search and the stored
//! document have one text. An answer that has it is invalid.

use serde_json::Value;

/// `text` with a space in the place of each U+0000. The length and the word boundary stay.
pub(crate) fn without_nul(text: &str) -> String {
    text.replace('\0', " ")
}

/// Whether a string or a key inside `value` has U+0000.
pub(crate) fn holds_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(holds_nul),
        Value::Object(fields) => fields
            .iter()
            .any(|(key, value)| key.contains('\0') || holds_nul(value)),
        _ => false,
    }
}

/// Applies [`without_nul`] to every string value inside `value`.
pub(crate) fn clean_strings(value: &mut Value) {
    match value {
        Value::String(text) if text.contains('\0') => *text = without_nul(text),
        Value::Array(items) => items.iter_mut().for_each(clean_strings),
        Value::Object(fields) => fields.values_mut().for_each(clean_strings),
        _ => {}
    }
}
