//! The output schema of a family in the shape that the strict mode of a provider takes.

use serde_json::{Map, Value, json};

/// The `response_format` that asks for an answer of exactly this schema.
///
/// The schema accepts what the contract accepts. The annotations that strict mode refuses are left
/// out, and the prompt still has the whole schema.
pub(crate) fn strict_response_format(schema: &Value) -> Value {
    let name = schema
        .get("title")
        .and_then(Value::as_str)
        .unwrap_or("answer");
    json!({
        "type": "json_schema",
        "json_schema": {"name": name, "strict": true, "schema": strict(schema)},
    })
}

fn strict(schema: &Value) -> Value {
    let Value::Object(node) = schema else {
        return schema.clone();
    };
    if let Some(reference) = node.get("$ref") {
        return json!({"$ref": reference});
    }
    // A Rust enum of names is a `oneOf` of constants, because each name has its own description.
    if let Some(names) = node.get("oneOf").and_then(constants) {
        return json!({"type": "string", "enum": names});
    }
    let kept = node.iter().filter_map(|(keyword, value)| {
        let value = match (keyword.as_str(), value) {
            // `format` holds only names of Rust integers here.
            ("$schema" | "format", _) => return None,
            ("properties" | "$defs", Value::Object(named)) => named
                .iter()
                .map(|(name, schema)| (name.clone(), strict(schema)))
                .collect::<Map<_, _>>()
                .into(),
            ("items", schema) => strict(schema),
            _ => value.clone(),
        };
        Some((keyword.clone(), value))
    });
    Value::Object(kept.collect())
}

/// The names, when every variant is a constant string.
fn constants(variants: &Value) -> Option<Vec<&str>> {
    variants
        .as_array()?
        .iter()
        .map(|variant| variant.get("const")?.as_str())
        .collect()
}
