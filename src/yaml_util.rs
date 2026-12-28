#![forbid(unsafe_code)]
//! Pure-Rust YAML parse and emit helpers backed by `yaml-rust2`.
//!
//! Replaces unmaintained `serde_yaml` (`RUSTSEC-2024-0449` / `unsafe-libyaml`)
//! for OpenAPI YAML->JSON conversion and `EXPLAIN (FORMAT YAML)` rendering.

use serde::Serialize;
use serde_json::{Map, Number, Value};
use yaml_rust2::{yaml::Hash, Yaml, YamlEmitter, YamlLoader};

/// Parse a single-document YAML string into a `serde_json::Value`.
pub fn parse_yaml_to_json(yaml_str: &str) -> std::result::Result<Value, String> {
    let docs = YamlLoader::load_from_str(yaml_str).map_err(|e| e.to_string())?;
    let mut iter = docs.into_iter();
    let Some(first) = iter.next() else {
        return Ok(Value::Null);
    };
    if iter.next().is_some() {
        return Err("multiple YAML documents are not supported".to_string());
    }
    yaml_to_json(first)
}

/// Serialize a `serde::Serialize` value as a YAML document string.
pub fn to_yaml_string<T: Serialize + ?Sized>(value: &T) -> std::result::Result<String, String> {
    let json_val = serde_json::to_value(value).map_err(|e| e.to_string())?;
    let yaml_val = json_to_yaml(json_val);
    let mut out = String::new();
    let mut emitter = YamlEmitter::new(&mut out);
    emitter.dump(&yaml_val).map_err(|e| e.to_string())?;
    if !out.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
}

fn yaml_to_json(node: Yaml) -> std::result::Result<Value, String> {
    match node {
        Yaml::Null | Yaml::BadValue => Ok(Value::Null),
        Yaml::Boolean(b) => Ok(Value::Bool(b)),
        Yaml::Integer(i) => Ok(Value::Number(Number::from(i))),
        Yaml::Real(s) => {
            let parsed = match s.as_str() {
                ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => Some(f64::INFINITY),
                "-.inf" | "-.Inf" | "-.INF" => Some(f64::NEG_INFINITY),
                ".nan" | "NaN" | ".NAN" => Some(f64::NAN),
                _ => s.parse::<f64>().ok(),
            };
            let Some(f) = parsed else {
                return Err(format!("invalid YAML float literal: {s}"));
            };
            Ok(Number::from_f64(f).map_or(Value::Null, Value::Number))
        }
        Yaml::String(s) => Ok(Value::String(s)),
        Yaml::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                out.push(yaml_to_json(item)?);
            }
            Ok(Value::Array(out))
        }
        Yaml::Hash(map) => {
            let mut obj = Map::new();
            for (k, v) in map {
                let key = yaml_key_to_string(k)?;
                obj.insert(key, yaml_to_json(v)?);
            }
            Ok(Value::Object(obj))
        }
        Yaml::Alias(_) => Err("unresolved YAML alias".to_string()),
    }
}

fn yaml_key_to_string(key: Yaml) -> std::result::Result<String, String> {
    match key {
        Yaml::String(s) => Ok(s),
        Yaml::Integer(i) => Ok(i.to_string()),
        Yaml::Boolean(b) => Ok(b.to_string()),
        Yaml::Real(r) => Ok(r),
        Yaml::Null => Ok("null".to_string()),
        other => Err(format!("unsupported YAML mapping key: {other:?}")),
    }
}

fn json_to_yaml(value: Value) -> Yaml {
    match value {
        Value::Null => Yaml::Null,
        Value::Bool(b) => Yaml::Boolean(b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Yaml::Integer(i)
            } else if let Some(u) = n.as_u64() {
                if let Ok(i) = i64::try_from(u) {
                    Yaml::Integer(i)
                } else {
                    Yaml::Real(u.to_string())
                }
            } else if let Some(f) = n.as_f64() {
                if f.is_finite() {
                    Yaml::Real(n.to_string())
                } else {
                    Yaml::Null
                }
            } else {
                Yaml::Null
            }
        }
        Value::String(s) => Yaml::String(s),
        Value::Array(arr) => Yaml::Array(arr.into_iter().map(json_to_yaml).collect()),
        Value::Object(obj) => {
            let mut hash = Hash::new();
            for (k, v) in obj {
                hash.insert(Yaml::String(k), json_to_yaml(v));
            }
            Yaml::Hash(hash)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_bundled_openapi_yaml_to_json() {
        let yaml = include_str!("api/openapi/openapi.yaml");
        let parsed = parse_yaml_to_json(yaml);
        assert!(parsed.is_ok(), "OpenAPI YAML must parse cleanly: {parsed:?}");
        if let Ok(val) = parsed {
            assert_eq!(val.get("openapi").and_then(Value::as_str), Some("3.0.3"));
            assert!(val.get("paths").and_then(Value::as_object).is_some());
            assert!(val.get("info").and_then(Value::as_object).is_some());
        }
    }

    #[test]
    fn parses_scalars_quotes_arrays_and_rejects_multi_doc() {
        let doc = "flag: true\ncount: 42\nratio: 1.5\nresponses:\n  '200':\n    ok: [a, b]\n";
        let val = parse_yaml_to_json(doc);
        assert!(val.is_ok(), "YAML should parse: {val:?}");
        if let Ok(v) = val {
            assert_eq!(v.get("flag"), Some(&json!(true)));
            assert_eq!(v.get("count"), Some(&json!(42)));
            assert_eq!(v.get("ratio"), Some(&json!(1.5)));
            assert_eq!(
                v.get("responses")
                    .and_then(|r| r.get("200"))
                    .and_then(|c| c.get("ok")),
                Some(&json!(["a", "b"]))
            );
        }
        assert!(parse_yaml_to_json("").is_ok());
        assert!(parse_yaml_to_json("---\na: 1\n---\nb: 2\n").is_err());
        assert!(parse_yaml_to_json("a: [unclosed").is_err());
    }

    #[test]
    fn serializes_and_roundtrips_yaml() {
        let input = json!({
            "plan": {
                "node_type": "SeqScan",
                "cost": 12.5,
                "rows": 3
            },
            "warnings": ["none"],
            "flag": false
        });
        let yaml = to_yaml_string(&input);
        assert!(yaml.is_ok(), "YAML emission should succeed: {yaml:?}");
        if let Ok(text) = yaml {
            assert!(text.ends_with('\n'));
            let back = parse_yaml_to_json(&text);
            assert_eq!(back, Ok(input));
        }
    }

    #[test]
    fn roundtrips_multiline_strings_without_trailing_newline_drift() {
        let input = json!({
            "without_trailing": "line1\nline2",
            "with_trailing": "line1\nline2\n",
            "nested": ["a\nb", "c\nd\n"]
        });
        let yaml = to_yaml_string(&input);
        assert!(yaml.is_ok(), "YAML emission should succeed: {yaml:?}");
        if let Ok(text) = yaml {
            let back = parse_yaml_to_json(&text);
            assert_eq!(back, Ok(input));
        }
    }
}
