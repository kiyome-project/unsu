//! HCL and JSON into one value tree (config.md §2: JSON objects are HCL
//! blocks). Strings zeroize on drop, as any of them may be `encrypt`.

use std::collections::BTreeMap;

use hcl::eval::{Context, Evaluate as _};
use hcl::expr::{Expression, ObjectKey, Operation, UnaryOperator};
use hcl::template::{Element, Template};
use zeroize::Zeroizing;

use crate::error::ConfigError;
use crate::hcl1::split_attributes;
use crate::merge::{Lists, merge};

/// The deepest a tree may nest, counting blocks and block labels (ARC-6:
/// each HCL label adds a level, and the parser does not limit labels).
// ruling: unsu limit, review of task 8 (I3); the parsers stop near 64 (HCL) and 128 (JSON) on their own.
pub(crate) const MAX_DEPTH: usize = 64;

/// A config object.
pub(crate) type Map = BTreeMap<String, Node>;

/// A config value. Nulls are dropped when read: a null key is unset.
#[derive(Clone)]
pub(crate) enum Node {
    Bool(bool),
    Int(i64),
    /// A number that is not an `i64`; no key that unsu reads takes one.
    Float,
    Str(Zeroizing<String>),
    List(Vec<Node>),
    Map(Map),
}

impl Node {
    /// The Go type name `mapstructure` would see, for type errors (config.md §2
    /// observed `string`, `int` and `bool`; the others are unsu's).
    pub(crate) fn go_type(&self) -> &'static str {
        match self {
            Node::Bool(_) => "bool",
            Node::Int(_) => "int",
            Node::Float => "float64",
            Node::Str(_) => "string",
            Node::List(_) => "slice",
            Node::Map(_) => "map",
        }
    }

    pub(crate) fn str(s: impl Into<String>) -> Node {
        Node::Str(Zeroizing::new(s.into()))
    }
}

/// `text` as JSON. `name` names the source in errors.
pub(crate) fn parse_json(text: &str, name: &str) -> Result<Map, ConfigError> {
    let value: serde_json::Value = serde_json::from_str(text).map_err(|e| ConfigError::Parse {
        source_name: name.to_owned(),
        // Position only: serde_json's text can quote the input.
        // unsu text: Consul's parse errors are not recorded (config.md §3 shows `data_dir cannot be empty`).
        detail: format!("syntax error at line {}, column {}", e.line(), e.column()),
    })?;
    match from_json(value) {
        Some(Node::Map(m)) => Ok(m),
        _ => Err(ConfigError::Parse {
            source_name: name.to_owned(),
            // unsu text
            detail: "not an object".to_owned(),
        }),
    }
}

fn from_json(v: serde_json::Value) -> Option<Node> {
    use serde_json::Value;
    Some(match v {
        Value::Null => return None,
        Value::Bool(b) => Node::Bool(b),
        Value::Number(n) => n.as_i64().map_or(Node::Float, Node::Int),
        Value::String(s) => Node::Str(Zeroizing::new(s)),
        Value::Array(a) => Node::List(a.into_iter().filter_map(from_json).collect()),
        Value::Object(o) => Node::Map(
            o.into_iter()
                .filter_map(|(k, v)| Some((k, from_json(v)?)))
                .collect(),
        ),
    })
}

/// `text` as an HCL body. Attribute values must be literals (ruling
/// M4c-Q52); a repeated block merges into the earlier one, and of a duplicate
/// attribute the later value counts (config.md §3).
pub(crate) fn parse_hcl(text: &str, name: &str) -> Result<Map, ConfigError> {
    // ruling: M4c-Q41, hcl-rs is HCL2 and refuses the HCL1 forms.
    let (text, lines) = split_attributes(text);
    let body = hcl::parse(&text).map_err(|e| ConfigError::Parse {
        source_name: name.to_owned(),
        // Position only: the parser's text quotes the input line.
        // unsu text, as for JSON.
        detail: match &e {
            hcl::Error::Parse(p) => {
                let (line, column) = (p.location().line(), p.location().column());
                format!(
                    "syntax error at line {}, column {}",
                    lines.original(line),
                    lines.column(line, column)
                )
            }
            _ => "syntax error".to_owned(),
        },
    })?;
    from_body(body, name, "", 0)
}

fn from_body(body: hcl::Body, name: &str, prefix: &str, depth: usize) -> Result<Map, ConfigError> {
    let ctx = Context::new();
    let mut map = Map::new();
    for structure in body {
        match structure {
            hcl::Structure::Attribute(a) => {
                let key = a.key.into_inner();
                // ruling: M4c-Q52. Refused before evaluation, which is unbounded
                // (nested `for`s multiply); HCL1 has no expressions.
                if !is_literal(&a.expr) {
                    return Err(ConfigError::Parse {
                        source_name: name.to_owned(),
                        // unsu text; the path only, as the expression may hold a secret.
                        detail: format!("{prefix}{key}: expressions are not supported"),
                    });
                }
                let value = a.expr.evaluate(&ctx).map_err(|_| ConfigError::Parse {
                    source_name: name.to_owned(),
                    // unsu text; the key only, as the expression may hold a secret.
                    detail: format!("cannot evaluate {key}"),
                })?;
                match from_hcl(value) {
                    Some(v) => map.insert(key, v),
                    None => map.remove(&key),
                };
            }
            hcl::Structure::Block(b) => {
                let depth = depth + 1 + b.labels.len();
                if depth > MAX_DEPTH {
                    return Err(ConfigError::Parse {
                        source_name: name.to_owned(),
                        // unsu text
                        detail: format!("nesting deeper than {MAX_DEPTH} levels"),
                    });
                }
                let mut path = format!("{prefix}{}.", b.identifier.as_str());
                for label in &b.labels {
                    path.push_str(label.as_str());
                    path.push('.');
                }
                let mut node = Node::Map(from_body(b.body, name, &path, depth)?);
                for label in b.labels.into_iter().rev() {
                    node = Node::Map(Map::from([(label.into_inner(), node)]));
                }
                let block = Map::from([(b.identifier.into_inner(), node)]);
                merge(&mut map, block, Lists::Append);
            }
        }
    }
    Ok(map)
}

/// Whether `e` is a literal: null, a bool, a (negated) number, a string or
/// template without interpolations or directives, or a list or object of
/// literals.
fn is_literal(e: &Expression) -> bool {
    match e {
        Expression::Null | Expression::Bool(_) | Expression::Number(_) | Expression::String(_) => {
            true
        }
        Expression::Array(items) => items.iter().all(is_literal),
        Expression::Object(o) => o.iter().all(|(k, v)| {
            let key = match k {
                ObjectKey::Identifier(_) => true,
                ObjectKey::Expression(k) => is_literal(k),
                _ => false,
            };
            key && is_literal(v)
        }),
        Expression::TemplateExpr(t) => Template::from_expr(t).is_ok_and(|t| {
            t.elements()
                .iter()
                .all(|e| matches!(e, Element::Literal(_)))
        }),
        // `-1` parses as a negation (`ports.dns = -1` disables DNS).
        Expression::Operation(op) => matches!(
            &**op,
            Operation::Unary(u) if u.operator == UnaryOperator::Neg
                && matches!(u.expr, Expression::Number(_))
        ),
        _ => false,
    }
}

fn from_hcl(v: hcl::Value) -> Option<Node> {
    use hcl::Value;
    Some(match v {
        Value::Null => return None,
        Value::Bool(b) => Node::Bool(b),
        Value::Number(n) => n.as_i64().map_or(Node::Float, Node::Int),
        Value::String(s) => Node::Str(Zeroizing::new(s)),
        Value::Array(a) => Node::List(a.into_iter().filter_map(from_hcl).collect()),
        Value::Object(o) => Node::Map(
            o.into_iter()
                .filter_map(|(k, v)| Some((k, from_hcl(v)?)))
                .collect(),
        ),
    })
}
