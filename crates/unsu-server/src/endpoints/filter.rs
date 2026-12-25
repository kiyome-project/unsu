//! `Filter` of the catalog and health reads through `kiyome-bexpr` (`rpc.md` §9.17 s, ruling
//! M4c-Q126).

use kiyome_bexpr::{Expr, Filter, FilterError};
use kiyome_rpc::ErrorReply;
use serde::Serialize;
use serde::de::DeserializeOwned;

/// rpc.md §9.17 s: the prefix of every refusal.
const EVALUATOR: &str = "Failed to create boolean expression evaluator: ";

/// The longest `Filter` parsed, in bytes (security review S1, ARC-6).
// ruling: M4c-Q141
pub(super) const FILTER_MAX_BYTES: usize = 64 << 10;

/// A refusal: rpc.md §9.17 s's text for an unknown selector, else kiyome-bexpr's after the
/// prefix (ruling M4c-Q126).
fn refusal(e: &FilterError) -> ErrorReply {
    let text = match e {
        FilterError::UnknownField(selector) => {
            format!("Selector \"{}\" is not valid", selector.join("."))
        }
        e => e.to_string(),
    };
    ErrorReply::from(format!("{EVALUATOR}{text}"))
}

/// Every selector of `expr`.
fn selectors(expr: &Expr) -> Vec<&[String]> {
    match expr {
        Expr::And(a, b) | Expr::Or(a, b) => {
            let mut out = selectors(a);
            out.extend(selectors(b));
            out
        }
        Expr::Not(e) => selectors(e),
        Expr::Match { selector, .. } => vec![selector],
    }
}

/// Parses `filter` for items of type `T`; `None` for `""`. One over [`FILTER_MAX_BYTES`] is
/// refused unread (ruling M4c-Q141). Every selector's first segment must
/// be a wire key of `T`, checked here so that an empty result refuses it too (ruling
/// M4c-Q126). The definition of a check is refused as well.
///
/// # Errors
/// The refusal of rpc.md §9.17 s.
pub(super) fn compile<T: DeserializeOwned>(filter: &str) -> Result<Option<Filter>, ErrorReply> {
    if filter.is_empty() {
        return Ok(None);
    }
    if filter.len() > FILTER_MAX_BYTES {
        // unsu text, ruling M4c-Q141
        return Err(ErrorReply::from(format!(
            "{EVALUATOR}filter is longer than {FILTER_MAX_BYTES} bytes"
        )));
    }
    let parsed = kiyome_bexpr::parse(filter).map_err(|e| refusal(&e))?;
    let fields = kiyome_bexpr::fields_of::<T>();
    let unknown = selectors(parsed.expr()).into_iter().find_map(|s| {
        let path: Vec<&str> = s.iter().map(String::as_str).collect();
        match *path {
            // http-api.md §9.17: whatever follows, the refusal names no more.
            ["Definition", ..] => s.get(..1),
            ["Checks", "Definition", ..] => s.get(..2),
            [first, ..] if fields.contains(&first) => None,
            _ => Some(s),
        }
    });
    if let Some(s) = unknown {
        return Err(refusal(&FilterError::UnknownField(s.to_vec())));
    }
    Ok(Some(parsed))
}

/// Whether `item`, in its `serde_json` form, passes `filter` (all pass without one).
///
/// # Errors
/// A failure to match, as a refusal (ruling M4c-Q126).
pub(super) fn keep<T: Serialize>(filter: Option<&Filter>, item: &T) -> Result<bool, ErrorReply> {
    let Some(filter) = filter else {
        return Ok(true);
    };
    // unsu text: the wire types always have a JSON form.
    let value =
        serde_json::to_value(item).map_err(|e| ErrorReply::from(format!("{EVALUATOR}{e}")))?;
    filter.matches(&value).map_err(|e| refusal(&e))
}

#[cfg(test)]
mod tests {
    use unsu_structs::{CheckServiceNode, HealthCheck, Node};

    use super::*;

    fn node(name: &str) -> Node {
        Node {
            node: name.into(),
            ..Node::default()
        }
    }

    // req: CAT-003
    #[test]
    fn a_definition_cannot_be_filtered_on() {
        fn text<T: DeserializeOwned>(filter: &str) -> Option<String> {
            compile::<T>(filter).err().map(|e| e.text)
        }
        // http-api.md §9.17.
        let refused =
            |selector: &str| Some(format!("{EVALUATOR}Selector \"{selector}\" is not valid"));
        for filter in [
            "Definition.Interval == \"10s\"",
            "Definition.Nope == 1",
            "Definition is empty",
            "Name == c and not Definition.TTL == 1",
        ] {
            assert_eq!(text::<HealthCheck>(filter), refused("Definition"));
        }
        for filter in ["Checks.Definition.HTTP == x", "Checks.Definition is empty"] {
            assert_eq!(
                text::<CheckServiceNode>(filter),
                refused("Checks.Definition")
            );
        }
        // The fields of the check itself.
        assert_eq!(text::<HealthCheck>("Interval == \"10s\""), None);
        assert_eq!(text::<CheckServiceNode>("Checks.Interval == \"10s\""), None);
    }

    // req: CAT-003
    #[test]
    fn selectors_are_checked_against_the_item_type() {
        // rpc.md §9.17 s.
        assert!(compile::<Node>("").unwrap().is_none());
        let e = compile::<Node>("Node == \"a\" or not Nope.X == 1").unwrap_err();
        assert_eq!(
            e.text,
            "Failed to create boolean expression evaluator: Selector \"Nope.X\" is not valid"
        );
        assert!(!e.end_stream);
        // ruling: M4c-Q126: later segments are not checked.
        let f = compile::<Node>("Meta.rack == r1").unwrap();
        assert!(!keep(f.as_ref(), &node("a")).unwrap());
        let f = compile::<Node>("Node == a").unwrap();
        assert!(keep(f.as_ref(), &node("a")).unwrap());
        assert!(keep(None, &node("b")).unwrap());
        // A failure while matching gets the prefix too.
        let f = compile::<Node>("Node.Address == 1").unwrap();
        assert!(keep(f.as_ref(), &node("a")).is_ok());
        let f = compile::<Node>("CreateIndex matches \"1\"").unwrap();
        let e = keep(f.as_ref(), &node("a")).unwrap_err();
        assert!(e.text.starts_with(EVALUATOR), "{}", e.text);
    }
}
