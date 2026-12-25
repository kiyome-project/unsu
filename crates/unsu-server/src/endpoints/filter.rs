//! `Filter` of the catalog and health reads through `kiyome-bexpr` (`rpc.md` §9.17 s, ruling
//! M4c-Q126).

use std::time::Duration;

use kiyome_bexpr::{Expr, Filter, FilterError, Op, SMALL_REGEX, parse_limited};
use kiyome_rpc::ErrorReply;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use crate::offload::{Kind, offload};

/// rpc.md §9.17 s: the prefix of every refusal.
const EVALUATOR: &str = "Failed to create boolean expression evaluator: ";

/// The longest `Filter` parsed, in bytes (security review S1, ARC-6).
// ruling: M4c-Q141
pub(super) const FILTER_MAX_BYTES: usize = 64 << 10;

/// The most terms of a `Filter` with `matches` or `not matches`, equal ones included: each looks
/// through the whole field of every item (unsu value).
// ruling: M5-Q40
const MATCHES_MAX: usize = 16;

/// How long one evaluation of a filter, over all items of a read, may take (unsu value). The term
/// that runs then still ends: one search over a very long text can run past this, up to 51 s
/// measured for 4 MiB.
// ruling: M5-Q40
const EVALUATION_MAX: Duration = Duration::from_secs(5);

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

/// Selector and operator of every term of `expr`.
fn terms(expr: &Expr) -> Vec<(&[String], Op)> {
    match expr {
        Expr::And(a, b) | Expr::Or(a, b) => {
            let mut out = terms(a);
            out.extend(terms(b));
            out
        }
        Expr::Not(e) => terms(e),
        Expr::Match { selector, op, .. } => vec![(selector, *op)],
    }
}

/// [`parse`], [off the runtime's threads](offload): the regular expressions of one filter can take
/// half a second to compile (ruling M5-Q40).
///
/// # Errors
/// The refusal of rpc.md §9.17 s.
pub(super) async fn compile<T: DeserializeOwned>(
    filter: &str,
) -> Result<Option<Filter>, ErrorReply> {
    let kind = if filter.is_empty() {
        Kind::Short
    } else {
        Kind::Filter
    };
    offload(kind, || parse::<T>(filter)).await
}

/// `filter` for items of type `T`; `None` for `""`. One over [`FILTER_MAX_BYTES`] is refused unread
/// (ruling M4c-Q141); so is one with more than [`MATCHES_MAX`] regular expressions. Every
/// selector's first segment must be a wire key of `T`, checked here so that an empty result
/// refuses it too (ruling M4c-Q126). The definition of a check is refused as well.
fn parse<T: DeserializeOwned>(filter: &str) -> Result<Option<Filter>, ErrorReply> {
    if filter.is_empty() {
        return Ok(None);
    }
    if filter.len() > FILTER_MAX_BYTES {
        // unsu text, ruling M4c-Q141
        return Err(ErrorReply::from(format!(
            "{EVALUATOR}filter is longer than {FILTER_MAX_BYTES} bytes"
        )));
    }
    // http-api.md §9.25: ASCII classes.
    let parsed = parse_limited(filter, SMALL_REGEX).map_err(|e| refusal(&e))?;
    let fields = kiyome_bexpr::fields_of::<T>();
    let terms = terms(parsed.expr());
    let regexes = terms
        .iter()
        .filter(|(_, op)| matches!(op, Op::Matches | Op::NotMatches));
    if regexes.count() > MATCHES_MAX {
        // unsu text
        return Err(ErrorReply::from(format!(
            "{EVALUATOR}filter has more than {MATCHES_MAX} matches or not matches; join their \
             expressions with |"
        )));
    }
    let unknown = terms.into_iter().find_map(|(s, _)| {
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

/// When the evaluation of a filter that begins now has to be over: [`keep`]'s `until` for all
/// items of one run of a read.
pub(super) fn evaluation_ends() -> Instant {
    Instant::now() + EVALUATION_MAX
}

/// Whether `item`, in its `serde_json` form, passes `filter` (all pass without one).
///
/// # Errors
/// A failure to match, as a refusal (ruling M4c-Q126); so is `until`, which one term can outlast.
pub(super) fn keep<T: Serialize>(
    filter: Option<&Filter>,
    until: Instant,
    item: &T,
) -> Result<bool, ErrorReply> {
    let Some(filter) = filter else {
        return Ok(true);
    };
    // unsu text: the wire types always have a JSON form.
    let value =
        serde_json::to_value(item).map_err(|e| ErrorReply::from(format!("{EVALUATOR}{e}")))?;
    // Asked before each term: one item can have a very long text.
    let matched = filter.matches_while(&value, || Instant::now() < until);
    // unsu text, ruling M5-Q40
    matched.map_err(|e| refusal(&e))?.ok_or_else(|| {
        ErrorReply::from(format!(
            "{EVALUATOR}the filter took longer than {EVALUATION_MAX:?} for this list"
        ))
    })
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
            parse::<T>(filter).err().map(|e| e.text)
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
        assert!(parse::<Node>("").unwrap().is_none());
        let e = parse::<Node>("Node == \"a\" or not Nope.X == 1").unwrap_err();
        assert_eq!(
            e.text,
            "Failed to create boolean expression evaluator: Selector \"Nope.X\" is not valid"
        );
        assert!(!e.end_stream);
        let soon = evaluation_ends();
        // ruling: M4c-Q126: later segments are not checked.
        let f = parse::<Node>("Meta.rack == r1").unwrap();
        assert!(!keep(f.as_ref(), soon, &node("a")).unwrap());
        let f = parse::<Node>("Node == a").unwrap();
        assert!(keep(f.as_ref(), soon, &node("a")).unwrap());
        assert!(keep(None, soon, &node("b")).unwrap());
        // A failure while matching gets the prefix too.
        let f = parse::<Node>("Node.Address == 1").unwrap();
        assert!(keep(f.as_ref(), soon, &node("a")).is_ok());
        let f = parse::<Node>("CreateIndex matches \"1\"").unwrap();
        let e = keep(f.as_ref(), soon, &node("a")).unwrap_err();
        assert!(e.text.starts_with(EVALUATOR), "{}", e.text);
    }

    // req: CAT-003, ARC-6
    #[test]
    fn a_filter_has_few_regular_expressions() {
        // ruling: M5-Q40: equal ones, both operators and what `not` holds count.
        let of = |n: usize| {
            let terms = ["Node matches a", "Node not matches a", "not Node matches b"];
            let terms: Vec<_> = terms.into_iter().cycle().take(n).collect();
            parse::<Node>(&format!("Node == a and ({})", terms.join(" or ")))
        };
        assert!(of(16).is_ok());
        let e = of(17).unwrap_err().text;
        assert_eq!(
            e,
            "Failed to create boolean expression evaluator: filter has more than 16 matches or \
             not matches; join their expressions with |"
        );
    }

    // req: CAT-003, ARC-6
    #[tokio::test(start_paused = true)]
    async fn an_evaluation_ends() {
        let f = parse::<Node>("Node == a").unwrap();
        let until = evaluation_ends();
        tokio::time::advance(Duration::from_millis(4_999)).await;
        assert!(keep(f.as_ref(), until, &node("a")).unwrap());
        tokio::time::advance(Duration::from_millis(1)).await;
        let e = keep(f.as_ref(), until, &node("a")).unwrap_err().text;
        assert_eq!(
            e,
            "Failed to create boolean expression evaluator: the filter took longer than 5s for \
             this list"
        );
        // ruling: M5-Q40: the next run has its own time, and no filter needs any.
        assert!(keep(f.as_ref(), evaluation_ends(), &node("a")).unwrap());
        assert!(keep(None, until, &node("a")).unwrap());
    }

    // req: CAT-003, ARC-6
    #[test]
    fn an_evaluation_ends_inside_one_item() {
        // ruling: M5-Q40
        let check = HealthCheck {
            output: "ab".repeat(2 << 20),
            ..HealthCheck::default()
        };
        let slow = |i: usize| format!("Output matches `a[ab]{{9}}[c{i}]`");
        let one = parse::<HealthCheck>(&slow(0)).unwrap();
        let begin = Instant::now();
        assert!(!keep(one.as_ref(), evaluation_ends(), &check).unwrap());
        let one = begin.elapsed();

        let terms: Vec<_> = (0..16).map(slow).collect();
        let all = parse::<HealthCheck>(&terms.join(" or ")).unwrap();
        let begin = Instant::now();
        let e = keep(all.as_ref(), begin + one / 2, &check).unwrap_err();
        assert!(e.text.contains("the filter took longer than"), "{}", e.text);
        // The time, one term, and as much again for a busy machine; all terms take 16.
        assert!(begin.elapsed() < 8 * one, "{:?}, {one:?}", begin.elapsed());
    }

    // req: CAT-003, ARC-3
    #[tokio::test(start_paused = true)]
    async fn a_filter_is_compiled_under_a_permit() {
        // ruling: M5-Q40
        let _held = crate::offload::all_permits().await;
        for (filter, waits) in [("", false), ("Node matches a", true)] {
            let done = tokio::time::timeout(EVALUATION_MAX, compile::<Node>(filter)).await;
            assert_eq!(done.is_err(), waits, "{filter}");
        }
    }
}
