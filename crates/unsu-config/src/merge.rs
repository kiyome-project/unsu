//! Merging sources (config.md §9.4): a scalar takes the later value, lists
//! append, maps merge key by key.

use crate::tree::{Map, Node};

/// Where the later source's list entries go.
#[derive(Clone, Copy)]
pub(crate) enum Lists {
    /// After the earlier ones: files and `-hcl` in load order.
    Append,
    /// Before them: flag lists come first (§9.4, `prec-all`).
    Prepend,
}

/// Merges `later` into `base`.
pub(crate) fn merge(base: &mut Map, later: Map, lists: Lists) {
    for (key, value) in later {
        match (base.get_mut(&key), value) {
            (Some(Node::Map(b)), Node::Map(l)) => merge(b, l, lists),
            (Some(Node::List(b)), Node::List(mut l)) => match lists {
                Lists::Append => b.append(&mut l),
                Lists::Prepend => {
                    l.append(b);
                    *b = l;
                }
            },
            (_, value) => {
                base.insert(key, value);
            }
        }
    }
}
