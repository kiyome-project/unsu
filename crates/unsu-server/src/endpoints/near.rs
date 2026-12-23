//! `Source.Node` order (`rpc.md` §9.17 u, `http-api.md` §7.7, ruling M4c-Q128).

use std::time::Duration;

use kiyome_gossip::Coordinate;
use unsu_state::Data;

/// The segment-`""` coordinate of `node`, in `kiyome-gossip`'s form.
fn coordinate(data: &Data, node: &str) -> Option<Coordinate> {
    let c = data.coordinate(node, "")?.coord.as_deref()?;
    Some(Coordinate {
        adjustment: c.adjustment,
        error: c.error,
        height: c.height,
        vec: c.vec.clone().unwrap_or_default(),
    })
}

/// Sorts `items` by the distance of their `node` from `source` (`kiyome_gossip::distance`,
/// ARC-8). The sort is stable, and items whose node has no coordinate come last; a `source`
/// without a coordinate leaves `items` alone (ruling M4c-Q128).
pub(super) fn by_distance<T>(
    data: &Data,
    source: &str,
    items: &mut [T],
    node: impl Fn(&T) -> &str,
) {
    let Some(from) = coordinate(data, source) else {
        return;
    };
    let distance = |t: &T| -> Option<Duration> {
        coordinate(data, node(t)).and_then(|c| kiyome_gossip::distance(&from, &c))
    };
    // Stable: ties keep their order; `None` (no coordinate) after every distance.
    items.sort_by_cached_key(|t| {
        let d = distance(t);
        (d.is_none(), d)
    });
}
