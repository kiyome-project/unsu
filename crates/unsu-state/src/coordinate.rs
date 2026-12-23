//! Network coordinates: one per node and segment (STS-2; `http-api.md` §7.1).

use std::sync::Arc;

use unsu_structs::Coordinate;

use crate::catalog::{exact_key, node_key};
use crate::data::{Data, Write};
use crate::table::Table;

impl Data {
    /// The coordinate of `node` in `segment` (`""` for the default one).
    #[must_use]
    pub fn coordinate(&self, node: &str, segment: &str) -> Option<&Arc<Coordinate>> {
        self.coordinates.get(&exact_key(node, segment))
    }

    /// All coordinates, by node then segment.
    pub fn coordinates(&self) -> impl Iterator<Item = &Arc<Coordinate>> {
        self.coordinates.values()
    }
}

impl Write<'_> {
    /// Applies a `Coordinate.BatchUpdate` entry: each coordinate replaces
    /// the one of its node and segment (the later one in the batch wins).
    /// The table index moves if any was stored.
    // ruling: an update for a node that is not in the catalog is dropped, not stored for later —
    // `http-api.md` §7.1: accepted (200) but "never shows up". A coordinate without `Coord` is
    // dropped too (the reference crashes on it, §7.1 *open*; unsu stays up). The `Vec` length
    // check ("incompatible coordinate") belongs to the endpoint, before the batch is proposed.
    pub fn coordinate_batch_update(&mut self, batch: &[Coordinate]) {
        let mut stored = false;
        for c in batch {
            if c.coord.is_none() || self.data().node(&c.node).is_none() {
                continue;
            }
            let k = exact_key(&c.node, &c.segment);
            self.data_mut().coordinates.insert(k, Arc::new(c.clone()));
            stored = true;
        }
        if stored {
            self.touch(Table::Coordinates, &[]);
        }
    }

    /// Removes every coordinate of `node` (a node delete); the table index
    /// moves only if there was one (`http-api.md` §3.4.2).
    pub(crate) fn delete_coordinates(&mut self, node: &str) {
        let node = node_key(node);
        let keys: Vec<_> = self
            .data()
            .coordinates
            .range((node.clone(), String::new())..)
            .take_while(|((n, _), _)| *n == node)
            .map(|(k, _)| k.clone())
            .collect();
        if keys.is_empty() {
            return;
        }
        for k in &keys {
            self.data_mut().coordinates.remove(k);
        }
        self.touch(Table::Coordinates, &[]);
    }
}
