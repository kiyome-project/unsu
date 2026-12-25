//! `Coordinate.Update`, `Coordinate.ListDatacenters`, `Coordinate.ListNodes` and
//! `Coordinate.Node` (`rpc.md` §5.1, §9.17 o; `http-api.md` §7.1; `server.md` §8.1). The reads
//! watch table `Coordinates` and report its index.

use std::sync::Arc;

use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use unsu_fsm::{Applied, IGNORE_UNKNOWN_FLAG, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Snapshot, Table, TableIndexFor as _, folds_equal};
use unsu_structs::go::quote;
use unsu_structs::{
    Coordinate, CoordinateCoordinate, CoordinateUpdateRequest, DCSpecificRequest, DatacenterMap,
    IndexedCoordinates, NodeSpecificRequest, QueryMeta,
};

use super::{Served, WithMeta as _, copied, encode_list, entry, refused, unexpected};
use crate::Server;
use crate::coordinates::{BATCH_SIZE, MAX_UPDATE, lock};

/// The length of every recorded `Vec` (`http-api.md` §7.1); unsu has no local coordinate to
/// compare with until M4d.
// ruling: M4c-Q95
const DIMENSIONS: usize = 8;

/// The coordinates `found` in `s`, `None` when there are none (ruling M4c-Q95), and the
/// `Coordinates` index.
fn listed<'a>(
    s: &Snapshot,
    found: impl Iterator<Item = &'a Arc<Coordinate>>,
) -> (Option<Vec<Arc<Coordinate>>>, u64) {
    let list: Vec<_> = found.cloned().collect();
    (
        (!list.is_empty()).then_some(list),
        s.table_index_for(&[Table::Coordinates]),
    )
}

async fn coordinates_reply(
    method: Method,
    coordinates: Option<Vec<Arc<Coordinate>>>,
    meta: &QueryMeta,
) -> Reply {
    encode_list(method, coordinates, copied, |coordinates| {
        let reply = IndexedCoordinates {
            coordinates,
            ..IndexedCoordinates::default()
        };
        reply.with_meta(meta)
    })
    .await
}

/// The entry of `slice`: `0x80 | 6`, a `CoordinateBatchUpdate` older servers skip
/// (`snapshot.md` §5.1), then the msgpack `Coordinates` of the slice (`server.md` §8.1).
pub(crate) fn batch_entry(slice: &[Coordinate]) -> Result<Vec<u8>, ErrorReply> {
    let mut entry = entry(MessageType::CoordinateBatchUpdate, &slice)?;
    if let Some(kind) = entry.first_mut() {
        *kind |= IGNORE_UNKNOWN_FLAG;
    }
    Ok(entry)
}

/// `updates` in order, in slices of at most [`BATCH_SIZE`], each ended before its entry would
/// pass `max` bytes (ruling M4d-Q65); an update alone past `max` is a slice of its own.
pub(crate) fn batch_slices(updates: &[Coordinate], max: usize) -> Vec<&[Coordinate]> {
    // The type byte and an array header of at most 5 bytes, then each coordinate's encoding.
    const OVERHEAD: usize = 6;
    let size = |c: &Coordinate| encoded_len(c).unwrap_or(usize::MAX);
    let mut slices = Vec::new();
    let mut rest = updates;
    // Each pass takes at least one update.
    while !rest.is_empty() {
        let mut bytes = OVERHEAD;
        let n = (rest.iter().take(BATCH_SIZE).enumerate())
            .take_while(|(i, c)| {
                bytes = bytes.saturating_add(size(c));
                *i == 0 || bytes <= max
            })
            .count();
        let (slice, tail) = rest.split_at(n);
        slices.push(slice);
        rest = tail;
    }
    slices
}

/// The msgpack length of `c`.
fn encoded_len(c: &Coordinate) -> Result<usize, ErrorReply> {
    let bytes = kiyome_codec::to_vec_with(c, kiyome_codec::Options::consul())
        .map_err(|e| ErrorReply::from(e.to_string()))?;
    Ok(bytes.len())
}

impl Server {
    /// Checks the coordinate and, when its node is in the catalog, buffers it for the leader's
    /// next flush, answering `{}` at once (`server.md` §8.1; ruling M4d-Q51). While the batch
    /// loop is not active it proposes a batch of one instead, answering after the commit
    /// (ruling M4d-Q67). An unregistered node's update is dropped, as the apply would store
    /// nothing (`rpc.md` §9.12).
    pub(super) async fn coordinate_update(&self, r: &CoordinateUpdateRequest) -> Served {
        // ruling: M4c-Q95, in its order.
        let Some(coord) = &r.coord else {
            // ruling: M5-Q24, Q54
            return Err(ErrorReply::from("invalid coordinate".to_owned()).into());
        };
        if coord.vec.as_ref().map_or(0, Vec::len) != DIMENSIONS {
            // http-api.md §7.1
            return Err(ErrorReply::from("incompatible coordinate".to_owned()).into());
        }
        let mut numbers =
            (coord.vec.iter().flatten()).chain([&coord.error, &coord.adjustment, &coord.height]);
        if !numbers.all(|n| n.is_finite()) {
            // server.md §8.1
            return Err(ErrorReply::from("invalid coordinate".to_owned()).into());
        }
        // ruling: M4c-Q122: network segments are Enterprise.
        if !r.segment.is_empty() {
            // unsu text
            return Err(ErrorReply::from(format!(
                "network segment {} is not supported: Segment must be empty",
                quote(&r.segment)
            ))
            .into());
        }
        let update = Coordinate {
            coord: Some(coord.clone()),
            node: r.node.clone(),
            ..Coordinate::default()
        };
        // ruling: M4d-Q65
        if encoded_len(&update)? > MAX_UPDATE {
            // unsu text
            return Err(ErrorReply::from(format!(
                "coordinate update is larger than {MAX_UPDATE} bytes"
            ))
            .into());
        }
        if self.reader().snapshot().node(&r.node).is_none() {
            return Ok(EMPTY_MAP.to_vec());
        }
        let Some(update) = lock(&self.0.coordinates).insert(update) else {
            return Ok(EMPTY_MAP.to_vec());
        };
        let committed = self
            .propose(batch_entry(&[update])?)
            .await
            .map_err(|e| refused("", e))?;
        match committed.applied {
            Applied::None => Ok(EMPTY_MAP.to_vec()),
            // ruling: M4c-Q39: bare.
            Applied::Error(text) => Err(ErrorReply::from(text).into()),
            other => Err(unexpected(&other).into()),
        }
    }

    /// One `DatacenterMap`: the local datacenter, `AreaID` `wan`, and its servers in the WAN pool
    /// (http-api.md §7.1); `Coordinates` nil on a server without that pool.
    // ruling: M4c-Q96, but for the coordinates: there was no WAN pool then.
    pub(super) fn coordinate_datacenters(&self) -> Reply {
        let servers = self.0.wan_coordinates.get().map(|servers| servers());
        let servers = servers.unwrap_or_default().into_iter();
        let coordinates: Vec<Coordinate> = servers
            .map(|(node, c)| Coordinate {
                coord: Some(Box::new(CoordinateCoordinate {
                    adjustment: c.adjustment,
                    error: c.error,
                    height: c.height,
                    vec: Some(c.vec),
                })),
                node,
                ..Coordinate::default()
            })
            .collect();
        let map = DatacenterMap {
            area_id: "wan".to_owned(),
            coordinates: Some(coordinates).filter(|c| !c.is_empty()),
            datacenter: self.0.config.datacenter.clone(),
        };
        encode_reply(Method::CoordinateListDatacenters, &[map])
    }

    /// Makes `source` what [`Server::coordinate_datacenters`] lists: node names and coordinates.
    pub(crate) fn wan_coordinates_from(
        &self,
        source: impl Fn() -> Vec<(String, kiyome_gossip::Coordinate)> + Send + Sync + 'static,
    ) {
        let _ = self.0.wan_coordinates.set(Box::new(source));
    }

    /// Every coordinate, by node then segment.
    pub(super) async fn coordinate_list_nodes(&self, r: &DCSpecificRequest) -> Reply {
        let (coordinates, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::Coordinates);
                listed(s, s.coordinates())
            })
            .await;
        coordinates_reply(Method::CoordinateListNodes, coordinates, &meta).await
    }

    /// The coordinates of `Node`, in any spelling (`server.md` §5.6), every segment.
    pub(super) async fn coordinate_node(&self, r: &NodeSpecificRequest) -> Reply {
        let (coordinates, meta) = self
            .read(r.min_query_index, r.max_query_time, false, |s, set| {
                set.table(Table::Coordinates);
                // shortcut: a scan of every coordinate; use a range by node if the table grows
                // large enough for reads to show it.
                listed(s, s.coordinates().filter(|c| folds_equal(&c.node, &r.node)))
            })
            .await;
        coordinates_reply(Method::CoordinateNode, coordinates, &meta).await
    }
}

#[cfg(test)]
mod tests {
    use unsu_structs::CoordinateCoordinate;

    use super::*;
    use crate::raft::MAX_ENTRY;

    fn update(node: String) -> Coordinate {
        Coordinate {
            coord: Some(Box::new(CoordinateCoordinate {
                vec: Some(vec![0.5; DIMENSIONS]),
                error: 1.5,
                ..CoordinateCoordinate::default()
            })),
            node,
            ..Coordinate::default()
        }
    }

    // req: WIRE-004
    #[test]
    fn batch_entries_carry_the_ignore_flag() {
        let one = update("n1".into());
        let entry = batch_entry(std::slice::from_ref(&one)).unwrap();
        // snapshot.md §5.1: `0x80 | 6`.
        assert_eq!(entry[0], 0x86);
        let batch: unsu_structs::Coordinates = kiyome_codec::from_slice(&entry[1..]).unwrap();
        assert_eq!(batch, Some(vec![one]));
        assert_eq!(batch_slices(&[], MAX_ENTRY), Vec::<&[Coordinate]>::new());
    }

    // req: CAT-003, WIRE-004
    #[test]
    fn slices_end_before_the_byte_limit() {
        // ruling: M4d-Q65: 128 updates near the cap, under a limit of 50 000 bytes.
        let updates: Vec<Coordinate> = (0..128)
            .map(|i| update(format!("{i:03}{}", "x".repeat(3900))))
            .collect();
        assert!(
            updates
                .iter()
                .all(|c| encoded_len(c).unwrap() <= MAX_UPDATE)
        );
        let slices = batch_slices(&updates, 50_000);
        assert!(slices.len() > 1, "{} slices", slices.len());
        for slice in &slices {
            assert!(batch_entry(slice).unwrap().len() <= 50_000);
        }
        assert_eq!(slices.concat(), updates);
        // Under the real limit they fit one entry (server.md §8.1: 128 per entry).
        assert_eq!(batch_slices(&updates, MAX_ENTRY).len(), 1);
        // An update alone past the limit is a slice of its own.
        let one = batch_slices(&updates[..3], 100);
        assert_eq!(one.iter().map(|s| s.len()).collect::<Vec<_>>(), [1, 1, 1]);
    }
}
