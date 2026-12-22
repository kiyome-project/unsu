//! `Coordinate.Update`, `Coordinate.ListDatacenters`, `Coordinate.ListNodes` and
//! `Coordinate.Node` (`rpc.md` §5.1, §9.17 o; `http-api.md` §7.1; `server.md` §8.1). The reads
//! watch table `Coordinates` and report its index.

use kiyome_rpc::{EMPTY_MAP, ErrorReply, Reply};
use unsu_fsm::{Applied, IGNORE_UNKNOWN_FLAG, MessageType};
use unsu_rpc::{Method, encode_reply};
use unsu_state::{Snapshot, Table, TableIndexFor as _};
use unsu_structs::go::quote;
use unsu_structs::{
    Coordinate, CoordinateCoordinate, CoordinateUpdateRequest, DCSpecificRequest, DatacenterMap,
    IndexedCoordinates, NodeSpecificRequest,
};

use super::{Served, WithMeta as _, entry, refused, unexpected};
use crate::Server;

/// The length of every recorded `Vec` (`http-api.md` §7.1); unsu has no local coordinate to
/// compare with until M4d.
// ruling: M4c-Q95
const DIMENSIONS: usize = 8;

/// The coordinates `found` in `s`, `None` when there are none (ruling M4c-Q95), and the
/// `Coordinates` index.
fn listed<'a>(
    s: &Snapshot,
    found: impl Iterator<Item = &'a std::sync::Arc<Coordinate>>,
) -> (Option<Vec<Coordinate>>, u64) {
    let list: Vec<Coordinate> = found.map(|c| (**c).clone()).collect();
    (
        (!list.is_empty()).then_some(list),
        s.table_index_for(&[Table::Coordinates]),
    )
}

/// The entry of one checked update: `0x80 | 6`, a `CoordinateBatchUpdate` older servers skip
/// (`snapshot.md` §5.1), then the msgpack `Coordinates` of one coordinate (`server.md` §8.1).
fn update_entry(
    r: &CoordinateUpdateRequest,
    coord: &CoordinateCoordinate,
) -> Result<Vec<u8>, ErrorReply> {
    let batch = vec![Coordinate {
        coord: Some(Box::new(coord.clone())),
        node: r.node.clone(),
        segment: r.segment.clone(),
        ..Coordinate::default()
    }];
    let mut entry = entry(MessageType::CoordinateBatchUpdate, &Some(batch))?;
    if let Some(kind) = entry.first_mut() {
        *kind |= IGNORE_UNKNOWN_FLAG;
    }
    Ok(entry)
}

impl Server {
    /// Checks the coordinate and proposes it at once as a batch of one (ruling M4c-Q94); the
    /// reply `{}` comes after the commit. An unregistered node's update stores nothing
    /// (`rpc.md` §9.12).
    pub(super) async fn coordinate_update(&self, r: &CoordinateUpdateRequest) -> Served {
        // ruling: M4c-Q95, in its order.
        let Some(coord) = &r.coord else {
            // unsu text
            return Err(ErrorReply::from("missing coordinate".to_owned()).into());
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
        let entry = update_entry(r, coord)?;
        let committed = self.propose(entry).await.map_err(|e| refused("", e))?;
        match committed.applied {
            Applied::None => Ok(EMPTY_MAP.to_vec()),
            // ruling: M4c-Q39: bare.
            Applied::Error(text) => Err(ErrorReply::from(text).into()),
            other => Err(unexpected(&other).into()),
        }
    }

    /// One `DatacenterMap`: the local datacenter, `AreaID` `wan`, `Coordinates` nil.
    // ruling: M4c-Q96
    pub(super) fn coordinate_datacenters(&self) -> Reply {
        let map = DatacenterMap {
            area_id: "wan".to_owned(),
            coordinates: None,
            datacenter: self.0.config.datacenter.clone(),
        };
        encode_reply(Method::CoordinateListDatacenters, &[map])
    }

    /// Every coordinate, by node then segment.
    pub(super) async fn coordinate_list_nodes(&self, r: &DCSpecificRequest) -> Reply {
        let (coordinates, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Coordinates);
                listed(s, s.coordinates())
            })
            .await;
        let reply = IndexedCoordinates {
            coordinates,
            ..IndexedCoordinates::default()
        };
        encode_reply(Method::CoordinateListNodes, &reply.with_meta(&meta))
    }

    /// The coordinates of `Node`, every segment.
    pub(super) async fn coordinate_node(&self, r: &NodeSpecificRequest) -> Reply {
        let (coordinates, meta) = self
            .read(r.min_query_index, r.max_query_time, |s, set| {
                set.table(Table::Coordinates);
                // shortcut: a scan of every coordinate; use a range by node if the table grows
                // large enough for reads to show it.
                listed(s, s.coordinates().filter(|c| c.node == r.node))
            })
            .await;
        let reply = IndexedCoordinates {
            coordinates,
            ..IndexedCoordinates::default()
        };
        encode_reply(Method::CoordinateNode, &reply.with_meta(&meta))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: WIRE-004
    #[test]
    fn update_entry_carries_the_ignore_flag() {
        let coord = CoordinateCoordinate {
            vec: Some(vec![0.5; DIMENSIONS]),
            error: 1.5,
            ..CoordinateCoordinate::default()
        };
        let r = CoordinateUpdateRequest {
            node: "n1".into(),
            ..CoordinateUpdateRequest::default()
        };
        let entry = update_entry(&r, &coord).unwrap();
        // snapshot.md §5.1: `0x80 | 6`.
        assert_eq!(entry[0], 0x86);
        let batch: unsu_structs::Coordinates = kiyome_codec::from_slice(&entry[1..]).unwrap();
        let want = Coordinate {
            coord: Some(Box::new(coord)),
            node: "n1".into(),
            ..Coordinate::default()
        };
        assert_eq!(batch, Some(vec![want]));
    }
}
