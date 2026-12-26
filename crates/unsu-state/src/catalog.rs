//! The catalog: nodes, services and checks (CAT-001; `http-api.md` §4.3, §4.4).

use std::collections::BTreeMap;
use std::sync::Arc;

use indexmap::{IndexMap, IndexSet};
use unsu_structs::{
    AutopilotConfig, DeregisterRequest, DirEntry, HealthCheck, Node, NodeService, PreparedQuery,
    RegisterRequest, SystemMetadataEntry, Weights,
};

use crate::data::{CHECK_COPIES_MAX, Data, Index, Key, TAG_ITSELF, Write};
use crate::error::StateError;
use crate::table::{IndexKey, Table};
use crate::watch::WatchKey;

/// Primary keys filed under `group` in `index`, in key order.
fn members(index: &Index, group: String) -> impl Iterator<Item = &Key> {
    index
        .range((group.clone(), Key::default())..)
        .take_while(move |(g, _)| *g == group)
        .map(|(_, k)| k)
}

/// Values of a `(node, ID)` map for one node, by ID.
fn of_node<'a, V>(
    map: &'a imbl::OrdMap<Key, V>,
    node: &str,
) -> impl Iterator<Item = &'a V> + use<'a, V>
where
    V: Clone,
{
    let node = node_key(node);
    map.range((node.clone(), String::new())..)
        .take_while(move |((n, _), _)| *n == node)
        .map(|(_, v)| v)
}

/// The check status that invalidates the sessions using the check.
pub(crate) const CRITICAL: &str = "critical";

/// The check that keeps its node's ID while it is not critical (`server.md` §5.6).
const SERF_HEALTH: &str = "serfHealth";

/// Each character of `text` in lower case, alone and as one character: only `İ` has more.
pub(crate) fn lower(text: &str) -> impl Iterator<Item = char> {
    text.chars().map(|c| c.to_lowercase().next().unwrap_or(c))
}

/// The bytes of [`fold`]'s result, which can be more or fewer than those of `text`.
pub(crate) fn fold_len(text: &str) -> usize {
    if text.is_ascii() {
        text.len()
    } else {
        lower(text).map(char::len_utf8).sum()
    }
}

/// `text` as a key that is the same for every spelling of it.
///
/// Consul compares node names, node IDs, service IDs, service names (in lookups) and check IDs
/// character by character in lower case (`server.md` §5.6, NI-M, NI-F, `index-{1,2}.txt`;
/// rulings M4d-Q90, Q111): `É` is `é`, `Σ` is `σ` but not `ς`.
///
/// The table of cases comes with the Rust toolchain. Replicated semantics: servers whose tables
/// differ hold different states, so a toolchain with another Unicode version
/// (`char::UNICODE_VERSION`) needs a migration plan, as a log-format change does (M4c-Q11).
#[must_use]
pub fn fold(text: &str) -> String {
    if text.is_ascii() {
        return text.to_ascii_lowercase();
    }
    // Exactly as long as `restore.rs` counts it.
    let mut key = String::with_capacity(fold_len(text));
    key.extend(lower(text));
    key
}

/// Whether [`fold`] makes one key of `a` and `b`; allocates nothing.
#[must_use]
pub fn folds_equal(a: &str, b: &str) -> bool {
    a == b || lower(a).eq(lower(b))
}

/// The key of the node `name`: names that differ only in case are one node (`server.md` §5.6;
/// ruling M4d-Q90). The lower case is that of each character alone, from the table of the Rust
/// toolchain: a toolchain with another Unicode version changes replicated semantics.
#[must_use]
pub fn node_key(name: &str) -> String {
    fold(name)
}

/// The key of the service or check `id` of `node`.
pub(crate) fn key(node: &str, id: &str) -> Key {
    (node_key(node), fold(id))
}

/// The key of a node's session or coordinate: a session ID and a segment are compared as they are.
pub(crate) fn exact_key(node: &str, rest: &str) -> Key {
    (node_key(node), rest.to_owned())
}

/// Refuses a node ID that is not empty and no UUID (`http-api.md` §9.20). A registration is asked
/// before its proposal: a node that a snapshot brought, or a member whose `id` tag is no UUID, must
/// still turn critical, and no entry of the log is refused for it.
///
/// # Errors
/// [`StateError::BadNodeId`].
// ruling: of several bytes that are no hex digits the first is named, and a control character is not
// shown: neither is recorded.
pub fn check_node_id(id: &str) -> Result<(), StateError> {
    let bad = |text: String| Err(StateError::BadNodeId(text));
    if id.is_empty() {
        return Ok(());
    }
    if id.len() != 36 {
        return bad("uuid string is wrong length".into());
    }
    let dash = |i| matches!(i, 8 | 13 | 18 | 23);
    if id.bytes().enumerate().any(|(i, b)| dash(i) && b != b'-') {
        return bad("uuid is improperly formatted".into());
    }
    let mut digits = id.bytes().enumerate().filter(|(i, _)| !dash(*i));
    let Some((_, b)) = digits.find(|(_, b)| !b.is_ascii_hexdigit()) else {
        return Ok(());
    };
    let c = char::from(b);
    let shown = if c.is_control() {
        String::new()
    } else {
        format!(" '{c}'")
    };
    bad(format!("encoding/hex: invalid byte: U+{b:04X}{shown}"))
}

/// The ID a service is stored under.
// ruling: an empty service ID takes the service name — the simplest reading that gives every
// instance a key; `docs/protocol/` records no registration without an ID.
pub(crate) fn service_id(service: &NodeService) -> &str {
    if service.id.is_empty() {
        &service.service
    } else {
        &service.id
    }
}

/// Refuses a service without a name.
pub(crate) fn service_is_named(service: &NodeService) -> Result<(), StateError> {
    if !service.service.is_empty() {
        Ok(())
    } else if service.id.is_empty() {
        Err(StateError::MissingService)
    } else {
        Err(StateError::MissingServiceName)
    }
}

/// Holds a service's `Meta` to the limits of `http-api.md` §4.3.1; `Err` is the recorded
/// reason. Node fields have none there.
// ruling: M4d-Q78. Which of several bad pairs is named is not recorded: here the first in key
// order, so every server names the same one.
fn check_service_meta(meta: &IndexMap<String, String>) -> Result<(), String> {
    if meta.len() > 64 {
        return Err("Node metadata cannot contain more than 64 key/value pairs".to_owned());
    }
    let mut pairs: Vec<_> = meta.iter().collect();
    pairs.sort_unstable();
    for (k, v) in pairs {
        let known = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
        let why = match k.len() {
            0 => "Key cannot be blank",
            _ if !k.bytes().all(known) => "Key contains invalid characters",
            129.. => "Key is too long (limit: 128 characters)",
            _ if k.starts_with("consul-") => "Key prefix 'consul-' is reserved for internal use",
            // In bytes.
            _ if v.len() > 512 => "Value is too long (limit: 512 characters)",
            _ => continue,
        };
        return Err(format!("Couldn't load metadata pair ('{k}', '{v}'): {why}"));
    }
    Ok(())
}

/// The objects that carry `CreateIndex` and `ModifyIndex`.
pub(crate) trait Indexed: PartialEq {
    fn indexes(&self) -> (u64, u64);
    fn set_indexes(&mut self, create: u64, modify: u64);
}

macro_rules! indexed {
    ($($t:ty),*) => {$(
        impl Indexed for $t {
            fn indexes(&self) -> (u64, u64) {
                (self.create_index, self.modify_index)
            }
            fn set_indexes(&mut self, create: u64, modify: u64) {
                self.create_index = create;
                self.modify_index = modify;
            }
        }
    )*};
}
indexed!(
    Node,
    NodeService,
    HealthCheck,
    DirEntry,
    PreparedQuery,
    SystemMetadataEntry,
    AutopilotConfig
);

/// Sets `new`'s indexes for a write at `index` that replaces `old`. False if
/// `new` equals `old`: an identical write changes nothing and moves no index
/// (`http-api.md` §3.4.2, "the same register sent again moved nothing").
pub(crate) fn stamp<T: Indexed>(new: &mut T, old: Option<&T>, index: u64) -> bool {
    let (create, modify) = old.map_or((index, index), Indexed::indexes);
    new.set_indexes(create, modify);
    if old == Some(&*new) {
        return false;
    }
    new.set_indexes(create, index);
    true
}

impl Data {
    /// The node with this name, in any spelling, as in every read by node ([`node_key`]).
    #[must_use]
    pub fn node(&self, name: &str) -> Option<&Arc<Node>> {
        self.nodes.get(&node_key(name))
    }

    /// The node that holds `id`, in any spelling (`server.md` §5.6); none for an empty one.
    #[must_use]
    pub fn node_by_id(&self, id: &str) -> Option<&Arc<Node>> {
        self.nodes.get(self.nodes_by_id.get(&fold(id))?)
    }

    /// The node other than the one with key `node` that holds the ID with key `id`; none for an
    /// empty `id`.
    pub(crate) fn other_holder(&self, id: &str, node: &str) -> Option<&Arc<Node>> {
        let holder = self.nodes_by_id.get(id).filter(|n| *n != node)?;
        self.nodes.get(holder)
    }

    /// All nodes, by name.
    pub fn nodes(&self) -> impl Iterator<Item = &Arc<Node>> {
        self.nodes.values()
    }

    /// Every service name, in each spelling that instances use (`server.md`
    /// §5.6), with the union of those instances' tags, each once in
    /// first-seen order over the instances by node then ID (as
    /// `catalog.json` step `services` records).
    #[must_use]
    pub fn services(&self) -> BTreeMap<&str, Vec<&str>> {
        // An insertion-ordered set: linear in the tags, however many repeat.
        let mut sets: BTreeMap<&str, IndexSet<&str>> = BTreeMap::new();
        for s in self.services.values() {
            let tags = sets.entry(s.service.as_str()).or_default();
            tags.extend(s.tags.iter().flatten().map(String::as_str));
        }
        sets.into_iter()
            .map(|(name, tags)| (name, tags.into_iter().collect()))
            .collect()
    }

    /// Every service instance with its node, by node then service ID.
    pub fn instances(&self) -> impl Iterator<Item = (&Arc<Node>, &Arc<NodeService>)> {
        self.services
            .iter()
            .filter_map(|(k, s)| Some((self.nodes.get(&k.0)?, s)))
    }

    /// The instances of the service `name`, in any spelling, as in every read
    /// by service name (`server.md` §5.6), each with its node, by node then
    /// service ID.
    pub fn service_nodes<'a>(
        &'a self,
        name: &str,
    ) -> impl Iterator<Item = (&'a Arc<Node>, &'a Arc<NodeService>)> + use<'a> {
        members(&self.services_by_name, fold(name))
            .filter_map(|k| Some((self.nodes.get(&k.0)?, self.services.get(k)?)))
    }

    /// The index a read of the service `name` reports
    /// (`catalog/service/:name`, `health/service/:name`): its
    /// [`IndexKey::Service`] entry, or for a name without instances the
    /// later of [`IndexKey::ServiceKind`] and
    /// [`IndexKey::ServiceLastExtinction`].
    // ruling: this reproduces every service-read rank of `index-tables.json` with named entries
    // alone — row 2 (a bare node add moves `ServiceKind`) and row 17 (a node delete moves neither
    // entry) included; no table index is needed.
    #[must_use]
    pub fn service_index(&self, name: &str) -> u64 {
        self.index_entries
            .get(&IndexKey::service(name))
            .copied()
            .unwrap_or_else(|| {
                self.index_entry(&IndexKey::ServiceKind)
                    .max(self.index_entry(&IndexKey::ServiceLastExtinction))
            })
    }

    /// The services of `node`, by service ID.
    pub fn node_services<'a>(
        &'a self,
        node: &'a str,
    ) -> impl Iterator<Item = &'a Arc<NodeService>> {
        of_node(&self.services, node)
    }

    /// The checks of `node` (its node checks and its services' checks), by
    /// check ID.
    pub fn node_checks<'a>(&'a self, node: &'a str) -> impl Iterator<Item = &'a Arc<HealthCheck>> {
        of_node(&self.checks, node)
    }

    /// The folded IDs of the checks of `node` bound to `service_id` (`""` for its node checks), in
    /// order.
    fn check_ids<'a>(
        &'a self,
        node: &str,
        service_id: &str,
    ) -> impl Iterator<Item = &'a String> + use<'a> {
        let (node, service) = key(node, service_id);
        self.checks_by_service
            .range((node.clone(), service.clone(), String::new())..)
            .take_while(move |(n, s, _)| *n == node && *s == service)
            .map(|(_, _, c)| c)
    }

    /// The checks of one instance (`http-api.md` §4.4): the node checks of `node` and the
    /// checks bound to its service `service_id`, by check ID.
    // Final review A-M2: from the service index, not a scan of all the node's checks.
    pub fn instance_checks<'a>(
        &'a self,
        node: &'a str,
        service_id: &'a str,
    ) -> impl Iterator<Item = &'a Arc<HealthCheck>> + 'a {
        let mut ids: Vec<&String> = self.check_ids(node, "").collect();
        if !service_id.is_empty() {
            ids.extend(self.check_ids(node, service_id));
            ids.sort_unstable();
        }
        ids.into_iter()
            .filter_map(move |c| self.checks.get(&key(node, c)))
    }

    /// The service of `node` with this ID, in any spelling (`server.md` §5.6).
    #[must_use]
    pub fn node_service(&self, node: &str, id: &str) -> Option<&Arc<NodeService>> {
        self.services.get(&key(node, id))
    }

    /// The check of `node` with this ID, in any spelling (`server.md` §5.6).
    pub(crate) fn node_check(&self, node: &str, id: &str) -> Option<&Arc<HealthCheck>> {
        self.checks.get(&key(node, id))
    }

    /// The service of `node` that a check written with the `ServiceID` `id` is bound to: only its
    /// stored spelling names it, the one exception of `server.md` §5.6.
    // ruling: M4d-Q111: so it is over `Txn` (recorded for `/v1/catalog/register` alone), and for a
    // check sent with a service in another spelling than the check's `ServiceID`.
    #[must_use]
    pub fn service_of_check(&self, node: &str, id: &str) -> Option<&Arc<NodeService>> {
        self.node_service(node, id).filter(|s| s.id == id)
    }

    /// The checks of the instances of the service `name`, by node, service
    /// ID, then check ID. Node checks are not included.
    pub fn service_checks<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Iterator<Item = &'a Arc<HealthCheck>> + 'a {
        members(&self.services_by_name, fold(name)).flat_map(move |(node, sid)| {
            self.check_ids(node, sid)
                .filter_map(move |c| self.checks.get(&key(node, c)))
        })
    }

    /// The checks with `status`, by node then check ID; `any` is every check
    /// (`http-api.md` §4.4).
    pub fn checks_in_state<'a>(
        &'a self,
        status: &'a str,
    ) -> Box<dyn Iterator<Item = &'a Arc<HealthCheck>> + 'a> {
        if status == "any" {
            return Box::new(self.checks.values());
        }
        Box::new(
            members(&self.checks_by_status, status.to_owned()).filter_map(|k| self.checks.get(k)),
        )
    }
}

impl Write<'_> {
    /// Applies a `Catalog.Register` (`http-api.md` §4.3, `rpc.md` §5.1): the
    /// node, then `Service`, then `Check` and `Checks`. All or nothing: on an
    /// error the caller must drop the `Write`, which may hold the node.
    ///
    /// The node is replaced by the request's node fields (a field the
    /// request leaves out is cleared), unless `SkipNodeUpdate` is set and
    /// the node exists.
    ///
    /// # Errors
    /// [`StateError::MissingNode`], [`StateError::MissingAddress`],
    /// [`StateError::MissingService`], [`StateError::MissingServiceName`],
    /// [`StateError::InsertingNode`] for a refused `ID` ([`ensure_node`](Self::ensure_node)),
    /// [`StateError::InsertingService`] for a service `Meta` over its limits,
    /// [`StateError::CheckCopiesTooLarge`] ([`ensure_check`](Self::ensure_check)), or
    /// [`StateError::UnknownServiceForCheck`] for a check whose `ServiceID`
    /// is neither the request's service nor one on the node, as each is spelled: a request whose
    /// service is `WEB` and whose check names the stored `web` is refused too, since the service
    /// is `WEB` by the time the check is written.
    pub fn ensure_registration(&mut self, req: &RegisterRequest) -> Result<(), StateError> {
        if req.node.is_empty() {
            return Err(StateError::MissingNode);
        }
        if req.address.is_empty() && !req.skip_node_update {
            return Err(StateError::MissingAddress);
        }
        let service = req.service.as_deref();
        service.map_or(Ok(()), service_is_named)?;
        let checks: Vec<&HealthCheck> = req
            .check
            .as_deref()
            .into_iter()
            .chain(req.checks.iter().flatten())
            .collect();
        for c in &checks {
            let sid = c.service_id.as_str();
            if !sid.is_empty()
                && service.map(service_id) != Some(sid)
                && self.data().service_of_check(&req.node, sid).is_none()
            {
                return Err(StateError::UnknownServiceForCheck {
                    service: sid.to_owned(),
                    check: c.check_id.clone(),
                });
            }
        }

        // ruling: SkipNodeUpdate for a node that does not exist yet still creates it — the
        // services and checks need their node; no recording covers the case.
        if !req.skip_node_update || self.data().node(&req.node).is_none() {
            self.ensure_node(Node {
                id: req.id.clone(),
                node: req.node.clone(),
                address: req.address.clone(),
                datacenter: req.datacenter.clone(),
                tagged_addresses: req.tagged_addresses.clone(),
                meta: req.node_meta.clone(),
                locality: req.locality.clone(),
                peer_name: req.peer_name.clone(),
                ..Node::default()
            })
            .map_err(|e| StateError::InsertingNode(Box::new(e)))?;
        }
        if let Some(s) = service {
            self.ensure_service(&req.node, s.clone())
                .map_err(|e| StateError::InsertingService(Box::new(e)))?;
        }
        for c in checks {
            // A check belongs to the request's node, and keeps its own spelling of it (http-api.md
            // §9.24). `Catalog.Register` refuses another one before the proposal (ruling M5-Q54).
            let node = if folds_equal(&c.node, &req.node) {
                c.node.clone()
            } else {
                req.node.clone()
            };
            self.ensure_check(HealthCheck { node, ..c.clone() })?;
        }
        Ok(())
    }

    /// Applies a `Catalog.Deregister` (`http-api.md` §4.3): `ServiceID`
    /// removes that service and its checks, `CheckID` that check, and
    /// neither the node with everything on it. Removing what does not exist
    /// is no error.
    ///
    /// # Errors
    /// [`StateError::MissingNode`].
    // ruling: a request with both ServiceID and CheckID removes both — the recordings send one.
    pub fn deregister(&mut self, req: &DeregisterRequest) -> Result<(), StateError> {
        if req.node.is_empty() {
            return Err(StateError::MissingNode);
        }
        if req.service_id.is_empty() && req.check_id.is_empty() {
            self.delete_node(&req.node);
        }
        if !req.service_id.is_empty() {
            self.delete_service(&req.node, &req.service_id);
        }
        if !req.check_id.is_empty() {
            self.delete_check(&req.node, &req.check_id);
        }
        Ok(())
    }

    /// Writes `node` whole, keeping its `CreateIndex` if it exists. An
    /// identical node is not written.
    ///
    /// If another node holds its `ID`, this is a rename (`server.md` §5.6): that node is removed
    /// as by [`delete_node`](Self::delete_node), and the name takes its `CreateIndex`. A name
    /// that exists keeps what is on it, whatever its new `ID`, and takes the new spelling; its
    /// checks, sessions and coordinates keep theirs.
    ///
    /// # Errors
    /// [`StateError::MissingNode`] for a node without a name. [`StateError::NodeIdTaken`] while
    /// the `serfHealth` check stored under the name is not critical, for a rename onto that name,
    /// or for an `ID` other than the stored one, both not empty. Nothing is written then.
    pub fn ensure_node(&mut self, mut node: Node) -> Result<(), StateError> {
        if node.node.is_empty() {
            return Err(StateError::MissingNode);
        }
        let (k, id) = (node_key(&node.node), fold(&node.id));
        let old = self.data().nodes.get(&k).cloned();
        let renamed = self.data().other_holder(&id, &k).cloned();
        // server.md §5.6: the `serfHealth` stored under the request's name keeps it from a node
        // renamed onto it, whether it has an ID or not ("Further renames", NI-M), and else its ID
        // from another one; an ID in another case is the same (`index-{1,2}.txt`). `Txn` and a node
        // that a registration with `SkipNodeUpdate` creates (NI-M) follow the same rules.
        // ruling: M4d-Q111: a `serfHealth` in any spelling counts.
        if let Some(old) = &old
            && (renamed.is_some()
                || !(id.is_empty() || old.id.is_empty() || folds_equal(&old.id, &node.id)))
            && self
                .data()
                .checks
                .get(&key(&node.node, SERF_HEALTH))
                .is_some_and(|c| c.status != CRITICAL)
        {
            return Err(StateError::NodeIdTaken {
                name: node.node.into(),
                new_id: node.id.into(),
                new_address: renamed.map(|_| node.address),
                old_id: old.id.as_str().into(),
                stored_name: old.node.clone(),
                address: old.address.as_str().into(),
            });
        }
        if let Some(renamed) = &renamed {
            self.delete_node(&renamed.node);
        }
        // server.md §5.6 (`index-{1,2}.txt`): the `CreateIndex` is that of the renamed node, also
        // when the name was taken.
        if !stamp(&mut node, renamed.or(old).as_deref(), self.index()) {
            return Ok(());
        }
        self.touch(Table::Nodes, &[WatchKey::node(&node.node)]);
        // ruling: a node update moves the entries of the services on it — the Phase 1 snapshot has
        // `peer.~:service.web` at 22 and `.consul` at 54, the ModifyIndex of a node hosting them
        // and of no instance.
        self.move_node_services(&node.node);
        self.set_entry(IndexKey::Node(k.clone()));
        self.set_entry(IndexKey::ServiceKind);
        self.data_mut().put_node(k, id, Arc::new(node));
        Ok(())
    }

    /// Writes `service` on `node` under its ID (the service name if the ID
    /// is empty), with `Weights` {1, 1} if it has none, replacing the
    /// service with that ID in any spelling (`server.md` §5.6). An identical
    /// service is not written.
    ///
    /// # Errors
    /// [`StateError::MissingService`], [`StateError::MissingServiceName`],
    /// [`StateError::MissingNodeRegistration`] if `node` does not exist, or
    /// [`StateError::InvalidServiceMeta`] for a `Meta` over its limits.
    pub fn ensure_service(
        &mut self,
        node: &str,
        mut service: NodeService,
    ) -> Result<(), StateError> {
        service_is_named(&service)?;
        if self.data().node(node).is_none() {
            return Err(StateError::MissingNodeRegistration);
        }
        if service.id.is_empty() {
            service.id.clone_from(&service.service);
        }
        if let Some(Err(reason)) = service.meta.as_ref().map(check_service_meta) {
            return Err(StateError::InvalidServiceMeta {
                node: node.to_owned(),
                service: service.id,
                reason,
            });
        }
        // ruling: M4c-Q142: stored with {Passing 1, Warning 1} when the write has none
        // (`fixtures/api/recorded/catalog.json` step `service-web`).
        service.weights.get_or_insert_with(|| {
            Box::new(Weights {
                passing: 1,
                warning: 1,
            })
        });
        let k = key(node, &service.id);
        let old = self.data().services.get(&k).cloned();
        if !stamp(&mut service, old.as_deref(), self.index()) {
            return Ok(());
        }
        let name = service.service.clone();
        let new_name = self.data().service_nodes(&name).next().is_none();
        let mut keys = vec![WatchKey::service_name(&name), WatchKey::node_services(node)];
        if let Some(old) = &old {
            keys.push(WatchKey::service_name(&old.service));
            if old.service != name {
                // Its checks now belong to the new name's readers.
                keys.push(WatchKey::service_checks(&old.service));
                keys.push(WatchKey::service_checks(&name));
            }
        }
        self.data_mut().put_service(k, Arc::new(service));
        self.touch(Table::Services, &keys);
        if let Some(old) = old {
            self.move_service_entry(&old.service);
        }
        self.move_service_entry(&name);
        if new_name {
            self.set_entry(IndexKey::KindServiceNames);
        }
        self.set_entry(IndexKey::Node(node_key(node)));
        self.set_entry(IndexKey::ServiceKind);
        Ok(())
    }

    /// Writes `check` on its node, bound to the node's service `ServiceID`
    /// if that is set: the check takes the service's name and tags. An
    /// identical check is not written. A check written as critical
    /// invalidates the sessions using it.
    ///
    /// # Errors
    /// [`StateError::MissingNodeRegistration`] if the node does not exist,
    /// [`StateError::UnknownServiceForCheck`] if the service does not, or
    /// [`StateError::CheckCopiesTooLarge`] for this check and every bound one after it in the same
    /// `Write`, once the names and tags its checks take come to more than 64 MiB.
    ///
    /// Within a transaction a check's service binding is validated against
    /// the state before the transaction (`http-api.md` §4.7: `unknown
    /// service ID "svc1"` for a service set earlier in the same one).
    // ruling: a check keeps the ServiceName and ServiceTags it was written with when its service
    // later changes — no recording shows a bound check after a service update.
    pub fn ensure_check(&mut self, mut check: HealthCheck) -> Result<(), StateError> {
        if self.data().node(&check.node).is_none() {
            return Err(StateError::MissingNodeRegistration);
        }
        if !check.service_id.is_empty() {
            let Some(service) = self.data().service_of_check(&check.node, &check.service_id) else {
                return Err(StateError::UnknownServiceForCheck {
                    service: check.service_id,
                    check: check.check_id,
                });
            };
            let service = Arc::clone(service);
            // Before the copy, and also for a check that then turns out to be identical.
            self.check_copies = service
                .tags
                .iter()
                .flatten()
                .fold(service.service.len(), |sum, tag| {
                    sum.saturating_add(tag.len()).saturating_add(TAG_ITSELF)
                })
                .saturating_add(self.check_copies);
            if self.check_copies > CHECK_COPIES_MAX {
                return Err(StateError::CheckCopiesTooLarge);
            }
            check.service_name.clone_from(&service.service);
            check.service_tags.clone_from(&service.tags);
        }
        let k = key(&check.node, &check.check_id);
        let old = self.data().checks.get(&k).cloned();
        if !stamp(&mut check, old.as_deref(), self.index()) {
            return Ok(());
        }
        let mut keys = vec![WatchKey::node_checks(&check.node)];
        keys.extend(self.service_checks_key(&check));
        if let Some(old) = old {
            keys.extend(self.service_checks_key(&old));
            self.move_check_entries(&old);
        }
        self.move_check_entries(&check);
        let critical = check.status == CRITICAL;
        let (node, id) = (check.node.clone(), check.check_id.clone());
        self.data_mut().put_check(k, Arc::new(check));
        self.touch(Table::Checks, &keys);
        if critical {
            self.invalidate_check_sessions(&node, &id);
        }
        Ok(())
    }

    /// Removes the node `name` with its services and checks, and
    /// invalidates its sessions.
    pub fn delete_node(&mut self, name: &str) {
        let Some(node) = self.data().node(name).cloned() else {
            return;
        };
        let services: Vec<String> = self
            .data()
            .node_services(name)
            .map(|s| s.id.clone())
            .collect();
        for id in services {
            self.delete_service(name, &id);
        }
        let checks: Vec<String> = self
            .data()
            .node_checks(name)
            .map(|c| c.check_id.clone())
            .collect();
        for id in checks {
            self.delete_check(name, &id);
        }
        let sessions: Vec<String> = self
            .data()
            .node_sessions(name)
            .map(|s| s.id.clone())
            .collect();
        for id in sessions {
            self.invalidate_session(&id);
        }
        self.delete_coordinates(name);
        let k = node_key(name);
        let data = self.data_mut();
        data.nodes.remove(&k);
        data.nodes_by_id.remove(&fold(&node.id));
        data.index_entries.remove(&IndexKey::Node(k));
        self.touch(Table::Nodes, &[WatchKey::node(name)]);
    }

    /// Removes the service `id` of `node` with its checks.
    // ruling: a service delete moves the checks table even when the service had no check — run DR
    // (`http-api.md` §3.4.2) saw `health/state/any` move on such a delete.
    pub fn delete_service(&mut self, node: &str, id: &str) {
        let k = key(node, id);
        let Some(old) = self.data().services.get(&k).cloned() else {
            return;
        };
        // Its checks first, while they still find the service.
        let checks: Vec<String> = self.data().check_ids(node, id).cloned().collect();
        for c in checks {
            self.delete_check(node, &c);
        }
        let data = self.data_mut();
        data.services.remove(&k);
        data.services_by_name.remove(&(fold(&old.service), k));
        self.touch(
            Table::Services,
            &[
                WatchKey::service_name(&old.service),
                WatchKey::node_services(node),
            ],
        );
        self.touch(Table::Checks, &[]);
        self.move_service_entry(&old.service);
        self.set_entry(IndexKey::Node(node_key(node)));
        self.set_entry(IndexKey::ServiceKind);
    }

    /// Removes the check `id` of `node` and invalidates the sessions using
    /// it.
    pub fn delete_check(&mut self, node: &str, id: &str) {
        let Some(old) = self.data_mut().checks.remove(&key(node, id)) else {
            return;
        };
        self.data_mut().unindex_check(&old);
        self.move_check_entries(&old);
        let mut keys = vec![WatchKey::node_checks(node)];
        keys.extend(self.service_checks_key(&old));
        self.touch(Table::Checks, &keys);
        self.invalidate_check_sessions(node, id);
    }

    /// The `ServiceChecks` key a bound check's change touches: its service's
    /// name as it is now, or, if the service is gone, the name the check was
    /// written with. None for a node check.
    fn service_checks_key(&self, check: &HealthCheck) -> Option<WatchKey> {
        if check.service_id.is_empty() {
            return None;
        }
        let name = self
            .data()
            .node_service(&check.node, &check.service_id)
            .map_or(&check.service_name, |s| &s.service);
        Some(WatchKey::service_checks(name))
    }

    /// Moves the entry of the service `name`, or, if it has no instance
    /// left in any spelling, removes it and moves
    /// [`IndexKey::ServiceLastExtinction`].
    // ruling: M4d-Q111: a spelling beside another is no new name, and its end no extinction.
    fn move_service_entry(&mut self, name: &str) {
        let entry = IndexKey::service(name);
        if self.data().service_nodes(name).next().is_some() {
            self.set_entry(entry);
        } else {
            self.data_mut().index_entries.remove(&entry);
            self.set_entry(IndexKey::ServiceLastExtinction);
            self.set_entry(IndexKey::KindServiceNames);
        }
    }

    /// Moves the entries a check write or delete moves: its node's, and its
    /// service's or, for a node check, those of every service on its node
    /// (`health/service/:name` carries node checks, `http-api.md` §3.4.2).
    fn move_check_entries(&mut self, check: &HealthCheck) {
        if check.service_id.is_empty() {
            self.move_node_services(&check.node);
        } else {
            // The service as it is now: a check's ServiceName can be stale, and a service being
            // deleted moves its own entry.
            let service = self.data().node_service(&check.node, &check.service_id);
            if let Some(entry) = service.map(|s| IndexKey::service(&s.service)) {
                self.set_entry(entry);
            }
        }
        self.set_entry(IndexKey::Node(node_key(&check.node)));
    }

    /// Moves the entries of the services on `node`, once in this `Write`: a service that comes to
    /// the node later moves its own ([`ensure_service`](Self::ensure_service)), and no entry goes
    /// back.
    fn move_node_services(&mut self, node: &str) {
        if !self.moved_nodes.insert(node_key(node)) {
            return;
        }
        let services = self.data().node_services(node);
        let entries: Vec<IndexKey> = services.map(|s| IndexKey::service(&s.service)).collect();
        for entry in entries {
            self.set_entry(entry);
        }
    }
}

/// Storing objects with their secondary indexes, for writes and restores
/// alike.
impl Data {
    /// Stores `node` under its [`node_key`] `k`, replacing the one there. `id` is its [`fold`]ed
    /// ID, which no other node may hold.
    // Its copies are counted in `restore::node_copy_bytes`, those of `put_service` in
    // `restore::service_copy_bytes`, those of `put_check` in `restore::check_copy_bytes`;
    // `unsu-fsm`'s `tests/copy_bytes.rs` compares them. The counts are replicated semantics:
    // another copy here needs a migration plan before they change.
    pub(crate) fn put_node(&mut self, k: String, id: String, node: Arc<Node>) {
        // The same ID is overwritten below, without a copy that `node_copy_bytes` does not count.
        if let Some(old) = self.nodes.get(&k).filter(|n| !folds_equal(&n.id, &id)) {
            self.nodes_by_id.remove(&fold(&old.id));
        }
        if !id.is_empty() {
            self.nodes_by_id.insert(id, k.clone());
        }
        self.nodes.insert(k, node);
    }

    /// Stores `service` under its [`key`] `k`, replacing the one there.
    pub(crate) fn put_service(&mut self, k: Key, service: Arc<NodeService>) {
        let name = fold(&service.service);
        // As in `put_node`: an index entry that stays is overwritten.
        if let Some(old) = self.services.insert(k.clone(), service)
            && !folds_equal(&old.service, &name)
        {
            self.services_by_name
                .remove(&(fold(&old.service), k.clone()));
        }
        self.services_by_name.insert((name, k));
    }

    /// Stores `check` under its [`key`] `k`, replacing the one there.
    pub(crate) fn put_check(&mut self, k: Key, check: Arc<HealthCheck>) {
        let status = check.status.clone();
        let by_service = (k.0.clone(), fold(&check.service_id), k.1.clone());
        // As in `put_node`: an index entry that stays is overwritten.
        if let Some(old) = self.checks.insert(k.clone(), check) {
            if !folds_equal(&old.service_id, &by_service.1) {
                self.checks_by_service
                    .remove(&(k.0.clone(), fold(&old.service_id), k.1.clone()));
            }
            if old.status != status {
                self.checks_by_status
                    .remove(&(old.status.clone(), k.clone()));
            }
        }
        self.checks_by_status.insert((status, k));
        self.checks_by_service.insert(by_service);
    }

    /// Removes `check` from the check indexes.
    pub(crate) fn unindex_check(&mut self, check: &HealthCheck) {
        let k = key(&check.node, &check.check_id);
        self.checks_by_service
            .remove(&(k.0.clone(), fold(&check.service_id), k.1.clone()));
        self.checks_by_status.remove(&(check.status.clone(), k));
    }
}

#[cfg(test)]
mod tests {
    use kiyome_state::WatchSet;
    use unsu_structs::{HealthCheck, NodeService, RegisterRequest};

    use crate::data::{Store, write};
    use crate::error::StateError;
    use crate::table::IndexKey;
    use crate::watch::WatchKey;

    fn register(store: &mut Store, index: u64, req: &RegisterRequest) -> Result<(), StateError> {
        let mut w = write(store, index).unwrap();
        w.ensure_registration(req)?;
        w.commit();
        Ok(())
    }

    fn check(id: &str, service: &str) -> HealthCheck {
        HealthCheck {
            check_id: id.into(),
            service_id: service.into(),
            status: "passing".into(),
            ..HealthCheck::default()
        }
    }

    fn service(name: &str) -> Box<NodeService> {
        Box::new(NodeService {
            service: name.into(),
            ..NodeService::default()
        })
    }

    // req: CAT-001
    #[test]
    fn instance_checks_are_node_and_service_checks() {
        let mut store = Store::new();
        let n1 = |index: u64, svc: &str, c: HealthCheck| {
            (
                index,
                RegisterRequest {
                    node: "n1".into(),
                    address: "192.0.2.1".into(),
                    service: Some(service(svc)),
                    check: Some(Box::new(c)),
                    ..RegisterRequest::default()
                },
            )
        };
        for (index, req) in [
            n1(1, "web", check("c-web", "web")),
            n1(2, "db", check("c-db", "db")),
            n1(3, "web", check("n1", "")),
        ] {
            register(&mut store, index, &req).unwrap();
        }
        let snap = store.reader().snapshot();
        let ids: Vec<&str> = snap
            .instance_checks("n1", "web")
            .map(|c| c.check_id.as_str())
            .collect();
        // http-api.md §4.4: the service's checks and the node's, here by check ID.
        assert_eq!(ids, ["c-web", "n1"]);
        assert_eq!(
            snap.services().into_keys().collect::<Vec<_>>(),
            ["db", "web"]
        );
    }

    // M5-Q65.
    // req: ARC-6, CAT-001
    #[test]
    fn node_checks_of_a_large_node_apply_fast() {
        let names: Vec<String> = (0..10_000).map(|i| format!("svc-{i}")).collect();
        let request = |checks: std::ops::Range<usize>| RegisterRequest {
            node: "n1".into(),
            address: "192.0.2.1".into(),
            checks: Some(checks.map(|i| check(&format!("c{i}"), "")).collect()),
            ..RegisterRequest::default()
        };
        let mut store = Store::new();
        let mut w = write(&mut store, 1).unwrap();
        w.ensure_registration(&request(0..0)).unwrap();
        for name in &names {
            w.ensure_service("n1", *service(name)).unwrap();
        }
        w.commit();

        let mut w = write(&mut store, 2).unwrap();
        w.ensure_registration(&request(0..1)).unwrap();
        for name in &names {
            let entry = IndexKey::service(name);
            assert_eq!(w.data_mut().index_entries.insert(entry, 0), Some(2));
        }
        // An entry that is set again is no longer 0.
        w.ensure_registration(&request(1..2_000)).unwrap();
        w.delete_check("n1", "c0");
        assert!(names.iter().all(|name| w.data().service_index(name) == 0));
        drop(w);

        register(&mut store, 2, &request(0..2_000)).unwrap();
        let snap = store.snapshot();
        assert_eq!(snap.node_checks("n1").count(), 2_000);
        for name in &names {
            assert_eq!(snap.service_index(name), 2, "{name}");
            // What a read of the service watches (`watch.rs`).
            let mut set = WatchSet::new();
            set.key(&WatchKey::service_name(name));
            set.key(&WatchKey::service_checks(name));
            set.key(&WatchKey::node("n1"));
            set.key(&WatchKey::node_checks("n1"));
            assert!(set.changed_after(&snap, 1), "{name}");
        }
    }
}
