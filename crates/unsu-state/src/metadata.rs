//! System metadata: key and value entries (`snapshot.md` §5, type 31).

use std::sync::Arc;

use unsu_structs::{SystemMetadataEntry, SystemMetadataRequest};

use crate::catalog::stamp;
use crate::data::{Data, Write};
use crate::error::StateError;
use crate::table::Table;

impl Data {
    /// The entry with this key.
    #[must_use]
    pub fn system_metadata(&self, key: &str) -> Option<&Arc<SystemMetadataEntry>> {
        self.metadata.get(key)
    }

    /// All entries, by key.
    pub fn system_metadata_entries(&self) -> impl Iterator<Item = &Arc<SystemMetadataEntry>> {
        self.metadata.values()
    }
}

impl Write<'_> {
    /// Applies a `SystemMetadata` entry: `upsert` stores `Entry` under its
    /// key (keeping `CreateIndex`), `delete` removes the key (nothing
    /// happens if it is absent). A write that changes nothing moves no
    /// index.
    ///
    /// # Errors
    /// [`StateError::MissingMetadataKey`] without an entry or with an empty
    /// key, [`StateError::UnknownOperation`] for another `Op`.
    // ruling: the `Op` names are `upsert` (observed in the type-30 record, `snapshot.md` §5, the
    // same wrapper shape) and `delete`; `rpc.md` records no system-metadata call.
    pub fn system_metadata_apply(&mut self, req: &SystemMetadataRequest) -> Result<(), StateError> {
        let upsert = match req.op.as_str() {
            "upsert" => true,
            "delete" => false,
            op => {
                return Err(StateError::UnknownOperation {
                    kind: "system metadata",
                    op: op.to_owned(),
                });
            }
        };
        let entry = req
            .entry
            .as_deref()
            .filter(|e| !e.key.is_empty())
            .ok_or(StateError::MissingMetadataKey)?;
        let old = self.data().metadata.get(&entry.key).cloned();
        if upsert {
            let mut new = entry.clone();
            if stamp(&mut new, old.as_deref(), self.index()) {
                self.data_mut()
                    .metadata
                    .insert(new.key.clone(), Arc::new(new));
                self.touch(Table::SystemMetadata, &[]);
            }
        } else if old.is_some() {
            self.data_mut().metadata.remove(&entry.key);
            self.touch(Table::SystemMetadata, &[]);
        }
        Ok(())
    }
}
