//! Which indexes, triggers and foreign keys of a partition are copies of one of a table above
//! it. A binary dump carries that and a restore puts it back; a dump in SQL leaves the copies
//! out, because the statement for the table above makes them again.

use super::{IndexDump, TriggerDump};
use crate::partition_exec::{makes_the_same_index, partition_index_names};
use crate::sql::logical_plan::TriggerFor;
use crate::sql::triggers::{TriggerDefinition, TriggerRegistry};
use crate::sql::ForeignKeyConstraint;
use crate::storage::{partition_catalog as catalog, DdlBatch, PersistedIndexDefinition, StorageEngine};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// The kind of [`super::PartitionRecordsDump`] record that holds a [`PartitionLinksDump`].
pub const LINKS_RECORD: &str = "links";

/// The copies one partition has.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionLinksDump {
    /// The partition.
    pub table: String,
    /// `(index, the index of the table above)`.
    pub indexes: Vec<(String, String)>,
    /// `(trigger, a table above, its trigger)`.
    pub triggers: Vec<(String, String, String)>,
    /// `(foreign key, a table above, its foreign key)`.
    pub foreign_keys: Vec<(String, String, String)>,
}

impl PartitionLinksDump {
    pub(crate) fn from_record(value: &[u8], table: &str) -> Result<Self> {
        let mut links: Self = bincode::deserialize(value).map_err(|e| {
            Error::storage(format!(
                "the links of partition \"{table}\" in the dump do not decode: {e}"
            ))
        })?;
        links.table = table.to_string();
        Ok(links)
    }

    pub(crate) fn to_record(&self) -> Result<(String, Vec<u8>)> {
        let value = bincode::serialize(self)
            .map_err(|e| Error::storage(format!("the links of partition \"{}\": {e}", self.table)))?;
        Ok((LINKS_RECORD.to_string(), value))
    }
}

fn same_columns_in_order(a: &[String], b: &[String]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x.eq_ignore_ascii_case(y))
}

fn same_foreign_key(a: &ForeignKeyConstraint, b: &ForeignKeyConstraint) -> bool {
    a.references_table.eq_ignore_ascii_case(&b.references_table)
        && same_columns_in_order(&a.columns, &b.columns)
        && same_columns_in_order(&a.references_columns, &b.references_columns)
        && a.on_delete == b.on_delete
        && a.on_update == b.on_update
}

/// The objects of a database that links are between, and the links it has.
pub struct LinkEnds<'a> {
    engine: &'a StorageEngine,
    triggers: &'a TriggerRegistry,
    /// By table, sorted by name.
    indexes: HashMap<String, Vec<(String, PersistedIndexDefinition)>>,
    index_links: HashMap<String, String>,
    trigger_links: HashMap<String, Vec<(String, String, String)>>,
}

impl<'a> LinkEnds<'a> {
    pub(crate) fn read(engine: &'a StorageEngine, triggers: &'a TriggerRegistry) -> Result<Self> {
        let mut indexes: HashMap<String, Vec<(String, PersistedIndexDefinition)>> = HashMap::new();
        for (name, definition) in engine.catalog().list_index_definitions()? {
            indexes
                .entry(definition.table_name.clone())
                .or_default()
                .push((name, definition));
        }
        for of in indexes.values_mut() {
            of.sort_by(|a, b| a.0.cmp(&b.0));
        }
        let mut trigger_links: HashMap<String, Vec<(String, String, String)>> = HashMap::new();
        for (table, trigger, above, its) in catalog::all_trigger_parents(engine)? {
            trigger_links.entry(table).or_default().push((trigger, above, its));
        }
        Ok(Self {
            engine,
            triggers,
            indexes,
            index_links: catalog::all_index_parents(engine)?.into_iter().collect(),
            trigger_links,
        })
    }

    fn indexes_of(&self, table: &str) -> &[(String, PersistedIndexDefinition)] {
        self.indexes.get(table).map_or(&[], Vec::as_slice)
    }

    fn index(&self, table: &str, name: &str) -> Option<&PersistedIndexDefinition> {
        self.indexes_of(table).iter().find(|(n, _)| n == name).map(|(_, d)| d)
    }

    fn foreign_keys(&self, table: &str) -> Result<Vec<ForeignKeyConstraint>> {
        Ok(self.engine.catalog().load_table_constraints(table)?.foreign_keys)
    }

    /// The tables `table` is in a partition of, the nearest first.
    fn above(&self, table: &str) -> Result<Vec<String>> {
        let mut above: Vec<String> = Vec::new();
        while let Some(parent) = catalog::parent_of(self.engine, above.last().map_or(table, String::as_str))? {
            if parent == table || above.contains(&parent) {
                break;
            }
            above.push(parent);
        }
        Ok(above)
    }

    fn is_copy_of_trigger(&self, copy: &TriggerDefinition, above: &TriggerDefinition) -> bool {
        copy.for_each == TriggerFor::Row
            && above.for_each == TriggerFor::Row
            && copy.timing == above.timing
            && copy.events == above.events
            && self.triggers.exec_info(&copy.table_name, &copy.name)
                == self.triggers.exec_info(&above.table_name, &above.name)
    }

    /// `links` without those that are not between two objects of this database, one of the
    /// partition and one like it of a table above. A dropped table leaves such links behind.
    pub(crate) fn that_hold(&self, mut links: PartitionLinksDump) -> Result<PartitionLinksDump> {
        let table = links.table.clone();
        let above = self.above(&table)?;
        let Some(parent) = above.first() else {
            return Ok(PartitionLinksDump {
                table,
                ..PartitionLinksDump::default()
            });
        };
        links.indexes.retain(
            |(copy, its)| match (self.index(&table, copy), self.index(parent, its)) {
                (Some(copy), Some(its)) => makes_the_same_index(copy, its),
                _ => false,
            },
        );
        let mut triggers = Vec::new();
        for (copy, of, its) in links.triggers {
            if !above.contains(&of) {
                continue;
            }
            if let (Some(a), Some(b)) = (
                self.triggers.get_trigger(&table, &copy)?,
                self.triggers.get_trigger(&of, &its)?,
            ) {
                if self.is_copy_of_trigger(&a, &b) {
                    triggers.push((copy, of, its));
                }
            }
        }
        links.triggers = triggers;
        if !links.foreign_keys.is_empty() {
            let own = self.foreign_keys(&table)?;
            let mut foreign_keys = Vec::new();
            for (copy, of, its) in links.foreign_keys {
                if !above.contains(&of) {
                    continue;
                }
                let theirs = self.foreign_keys(&of)?;
                let ends = (
                    own.iter().find(|fk| fk.name.eq_ignore_ascii_case(&copy)),
                    theirs.iter().find(|fk| fk.name.eq_ignore_ascii_case(&its)),
                );
                if matches!(ends, (Some(a), Some(b)) if same_foreign_key(a, b)) {
                    foreign_keys.push((copy, of, its));
                }
            }
            links.foreign_keys = foreign_keys;
        }
        Ok(links)
    }

    /// The links stored for the objects of `table`, whether they hold or not.
    fn stored(&self, table: &str) -> Result<PartitionLinksDump> {
        Ok(PartitionLinksDump {
            table: table.to_string(),
            indexes: self
                .indexes_of(table)
                .iter()
                .filter_map(|(name, _)| Some((name.clone(), self.index_links.get(name)?.clone())))
                .collect(),
            triggers: self.trigger_links.get(table).cloned().unwrap_or_default(),
            foreign_keys: catalog::all_fk_parents_for_table(self.engine, table)?,
        })
    }

    /// The links of partition `table`.
    pub(crate) fn of(&self, table: &str) -> Result<PartitionLinksDump> {
        self.that_hold(self.stored(table)?)
    }

    /// The links of partition `table` as its definitions and those of the tables above it
    /// suggest them, for a dump that does not say.
    pub(crate) fn by_definition(&self, table: &str) -> Result<PartitionLinksDump> {
        let mut links = PartitionLinksDump {
            table: table.to_string(),
            ..PartitionLinksDump::default()
        };
        let above = self.above(table)?;
        let Some(parent) = above.first() else {
            return Ok(links);
        };
        let own = self.indexes_of(table);
        // By name first: two indexes of the table above may have one definition.
        let mut unnamed = Vec::new();
        for (its, definition) in self.indexes_of(parent) {
            let name = partition_index_names(table, its).next().unwrap_or_default();
            if self.index(table, &name).is_some_and(|d| makes_the_same_index(d, definition)) {
                links.indexes.push((name, its.clone()));
            } else {
                unnamed.push((its, definition));
            }
        }
        for (its, definition) in unnamed {
            let copy = own.iter().find(|(name, d)| {
                makes_the_same_index(d, definition)
                    && !links.indexes.iter().any(|(taken, _)| taken == name)
            });
            if let Some((name, _)) = copy {
                links.indexes.push((name.clone(), its.clone()));
            }
        }
        for trigger in self.triggers.get_triggers_for_table(table)? {
            // The topmost: dropping that one drops the copies that say so.
            let mut of = None;
            for name in &above {
                match self.triggers.get_trigger(name, &trigger.name)? {
                    Some(its) if self.is_copy_of_trigger(&trigger, &its) => of = Some(name),
                    _ => break,
                }
            }
            if let Some(of) = of {
                links.triggers.push((trigger.name.clone(), of.clone(), trigger.name));
            }
        }
        let own = self.foreign_keys(table)?;
        for its in self.foreign_keys(parent)? {
            let taken = |fk: &ForeignKeyConstraint| links.foreign_keys.iter().any(|(name, _, _)| *name == fk.name);
            let mut like_it = own.iter().filter(|fk| same_foreign_key(fk, &its) && !taken(fk));
            let copy = like_it
                .clone()
                .find(|fk| fk.name.eq_ignore_ascii_case(&its.name))
                .or_else(|| like_it.next())
                .map(|fk| fk.name.clone());
            if let Some(copy) = copy {
                links.foreign_keys.push((copy, parent.clone(), its.name));
            }
        }
        Ok(links)
    }

    /// Store `links`, which hold, for their partition, and delete those that do not.
    pub(crate) fn stage(&self, links: &PartitionLinksDump, ddl: &mut DdlBatch<'_>) -> Result<()> {
        let table = &links.table;
        let stored = self.stored(table)?;
        let holding = self.that_hold(stored.clone())?;
        for link in stored.indexes.iter().filter(|link| !holding.indexes.contains(link)) {
            catalog::stage_index_parent_delete(&link.0, ddl);
        }
        for link in stored.triggers.iter().filter(|link| !holding.triggers.contains(link)) {
            catalog::stage_trigger_parent_delete(table, &link.0, ddl);
        }
        for link in stored
            .foreign_keys
            .iter()
            .filter(|link| !holding.foreign_keys.contains(link))
        {
            catalog::stage_fk_parent_delete(table, &link.0, ddl);
        }
        for (copy, its) in &links.indexes {
            catalog::stage_index_parent(copy, its, ddl)?;
        }
        for (copy, of, its) in &links.triggers {
            catalog::stage_trigger_parent(table, copy, of, its, ddl)?;
        }
        for (copy, of, its) in &links.foreign_keys {
            catalog::stage_fk_parent(table, copy, of, its, ddl)?;
        }
        Ok(())
    }
}

/// The copies that a dump in SQL leaves out, each with what it is a copy of.
#[derive(Default)]
pub(super) struct LeftOutCopies {
    /// Index to `(its table, the index above)`.
    indexes: HashMap<String, (String, String)>,
    /// `(table, trigger)` and `(table, foreign key)` to those above.
    triggers: HashMap<(String, String), (String, String)>,
    foreign_keys: HashMap<(String, String), (String, String)>,
    /// The names of the indexes that are written, those of the keys of tables included.
    written: HashSet<String>,
}

impl LeftOutCopies {
    /// Those of `links` whose upper end is written: its table is `in_dump`, and an index or a
    /// trigger is among the ones the dump has a statement for. `keys` are the names of the
    /// indexes that come with the tables.
    pub(super) fn new(
        links: Vec<PartitionLinksDump>,
        in_dump: &dyn Fn(&str) -> bool,
        indexes: &[IndexDump],
        triggers: &[TriggerDump],
        keys: HashSet<String>,
    ) -> Self {
        let mut out = Self::default();
        if links.is_empty() {
            return out;
        }
        let indexes: HashMap<&str, &str> = indexes.iter().map(|i| (i.name.as_str(), i.table.as_str())).collect();
        let triggers: HashSet<&(String, String)> = triggers.iter().filter_map(|t| t.trigger.as_ref()).collect();
        for partition in links {
            for (copy, its) in partition.indexes {
                if indexes.get(its.as_str()).is_some_and(|table| in_dump(table)) {
                    out.indexes.insert(copy, (partition.table.clone(), its));
                }
            }
            for (copy, of, its) in partition.triggers {
                let above = (of, its);
                if in_dump(&above.0) && triggers.contains(&above) {
                    out.triggers.insert((partition.table.clone(), copy), above);
                }
            }
            for (copy, of, its) in partition.foreign_keys {
                if in_dump(&of) {
                    out.foreign_keys.insert((partition.table.clone(), copy), (of, its));
                }
            }
        }
        out.written = indexes
            .iter()
            .filter(|(name, table)| in_dump(table) && !out.indexes.contains_key(**name))
            .map(|(name, _)| (*name).to_string())
            .chain(keys)
            .collect();
        out
    }

    pub(super) fn has_index(&self, index: &str) -> bool {
        self.indexes.contains_key(index)
    }

    pub(super) fn has_foreign_key(&self, table: &str, name: &str) -> bool {
        self.foreign_keys.contains_key(&(table.to_string(), name.to_string()))
    }

    pub(super) fn has_trigger(&self, trigger: &TriggerDump) -> bool {
        trigger
            .trigger
            .as_ref()
            .is_some_and(|of| self.triggers.contains_key(of))
    }

    /// The name that index `index` has once the dump is loaded into this engine.
    fn loaded_index(&self, index: &str) -> String {
        self.indexes
            .get(index)
            .and_then(|(table, above)| {
                partition_index_names(table, &self.loaded_index(above)).find(|name| !self.written.contains(name))
            })
            .unwrap_or_else(|| index.to_string())
    }

    /// The indexes that are written and have a name that a copy would take if it was free:
    /// they have to be there before that copy is made.
    pub(super) fn indexes_in_the_way(&self) -> HashSet<String> {
        let written = &self.written;
        self.indexes
            .values()
            .flat_map(|(table, above)| {
                partition_index_names(table, &self.loaded_index(above)).take_while(move |name| written.contains(name))
            })
            .collect()
    }

    /// The same for a foreign key: `ADD CONSTRAINT` gives its name to all copies.
    fn loaded_foreign_key<'s>(&'s self, table: &str, name: &'s str) -> &'s str {
        match self.foreign_keys.get(&(table.to_string(), name.to_string())) {
            Some((of, its)) => self.loaded_foreign_key(of, its),
            None => name,
        }
    }

    /// The name to write foreign key `name` of `table` with when one of its copies is to have
    /// `name` in this engine: the one that copy had.
    pub(super) fn swapped_foreign_key(&self, table: &str, name: &str) -> Option<&str> {
        self.renamed_foreign_keys()
            .into_iter()
            .find(|(of, _, new)| *of == table && new.eq_ignore_ascii_case(name))
            .map(|(_, copy, _)| copy)
    }

    /// Indexes that lose their name, as `(table, index, new name)`; `postgres` chooses the
    /// new names itself.
    pub(super) fn renamed_indexes(&self, postgres: bool) -> Vec<(&str, &str, Option<String>)> {
        let mut out: Vec<(&str, &str, Option<String>)> = self
            .indexes
            .iter()
            .map(|(index, (table, _))| {
                (
                    table.as_str(),
                    index.as_str(),
                    (!postgres).then(|| self.loaded_index(index)),
                )
            })
            .filter(|(_, index, new)| new.as_deref() != Some(*index))
            .collect();
        out.sort();
        out
    }

    /// Foreign keys that lose their name, as `(table, foreign key, new name)`.
    pub(super) fn renamed_foreign_keys(&self) -> Vec<(&str, &str, &str)> {
        let mut out: Vec<(&str, &str, &str)> = self
            .foreign_keys
            .keys()
            .map(|(table, name)| (table.as_str(), name.as_str(), self.loaded_foreign_key(table, name)))
            .filter(|(_, name, new)| name != new)
            .collect();
        out.sort_unstable();
        out
    }
}
