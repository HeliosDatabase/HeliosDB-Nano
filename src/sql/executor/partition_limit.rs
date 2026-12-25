//! Running a `LIMIT` over a partitioned table partition by partition
//! ([`crate::sql::partition_plan::limited`]).

use std::collections::HashSet;
use std::sync::Arc;

use super::{scan, CteData, Executor, PhysicalOperator};
use crate::sql::partition_plan::limited::{self, scanned_table, LimitedScan};
use crate::sql::LogicalPlan;
use crate::{Result, Tuple, Value};

impl Executor<'_> {
    /// `LIMIT limit OFFSET offset` over `input` when `input` reads a partitioned
    /// table that can be read partition by partition, else `None`.
    #[inline(never)]
    pub(super) fn try_partitioned_limit(
        &mut self,
        input: &LogicalPlan,
        limit: usize,
        offset: usize,
    ) -> Result<Option<Box<dyn PhysicalOperator>>> {
        let Some(storage) = self.storage.filter(|storage| storage.has_partitions()) else {
            return Ok(None);
        };
        let Some(mut scan) = limited::take_apart(input, limit, offset, storage, &self.parameters)? else {
            return Ok(None);
        };
        // The hints are the statement's: they name no scan of this one.
        let hints = std::mem::take(&mut self.scan_decode_hints);
        let operator = self
            .rows_found(&mut scan, limit.saturating_add(offset))
            .and_then(|rows| self.rest_of(&scan, rows, limit, offset));
        self.scan_decode_hints = hints;
        operator.map(Some)
    }

    /// The first rows of each partition, a step at a time until there are
    /// `wanted` of them.
    fn rows_found(&mut self, scan: &mut LimitedScan<'_>, wanted: usize) -> Result<Vec<Tuple>> {
        let steps = std::mem::take(&mut scan.steps);
        // Every partition is read for the same columns.
        let hint = steps
            .first()
            .and_then(|step| step.first())
            .and_then(|part| scan::compute_scan_decode_hint(&scan.over(part.clone())))
            .map(|(_, hint)| hint);
        let mut rows = Vec::new();
        let mut found = 0;
        let mut read = HashSet::new();
        for step in steps {
            if found >= wanted {
                break;
            }
            for mut part in step {
                if !scan.ordered {
                    let LogicalPlan::Limit { limit, .. } = &mut part else {
                        continue;
                    };
                    *limit = wanted.saturating_sub(found);
                    if *limit == 0 {
                        break;
                    }
                }
                self.scan_decode_hints = match (scanned_table(&part), &hint) {
                    (Some(table), Some(hint)) => vec![(table.to_string(), hint.clone())],
                    _ => Vec::new(),
                };
                read.extend(scanned_table(&part).map(str::to_string));
                let mut operator = self.plan_to_operator(&part)?;
                while let Some(row) = operator.next()? {
                    let counts = scan
                        .searched
                        .is_none_or(|at| !matches!(row.values.get(at), None | Some(Value::Null)));
                    found += usize::from(counts);
                    rows.push(row);
                }
            }
        }
        crate::sql::partition_plan::note_pruning(scan.partitions, read.len());
        Ok(rows)
    }

    /// The rest of the query over the rows found.
    fn rest_of(
        &mut self,
        scan: &LimitedScan<'_>,
        rows: Vec<Tuple>,
        limit: usize,
        offset: usize,
    ) -> Result<Box<dyn PhysicalOperator>> {
        self.scan_decode_hints = Vec::new();
        let outer = self.cte_context.insert(
            limited::ROWS.to_string(),
            CteData {
                name: limited::ROWS.to_string(),
                tuples: Arc::new(rows),
                schema: Arc::clone(&scan.columns),
            },
        );
        let operator = self.plan_to_operator(&scan.rest(limit, offset));
        match outer {
            Some(outer) => self.cte_context.insert(limited::ROWS.to_string(), outer),
            None => self.cte_context.remove(limited::ROWS),
        };
        operator
    }
}
