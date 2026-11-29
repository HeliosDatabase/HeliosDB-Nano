**The REST insert route and MERGE BRANCH respect partitions.**

Wrong: the REST insert route wrote rows straight into the storage of the table it named, so a row sent to a partitioned table was stored in the table itself, where reads did not see it, and a row sent to a partition was not checked against its bound. MERGE BRANCH copied a branch's rows partition by partition without looking at the partitions the target has now, so a row could land in a partition that no longer accepted it, where reads through the partitioned table missed it.

Now: the REST route inserts into a partitioned table or a partition through the same routing and bound checks as `INSERT` (it does not return row ids for them). MERGE BRANCH first checks that every row the branch holds in a partition still belongs there and fails with 23514, merging nothing, when one does not.

Tests: `tests/partition_entry_points.rs`.
