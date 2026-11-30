### Added
- **Branch `AS OF` Time Travel**: `SELECT ... FROM <table> AS OF ...` on a branch session now reads parent history at or before the fork point and branch overlay history after the fork point, and `hdb_branch_diff` / `hdb_branch_diff_summary` accept `<branch> AS OF ...` specifications.
