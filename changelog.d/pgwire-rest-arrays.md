**Array parameters are described and bound with real array types.**

A prepared statement with `$1::bigint[]`, `$1::int[]`, `$1::text[]` or `= ANY($1)` reported an unknown parameter type, and array values sent as parameters (text or binary, any number of dimensions, with NULL elements) were not decoded. Describe now reports the PostgreSQL array type, array columns are described with their array type, and array parameters bind in both formats.

Test file: `tests/proxy_compat5.rs`.
