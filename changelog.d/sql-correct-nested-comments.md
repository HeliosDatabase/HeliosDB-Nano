**A nested block comment anywhere in a statement is skipped as PostgreSQL skips it.**

`SELECT 1 /* a /* b */ ; c */ AS z` ended the comment at the first `*/` and failed with a syntax error. Block comments now nest in the comment stripper, as they already did in the statement splitter.

Test: `tests/proxy_compat5.rs` (item6_nested_block_comment_inside_a_statement), unit test in `src/sql/parser.rs`.
