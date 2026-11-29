**Audit log: a tamper-evident hash-chained file writer**

The audit module had no file output that could show tampering. It now has a JSON-lines writer where every record carries the SHA-256 of the previous record, segments rotate by size and age with retention, the chain survives restarts, and a verifier reports the first broken link. A write failure either refuses the statement or is counted, by setting. Wiring into the server routes is still to come.

Tests: tests/audit_chain.rs
