**A dictionary alias always reads the dictionary view, even when an old table has the view's name.**

A database made by an earlier release can hold a user table named like a dictionary view
(for example `hdb_features`). That table keeps being read under its own name. But a query
over an alias of the view (`SELECT name FROM heliosdb_features`) was also answered from that
table, a silent wrong answer. The alias now always reads the dictionary view; the table is
read only under the name the statement wrote.

Test file: `tests/review_dict_core.rs`.
