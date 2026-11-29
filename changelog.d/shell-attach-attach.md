**The shell attaches to the server that owns its data directory**

`heliosdb-nano repl -d DIR` (and `sql`) used to open the data directory itself, and against the directory of a running server it was blocked by the store's lock. It now attaches to that server through its admin socket (peer authentication as `postgres`, or `--role`), and opens the directory in-process only when no server owns it. `--attach` fails instead of opening in-process; `--offline` fails instead of attaching. Script mode (`-c`, `-f`) runs attached with the same output formats and exit codes; `\conninfo` says which kind of session it is, with the server's version and role and the socket. Attached, Ctrl-C while a statement runs cancels it on the server. Backslash commands that read the in-process database are refused when attached, with one line naming the alternative.

Tests: `tests/shell_attach.rs`.
