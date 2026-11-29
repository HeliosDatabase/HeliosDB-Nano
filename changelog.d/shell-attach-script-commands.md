**The shell's script mode runs backslash commands, and the shell completes them**

`-c` and `-f` ran SQL only; a line such as `\dt` was sent to the parser. Script mode now runs backslash commands, mixed with SQL in the same file, with the same exit codes (an unknown or failing command exits 3, `\q` ends the script). In the interactive shell, typing a backslash and the start of a command word completes it.

Tests: the runner and completer unit tests in `src/repl`.
