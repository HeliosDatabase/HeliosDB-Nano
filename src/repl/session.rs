//! What the shell talks to: the database opened in this process, or a running
//! server reached through its admin socket.
//!
//! [`ShellSession`] is the one surface script mode and the shell use to run a
//! statement, and it says what they are connected to (`\conninfo`, the
//! banner). [`EmbeddedDatabase`] is the in-process session; [`AttachedSession`]
//! is a PostgreSQL-wire session on the admin socket of the server that owns
//! the data directory, logged in as a role without a password (the socket's
//! peer check is the authentication, see `crate::admin`).
//!
//! A backslash command that reads the process's own structures has no
//! attached form yet; [`ShellSession::embedded`] is `None` for an attached
//! session and such a command is refused with [`attached_refusal`].

use crate::{EmbeddedDatabase, Result, StatementOutcome};

/// A session the shell runs statements on.
pub trait ShellSession {
    /// Run one statement: its rows with column names, or its affected count.
    fn run_statement(&self, sql: &str) -> Result<StatementOutcome>;

    /// The database handle when it is open in this process.
    fn embedded(&self) -> Option<&EmbeddedDatabase>;

    /// What `\conninfo` prints: the kind of session and where it goes.
    fn conninfo(&self) -> String;

    /// Ask the server to cancel the statement running now (attached only).
    fn cancel(&self) {}
}

impl ShellSession for EmbeddedDatabase {
    fn run_statement(&self, sql: &str) -> Result<StatementOutcome> {
        EmbeddedDatabase::run_statement(self, sql)
    }

    fn embedded(&self) -> Option<&EmbeddedDatabase> {
        Some(self)
    }

    fn conninfo(&self) -> String {
        super::status::render_conninfo(self)
    }
}

/// The one line that refuses `command` in an attached session.
pub fn attached_refusal(command: &str) -> String {
    format!(
        "{command} reads the database inside this process and is not available attached to a server: \
         run the equivalent SQL (the pg_catalog / information_schema / heliosdb_* views), or stop the \
         server and run the shell with --offline"
    )
}

/// The value of a column the server sent as text, typed by its type OID
/// (booleans, integers and floats; everything else stays text).
pub(crate) fn typed_value(text: Option<&str>, type_oid: u32) -> crate::Value {
    use crate::Value;
    let Some(text) = text else {
        return Value::Null;
    };
    let parsed = match type_oid {
        16 => match text {
            "t" | "true" => Some(Value::Boolean(true)),
            "f" | "false" => Some(Value::Boolean(false)),
            _ => None,
        },
        20 => text.parse().ok().map(Value::Int8),
        21 => text.parse().ok().map(Value::Int2),
        23 => text.parse().ok().map(Value::Int4),
        700 => text.parse().ok().map(Value::Float4),
        701 => text.parse().ok().map(Value::Float8),
        _ => None,
    };
    parsed.unwrap_or_else(|| Value::String(text.to_string()))
}

/// The affected count of a command tag (`INSERT 0 3`, `UPDATE 2`, `CREATE
/// TABLE`): its last word when that is a number, else 0.
pub(crate) fn affected_of_tag(tag: Option<&str>) -> u64 {
    tag.and_then(|tag| tag.rsplit(' ').next())
        .and_then(|last| last.parse().ok())
        .unwrap_or(0)
}

#[cfg(unix)]
pub use attached::AttachedSession;

#[cfg(unix)]
mod attached {
    use super::{affected_of_tag, typed_value, ShellSession};
    use crate::admin::client::{cancel_request, product_version, AdminClient, AdminClientError, AdminRows};
    use crate::{EmbeddedDatabase, Error, Result, StatementOutcome, Tuple};
    use std::fmt::Write as _;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// A session on the admin socket of a running server.
    pub struct AttachedSession {
        client: Mutex<AdminClient>,
        socket: PathBuf,
        role: String,
        /// The server's product version (`5.0.0`).
        version: String,
        /// `standalone`, `primary` or `standby`.
        server_role: String,
        /// The process id and secret a CancelRequest names.
        backend_key: Option<(i32, i32)>,
    }

    fn client_error(error: AdminClientError) -> Error {
        match error {
            AdminClientError::Server { message, sqlstate, .. } => {
                Error::query_execution(format!("{message} (SQLSTATE {sqlstate})"))
            }
            other => Error::network(other.to_string()),
        }
    }

    impl AttachedSession {
        /// Log in on the admin socket at `socket` as `role` (no password: the
        /// socket's peer check authenticates the server's own account).
        pub fn connect(socket: &Path, role: &str) -> Result<Self> {
            let mut client = AdminClient::connect(socket, role).map_err(client_error)?;
            // A statement may run longer than the login's bound.
            client.set_read_timeout(None).map_err(client_error)?;
            let version = product_version(client.parameter("server_version").unwrap_or_default());
            let server_role = client
                .simple_query("SELECT role FROM heliosdb_standby_status")
                .ok()
                .and_then(|rows| rows.first("role").map(str::to_string))
                .unwrap_or_else(|| "unknown".to_string());
            let backend_key = client.backend_key();
            Ok(Self {
                client: Mutex::new(client),
                socket: socket.to_path_buf(),
                role: role.to_string(),
                version,
                server_role,
                backend_key,
            })
        }

        /// The admin socket this session is on.
        pub fn socket(&self) -> &Path {
            &self.socket
        }

        /// The role this session logged in as.
        pub fn role(&self) -> &str {
            &self.role
        }

        /// The server's version.
        pub fn version(&self) -> &str {
            &self.version
        }

        /// The server's replication role: `standalone`, `primary` or `standby`.
        pub fn server_role(&self) -> &str {
            &self.server_role
        }

        /// The transaction status after the last statement: `I` idle, `T` in a
        /// transaction block, `E` in a failed one.
        pub fn transaction_status(&self) -> u8 {
            self.client.lock().map_or(b'I', |client| client.transaction_status())
        }

        /// One line for the banner: what the shell is attached to.
        pub fn banner(&self) -> String {
            format!(
                "Attached to HeliosDB Nano {} ({}) on {} as role \"{}\" (peer authentication)",
                self.version,
                self.server_role,
                self.socket.display(),
                self.role
            )
        }

        fn query(&self, sql: &str) -> Result<AdminRows> {
            let mut client = self
                .client
                .lock()
                .map_err(|_| Error::network("the attached session is unusable after a failure"))?;
            client.simple_query(sql).map_err(client_error)
        }
    }

    impl ShellSession for AttachedSession {
        fn run_statement(&self, sql: &str) -> Result<StatementOutcome> {
            let answer = self.query(sql)?;
            for notice in &answer.notices {
                eprintln!("NOTICE:  {notice}");
            }
            if answer.columns.is_empty() {
                return Ok(StatementOutcome::Affected(affected_of_tag(answer.tag.as_deref())));
            }
            let rows = answer
                .rows
                .iter()
                .map(|row| {
                    Tuple::new(
                        row.iter()
                            .enumerate()
                            .map(|(index, text)| {
                                typed_value(text.as_deref(), answer.types.get(index).copied().unwrap_or(25))
                            })
                            .collect(),
                    )
                })
                .collect();
            Ok(StatementOutcome::Rows {
                columns: answer.columns,
                rows,
            })
        }

        fn embedded(&self) -> Option<&EmbeddedDatabase> {
            None
        }

        fn conninfo(&self) -> String {
            let mut out = String::new();
            let _ = writeln!(out, "\nConnection");
            let _ = writeln!(out, "{}", "=".repeat(50));
            let _ = writeln!(out, "  Mode: attached to a running server");
            let _ = writeln!(out, "  Server: HeliosDB Nano {} ({})", self.version, self.server_role);
            let _ = writeln!(out, "  Admin socket: {}", self.socket.display());
            let _ = writeln!(out, "  Role: {}", self.role);
            let _ = writeln!(out, "  Authentication: peer (the socket's owner check)");
            out
        }

        fn cancel(&self) {
            if let Some((pid, secret)) = self.backend_key {
                let _ = cancel_request(&self.socket, pid, secret);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

    use super::*;
    use crate::Value;

    #[test]
    fn text_values_are_typed_by_their_oid() {
        assert_eq!(typed_value(Some("t"), 16), Value::Boolean(true));
        assert_eq!(typed_value(Some("42"), 23), Value::Int4(42));
        assert_eq!(typed_value(Some("42"), 20), Value::Int8(42));
        assert_eq!(typed_value(Some("1.5"), 701), Value::Float8(1.5));
        assert_eq!(typed_value(Some("x"), 25), Value::String("x".into()));
        assert_eq!(typed_value(None, 23), Value::Null);
    }

    #[test]
    fn the_affected_count_is_the_tags_last_number() {
        assert_eq!(affected_of_tag(Some("INSERT 0 3")), 3);
        assert_eq!(affected_of_tag(Some("UPDATE 2")), 2);
        assert_eq!(affected_of_tag(Some("CREATE TABLE")), 0);
        assert_eq!(affected_of_tag(None), 0);
    }

    #[test]
    fn an_attached_refusal_names_the_alternative() {
        let line = attached_refusal("\\stats");
        assert!(line.contains("--offline"), "{line}");
        assert!(!line.contains('\n'), "{line}");
    }
}
