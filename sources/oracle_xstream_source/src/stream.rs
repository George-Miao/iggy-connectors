// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::borrow::Cow;
use std::collections::HashSet;
use std::time::{Duration, Instant};

use thiserror::Error;

/// Invalid credentials, a locked or expired account, and a missing CREATE SESSION privilege. Retrying these cannot
/// succeed and can lock the account.
const ORA_REJECTED_LOGIN: [i32; 4] = [1017, 1045, 28000, 28001];
pub const ORA_POSITION_BELOW_LOW_POSITION: i32 = 21560;

/// One decoded column value, owned so that no OCI memory escapes the `oci` module.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Text(String),
    Number(String),
    Float(f64),
    Binary(Vec<u8>),
    /// ISO 8601 text, with an offset when the column carries a time zone.
    Timestamp(String),
    /// A column type the connector does not decode (LOB, LONG, `XMLType`, INTERVAL and others).
    Unsupported,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    pub name: String,
    pub value: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Insert,
    Update,
    Delete,
}

impl Operation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RowChange {
    /// `OWNER.TABLE`
    pub table: String,
    /// The database (a PDB in a container database) that wrote the change.
    pub source_database: String,
    pub operation: Operation,
    pub transaction_id: String,
    pub position: Vec<u8>,
    pub source_time: Option<String>,
    pub old: Vec<Column>,
    pub new: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlChange {
    /// `OWNER.OBJECT`
    pub table: String,
    pub source_database: String,
    /// Oracle's command name, for example `ALTER TABLE`.
    pub command: String,
    pub statement: String,
    pub transaction_id: String,
    pub position: Vec<u8>,
    pub source_time: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    Row(RowChange),
    Ddl(DdlChange),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Received {
    /// The receive returned without an LCR. Never proof that the stream is caught up.
    Idle,
    Row(RowChange),
    Commit {
        position: Vec<u8>,
    },
    Ddl(DdlChange),
    /// A row LCR, or an LCR with a command the connector does not decode, for a table that `receive` was told it
    /// does not want. The columns were not read.
    Skipped,
    /// An LCR from another database than the one of the first LCR of the attachment. Its columns were not read.
    OtherDatabase {
        first: String,
        other: String,
    },
    /// An LCR with a command the connector does not decode, such as `LOB WRITE`, for a wanted table.
    UnsupportedCommand {
        table: String,
        command: String,
    },
}

#[derive(Debug, Error)]
pub enum StreamError {
    #[error("Oracle client library: {0}")]
    Library(String),
    #[error("{operation} failed: ORA-{code:05}: {message}")]
    Oci {
        operation: &'static str,
        code: i32,
        message: String,
    },
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl StreamError {
    pub const fn ora_code(&self) -> Option<i32> {
        match self {
            Self::Oci { code, .. } => Some(*code),
            Self::Protocol(_) | Self::Library(_) => None,
        }
    }

    pub fn is_login_rejected(&self) -> bool {
        self.ora_code()
            .is_some_and(|code| ORA_REJECTED_LOGIN.contains(&code))
    }

    pub fn is_position_below_low_position(&self) -> bool {
        self.ora_code() == Some(ORA_POSITION_BELOW_LOW_POSITION)
    }
}

/// The seam between the connector and OCI, so tests can replace the database.
pub trait LcrStream: Send {
    /// `wanted` takes `OWNER.TABLE`. A row for an unwanted table comes back as [`Received::Skipped`] before its
    /// columns are decoded, because decoding is most of the cost of a row.
    fn receive(&mut self, wanted: &dyn Fn(&str) -> bool) -> Result<Received, StreamError>;
    fn set_processed_low_position(&mut self, position: &[u8]) -> Result<(), StreamError>;
    /// Receives until the stream is idle, then detaches. A receive that last returned an LCR is still
    /// active, and Oracle refuses to detach it (ORA-03127).
    fn detach(&mut self) -> Result<(), StreamError>;
}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_events: usize,
    pub budget: Duration,
}

#[derive(Debug, Default, PartialEq)]
pub struct Drained {
    pub changes: Vec<Change>,
    /// Position of the last commit LCR seen. Rows after it belong to a transaction still in progress.
    pub last_commit: Option<Vec<u8>>,
    /// Set when a forwarded row has a column or a command the connector cannot decode, or when an LCR comes from
    /// another database. `changes` then ends at `last_commit`, so the commits read before it can still be delivered
    /// and acknowledged.
    pub blocked: Option<Unsupported>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum Unsupported {
    #[error("unsupported column type in {table}.{column}")]
    Column { table: String, column: String },
    #[error("unsupported row command {command} on {table}")]
    Command { table: String, command: String },
    #[error(
        "changes of more than one source database ({first} and {other}), capture one PDB per outbound server"
    )]
    Database { first: String, other: String },
}

/// DDL that changes neither the shape of a row nor which rows exist. Anything else, including statements not in
/// this list, is forwarded so that nothing is dropped silently.
const HARMLESS_DDL: [&str; 3] = ["COMMENT", "CREATE INDEX", "GRANT OBJECT"];
const SCHEMA_WILDCARD_SUFFIX: &str = ".*";

/// Whether a DDL record is forwarded: its table is wanted and it is not one of the harmless statements. `receive` asks
/// this before it reads the statement text.
pub fn forwards_ddl(wanted: &dyn Fn(&str) -> bool, table: &str, command: &str) -> bool {
    wanted(table) && !HARMLESS_DDL.contains(&command)
}

/// `OWNER.TABLE` entries, plus `OWNER.*` entries that also cover tables created later. An empty filter allows all.
#[derive(Debug, Default)]
pub struct TableFilter {
    tables: HashSet<String>,
    schemas: HashSet<String>,
}

impl TableFilter {
    pub fn new(entries: &[String]) -> Self {
        let mut filter = Self::default();
        for entry in entries.iter().map(|entry| entry.to_uppercase()) {
            let _: bool = match entry.strip_suffix(SCHEMA_WILDCARD_SUFFIX) {
                Some(owner) => filter.schemas.insert(owner.to_owned()),
                None => filter.tables.insert(entry),
            };
        }
        filter
    }

    pub fn allows(&self, table: &str) -> bool {
        if self.tables.is_empty() && self.schemas.is_empty() {
            return true;
        }
        // Oracle reports unquoted names in upper case, so the common case needs no new string. Comparing the
        // upper-case form with the name also catches titlecase letters, which `char::is_lowercase` does not.
        let table = if table.chars().flat_map(char::to_uppercase).eq(table.chars()) {
            Cow::Borrowed(table)
        } else {
            Cow::Owned(table.to_uppercase())
        };
        self.tables.contains(table.as_ref())
            || table
                .split_once('.')
                .is_some_and(|(owner, _)| self.schemas.contains(owner))
    }
}

/// Reads LCRs until the batch is full, the stream is idle, a row has an unsupported column, or the time budget is
/// spent. The budget starts before the first receive, which can block, so it only ends a batch between transactions or
/// while records are being skipped: forwarded rows of an open transaction are read through to their commit, and
/// `max_events` bounds that. Skipped records do not count toward `max_events`, so the deadline is what stops a long
/// excluded transaction from holding earlier commits back. A batch that ends mid-transaction keeps its `last_commit` at
/// the previous commit, so acknowledging it never moves the processed low position into the open transaction.
pub fn drain_batch(
    stream: &mut dyn LcrStream,
    limits: Limits,
    filter: &TableFilter,
) -> Result<Drained, StreamError> {
    let started = Instant::now();
    let mut drained = Drained::default();
    let mut transaction_open = false;
    let mut committed = 0;
    while drained.changes.len() < limits.max_events
        && (transaction_open || started.elapsed() < limits.budget)
    {
        match stream.receive(&|table| filter.allows(table))? {
            Received::Idle => break,
            Received::Skipped => {
                transaction_open = true;
                if started.elapsed() >= limits.budget {
                    break;
                }
            }
            Received::Row(row) => {
                transaction_open = true;
                if let Some(unsupported) = unsupported_column(&row) {
                    drained.changes.truncate(committed);
                    drained.blocked = Some(unsupported);
                    break;
                }
                drained.changes.push(Change::Row(row));
            }
            Received::UnsupportedCommand { table, command } => {
                drained.changes.truncate(committed);
                drained.blocked = Some(Unsupported::Command { table, command });
                break;
            }
            Received::OtherDatabase { first, other } => {
                drained.changes.truncate(committed);
                drained.blocked = Some(Unsupported::Database { first, other });
                break;
            }
            Received::Commit { position } => {
                transaction_open = false;
                drained.last_commit = Some(position);
                committed = drained.changes.len();
            }
            Received::Ddl(ddl) => {
                transaction_open = true;
                drained.changes.push(Change::Ddl(ddl));
            }
        }
    }
    Ok(drained)
}

fn unsupported_column(row: &RowChange) -> Option<Unsupported> {
    row.old
        .iter()
        .chain(&row.new)
        .find(|column| column.value == Value::Unsupported)
        .map(|column| Unsupported::Column {
            table: row.table.clone(),
            column: column.name.clone(),
        })
}

#[cfg(test)]
pub mod testing {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    pub const TEST_DATABASE: &str = "PDB1";

    pub type ProcessedPositions = Arc<Mutex<Vec<Vec<u8>>>>;

    /// Plays back a fixed list of receives, then reports idle forever.
    pub struct ScriptedStream {
        script: VecDeque<Result<Received, StreamError>>,
        processed: ProcessedPositions,
        receive_delay: Duration,
        detached: Arc<AtomicBool>,
    }

    impl ScriptedStream {
        pub fn new(script: Vec<Result<Received, StreamError>>) -> (Self, ProcessedPositions) {
            let processed = ProcessedPositions::default();
            let stream = Self {
                script: script.into(),
                processed: Arc::clone(&processed),
                receive_delay: Duration::ZERO,
                detached: Arc::default(),
            };
            (stream, processed)
        }

        pub fn detached(&self) -> Arc<AtomicBool> {
            Arc::clone(&self.detached)
        }

        pub fn with_receive_delay(mut self, delay: Duration) -> Self {
            self.receive_delay = delay;
            self
        }
    }

    impl LcrStream for ScriptedStream {
        fn receive(&mut self, wanted: &dyn Fn(&str) -> bool) -> Result<Received, StreamError> {
            std::thread::sleep(self.receive_delay);
            match self.script.pop_front().unwrap_or(Ok(Received::Idle)) {
                Ok(Received::Row(row)) if !wanted(&row.table) => Ok(Received::Skipped),
                Ok(Received::UnsupportedCommand { table, .. }) if !wanted(&table) => {
                    Ok(Received::Skipped)
                }
                Ok(Received::Ddl(ddl)) if !forwards_ddl(wanted, &ddl.table, &ddl.command) => {
                    Ok(Received::Skipped)
                }
                received => received,
            }
        }

        fn set_processed_low_position(&mut self, position: &[u8]) -> Result<(), StreamError> {
            self.processed.lock().expect("lock").push(position.to_vec());
            Ok(())
        }

        fn detach(&mut self) -> Result<(), StreamError> {
            self.detached.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    pub fn column(name: &str, value: Value) -> Column {
        Column {
            name: name.to_owned(),
            value,
        }
    }

    pub fn insert(table: &str, transaction_id: &str, id: i64) -> Received {
        Received::Row(RowChange {
            table: table.to_owned(),
            source_database: TEST_DATABASE.to_owned(),
            operation: Operation::Insert,
            transaction_id: transaction_id.to_owned(),
            position: vec![9, id.to_le_bytes()[0]],
            source_time: Some("2026-11-25T10:11:12".to_owned()),
            old: Vec::new(),
            new: vec![column("ID", Value::Number(id.to_string()))],
        })
    }

    pub fn ddl(table: &str, command: &str, transaction_id: &str) -> Received {
        Received::Ddl(DdlChange {
            table: table.to_owned(),
            source_database: TEST_DATABASE.to_owned(),
            command: command.to_owned(),
            statement: format!("{command} {table}"),
            transaction_id: transaction_id.to_owned(),
            position: vec![8],
            source_time: Some("2026-11-25T10:11:12".to_owned()),
        })
    }

    pub fn commit(position: u8) -> Received {
        Received::Commit {
            position: vec![position],
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "Separate drains exercise different table filters"
)]
mod tests {
    use super::testing::{ScriptedStream, column, commit, ddl, insert};
    use super::*;

    const LONG_BUDGET: Duration = Duration::from_secs(30);

    fn limits(max_events: usize) -> Limits {
        Limits {
            max_events,
            budget: LONG_BUDGET,
        }
    }

    fn drain(
        script: Vec<Received>,
        max_events: usize,
        filter: &TableFilter,
    ) -> Result<Drained, StreamError> {
        let (mut stream, _) = ScriptedStream::new(script.into_iter().map(Ok).collect());
        drain_batch(&mut stream, limits(max_events), filter)
    }

    #[test]
    fn given_full_batch_mid_transaction_when_draining_should_keep_previous_commit() {
        let drained = drain(
            vec![
                insert("APP.T", "1.1.1", 1),
                commit(1),
                insert("APP.T", "2.2.2", 2),
                insert("APP.T", "2.2.2", 3),
                commit(2),
            ],
            2,
            &TableFilter::default(),
        )
        .expect("drain");
        assert_eq!(drained.changes.len(), 2);
        assert_eq!(drained.last_commit, Some(vec![1]));
    }

    #[test]
    fn given_table_filter_when_draining_should_skip_other_tables_keep_commits() {
        let filter = TableFilter::new(&["app.orders".to_owned()]);
        let drained = drain(
            vec![
                insert("APP.OTHER", "1.1.1", 1),
                commit(1),
                insert("APP.ORDERS", "2.2.2", 2),
                commit(2),
            ],
            100,
            &filter,
        )
        .expect("drain");
        assert_eq!(drained.changes.len(), 1);
        assert!(matches!(&drained.changes[0], Change::Row(row) if row.table == "APP.ORDERS"));
        assert_eq!(drained.last_commit, Some(vec![2]));
    }

    #[test]
    fn given_shape_changing_ddl_when_draining_should_forward_it_in_order() {
        let drained = drain(
            vec![
                insert("APP.T", "1.1.1", 1),
                commit(1),
                ddl("APP.T", "ALTER TABLE", "2.2.2"),
                commit(2),
                ddl("APP.NEW_T", "CREATE TABLE", "3.3.3"),
                commit(3),
                insert("APP.NEW_T", "4.4.4", 1),
                commit(4),
            ],
            100,
            &TableFilter::default(),
        )
        .expect("drain");
        let kinds: Vec<&str> = drained
            .changes
            .iter()
            .map(|change| match change {
                Change::Row(_) => "row",
                Change::Ddl(ddl) => ddl.command.as_str(),
            })
            .collect();
        assert_eq!(kinds, vec!["row", "ALTER TABLE", "CREATE TABLE", "row"]);
        assert_eq!(drained.last_commit, Some(vec![4]));
    }

    #[test]
    fn given_destructive_or_unknown_ddl_when_draining_should_forward_it() {
        let drained = drain(
            vec![
                ddl("APP.T", "TRUNCATE TABLE", "1.1.1"),
                commit(1),
                ddl("APP.T", "DROP TABLE", "2.2.2"),
                commit(2),
                ddl("APP.T", "SOMETHING NEW", "3.3.3"),
                commit(3),
            ],
            100,
            &TableFilter::default(),
        )
        .expect("drain");
        assert_eq!(drained.changes.len(), 3);
        assert_eq!(drained.last_commit, Some(vec![3]));
    }

    #[test]
    fn given_harmless_ddl_when_draining_should_skip_it_and_advance() {
        let drained = drain(
            vec![
                ddl("APP.T", "COMMENT", "1.1.1"),
                commit(1),
                ddl("APP.T", "GRANT OBJECT", "2.2.2"),
                commit(2),
                ddl("APP.T", "CREATE INDEX", "3.3.3"),
                commit(3),
            ],
            100,
            &TableFilter::default(),
        )
        .expect("drain");
        assert_eq!(drained.changes.len(), 0);
        assert_eq!(drained.last_commit, Some(vec![3]));
    }

    #[test]
    fn given_ddl_on_a_filtered_out_table_when_draining_should_ignore_it() {
        let filter = TableFilter::new(&["APP.ORDERS".to_owned()]);
        let drained = drain(
            vec![ddl("APP.OTHER", "ALTER TABLE", "1.1.1"), commit(1)],
            100,
            &filter,
        )
        .expect("drain");
        assert_eq!(drained.changes.len(), 0);
        assert_eq!(drained.last_commit, Some(vec![1]));
    }

    #[test]
    fn given_schema_wildcard_when_filtering_should_cover_tables_created_later() {
        let filter = TableFilter::new(&["app.*".to_owned(), "hr.people".to_owned()]);
        assert!(filter.allows("APP.NEW_TABLE"));
        assert!(filter.allows("HR.PEOPLE"));
        assert!(!filter.allows("HR.PAYROLL"));
        assert!(!filter.allows("OTHER.T"));
    }

    #[test]
    fn given_unsupported_column_when_draining_should_name_table_and_column() {
        let mut row = insert("APP.DOCS", "1.1.1", 1);
        if let Received::Row(change) = &mut row {
            change.new.push(column("BODY", Value::Unsupported));
        }
        let drained = drain(vec![row], 100, &TableFilter::default()).expect("drain");
        assert_eq!(
            drained.blocked,
            Some(Unsupported::Column {
                table: "APP.DOCS".to_owned(),
                column: "BODY".to_owned(),
            })
        );
    }

    #[test]
    fn given_unsupported_column_after_a_commit_when_draining_should_keep_only_the_committed_changes()
     {
        let mut bad = insert("APP.DOCS", "2.2.2", 3);
        if let Received::Row(change) = &mut bad {
            change.new.push(column("BODY", Value::Unsupported));
        }
        let script = vec![
            insert("APP.T", "1.1.1", 1),
            commit(7),
            insert("APP.T", "2.2.2", 2),
            bad,
            insert("APP.T", "2.2.2", 4),
        ];
        let drained = drain(script, 100, &TableFilter::default()).expect("drain");
        assert_eq!(drained.changes.len(), 1);
        assert_eq!(drained.last_commit, Some(vec![7]));
        assert!(drained.blocked.is_some());
    }

    #[test]
    fn given_row_of_another_database_when_draining_should_keep_only_the_committed_changes() {
        let script = vec![
            insert("APP.T", "1.1.1", 1),
            commit(7),
            insert("APP.T", "2.2.2", 2),
            Received::OtherDatabase {
                first: "PDB1".to_owned(),
                other: "PDB2".to_owned(),
            },
            insert("APP.T", "2.2.2", 3),
        ];
        let drained = drain(script, 100, &TableFilter::default()).expect("drain");
        assert_eq!(drained.changes.len(), 1);
        assert_eq!(drained.last_commit, Some(vec![7]));
        assert_eq!(
            drained.blocked,
            Some(Unsupported::Database {
                first: "PDB1".to_owned(),
                other: "PDB2".to_owned()
            })
        );
    }

    #[test]
    fn given_long_excluded_transaction_when_budget_expires_should_yield_and_resume_next_drain() {
        let mut script: Vec<_> = (0..20)
            .map(|id| Ok(insert("OTHER.T", "1.1.1", id)))
            .collect();
        script.push(Ok(commit(9)));
        let (stream, _) = ScriptedStream::new(script);
        let mut stream = stream.with_receive_delay(Duration::from_millis(5));
        let filter = TableFilter::new(&["APP.T".to_owned()]);
        let short = Limits {
            max_events: 100,
            budget: Duration::from_millis(30),
        };
        let first = drain_batch(&mut stream, short, &filter).expect("first drain");
        assert_eq!(first, Drained::default());
        let second = drain_batch(&mut stream, short, &filter).expect("second drain");
        let third = drain_batch(&mut stream, limits(100), &filter).expect("third drain");
        assert_eq!(second.last_commit.or(third.last_commit), Some(vec![9]));
    }

    #[test]
    fn given_unsupported_command_when_draining_should_block_unless_the_table_is_excluded() {
        let command = || Received::UnsupportedCommand {
            table: "APP.DOCS".to_owned(),
            command: "LOB WRITE".to_owned(),
        };
        let script = vec![insert("APP.T", "1.1.1", 1), commit(7), command()];
        let drained = drain(script.clone(), 100, &TableFilter::default()).expect("drain");
        assert_eq!(drained.changes.len(), 1);
        assert_eq!(
            drained.blocked,
            Some(Unsupported::Command {
                table: "APP.DOCS".to_owned(),
                command: "LOB WRITE".to_owned(),
            })
        );
        let only_t = TableFilter::new(&["APP.T".to_owned()]);
        let drained = drain(script, 100, &only_t).expect("drain");
        assert_eq!(drained.blocked, None);
    }

    #[test]
    fn given_forwarded_transaction_when_budget_expires_should_read_through_the_commit() {
        let script = vec![
            insert("APP.T", "1.1.1", 1),
            insert("APP.T", "1.1.1", 2),
            commit(4),
        ];
        let (stream, _) = ScriptedStream::new(script.into_iter().map(Ok).collect());
        let mut stream = stream.with_receive_delay(Duration::from_millis(20));
        let short = Limits {
            max_events: 100,
            budget: Duration::from_millis(10),
        };
        let drained = drain_batch(&mut stream, short, &TableFilter::default()).expect("drain");
        assert_eq!(drained.changes.len(), 2);
        assert_eq!(drained.last_commit, Some(vec![4]));
    }

    #[test]
    fn given_idle_stream_when_draining_should_return_an_empty_batch() {
        let drained = drain(Vec::new(), 100, &TableFilter::default()).expect("drain");
        assert_eq!(drained, Drained::default());
    }

    #[test]
    fn given_receive_error_when_draining_should_propagate_the_stream_error() {
        let (mut stream, _) = ScriptedStream::new(vec![Err(StreamError::Oci {
            operation: "OCIXStreamOutLCRReceive",
            code: 3113,
            message: "end-of-file on communication channel".to_owned(),
        })]);
        let error =
            drain_batch(&mut stream, limits(10), &TableFilter::default()).expect_err("error");
        assert_eq!(error.ora_code(), Some(3113));
    }

    #[test]
    fn given_lower_case_table_name_when_filtering_should_match_without_regard_to_case() {
        let filter = TableFilter::new(&["APP.ORDERS".to_owned(), "sales.*".to_owned()]);
        assert!(filter.allows("app.orders"));
        assert!(filter.allows("APP.ORDERS"));
        assert!(filter.allows("Sales.Invoices"));
        assert!(
            filter.allows("APP.Orders"),
            "a quoted mixed-case table matches its upper-case entry"
        );
        assert!(!filter.allows("app.customers"));
    }

    #[test]
    fn given_titlecase_letter_in_table_name_when_filtering_should_match_the_upper_case_entry() {
        let filter = TableFilter::new(&["APP.\u{1C4}".to_owned()]);
        assert!(filter.allows("APP.\u{1C5}"));
        assert!(filter.allows("APP.\u{1C6}"));
    }

    #[test]
    fn given_budget_beyond_the_clock_range_when_draining_should_not_panic() {
        let script = vec![insert("APP.T", "1.1.1", 1), commit(7)];
        let (mut stream, _) = ScriptedStream::new(script.into_iter().map(Ok).collect());
        let unlimited = Limits {
            max_events: 100,
            budget: Duration::MAX,
        };
        let drained = drain_batch(&mut stream, unlimited, &TableFilter::default()).expect("drain");
        assert_eq!(drained.last_commit, Some(vec![7]));
    }

    #[test]
    fn given_ddl_when_deciding_should_forward_only_wanted_tables_and_meaningful_commands() {
        let wanted = |table: &str| table == "APP.ORDERS";
        assert!(forwards_ddl(&wanted, "APP.ORDERS", "ALTER TABLE"));
        assert!(!forwards_ddl(&wanted, "APP.OTHER", "ALTER TABLE"));
        for harmless in HARMLESS_DDL {
            assert!(!forwards_ddl(&wanted, "APP.ORDERS", harmless));
        }
    }

    #[test]
    fn given_ora_codes_when_classifying_should_flag_rejected_logins_and_old_position() {
        let oci = |code| StreamError::Oci {
            operation: "attach",
            code,
            message: String::new(),
        };
        for code in [1017, 1045, 28000, 28001] {
            assert!(oci(code).is_login_rejected(), "ORA-{code}");
        }
        for code in [1033, 1034, 12528, 26804, 26812, 26947] {
            assert!(!oci(code).is_login_rejected(), "ORA-{code}");
        }
        assert!(oci(ORA_POSITION_BELOW_LOW_POSITION).is_position_below_low_position());
        assert!(!StreamError::Library("x".to_owned()).is_login_rejected());
    }
}
