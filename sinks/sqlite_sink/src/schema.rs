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

use super::config::{CreationPolicy, PayloadFormat, SqliteSinkConfig, TableName};
use super::{init_error, sqlite_error};
use iggy_connector_sdk::{ConsumedMessage, Error, MessagesMetadata, Payload, TopicMetadata};
use rusqlite::types::{ToSqlOutput, Value, ValueRef};
use rusqlite::{Connection, ErrorCode};
use sqlparser::dialect::SQLiteDialect;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::collections::BTreeMap;
use std::fmt::{self, Display};

#[derive(Debug)]
pub struct TableSchema {
    table_name: TableName,
    columns: Vec<Column>,
    insert_sql: String,
}

impl TableSchema {
    pub(super) fn new(config: &SqliteSinkConfig) -> Self {
        let columns: Vec<_> = std::iter::once(Column::Id)
            .chain(
                Column::METADATA
                    .into_iter()
                    .filter(|column| column.enabled(config)),
            )
            .chain(std::iter::once(Column::Payload(config.payload_format)))
            .collect();

        let table_name = config.target_table.clone();
        let quoted_table = table_name.quoted();
        let column_names = columns
            .iter()
            .map(Column::definition)
            .map(|column| column.name)
            .collect::<Vec<_>>()
            .join(", ");

        let placeholders = (1..=columns.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");

        let insert_sql =
            format!("INSERT INTO main.{quoted_table} ({column_names}) VALUES ({placeholders})");

        Self {
            table_name,
            columns,
            insert_sql,
        }
    }

    pub(super) fn ensure_table(
        &self,
        connection: &Connection,
        creation: CreationPolicy,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        match (self.table_exists(connection, Error::InitError)?, creation) {
            (true, _) => Ok(()),
            (false, CreationPolicy::ExistingOnly) => Err(Error::InitError(format!(
                "SQLite table '{table_name}' does not exist and auto_create_table is disabled"
            ))),
            (false, CreationPolicy::CreateTable | CreationPolicy::CreateDbAndTable) => {
                self.create(connection)
            }
        }
    }

    /// `error_kind` wraps a failed SQLite call: an init error at startup, a write error in
    /// `consume`.
    pub(super) fn validate(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        if !self.table_exists(connection, error_kind)? {
            return Err(Error::SchemaMismatch(format!(
                "SQLite target table '{table_name}' does not exist"
            )));
        }

        self.validate_columns(connection, error_kind)?;
        let _: rusqlite::Statement = connection.prepare(self.insert_sql()).map_err(|error| {
            let message = format!("Failed to prepare SQLite insert into '{table_name}': {error}");
            if matches!(error, rusqlite::Error::SqlInputError { .. })
                || error.sqlite_error_code() == Some(ErrorCode::Unknown)
            {
                Error::SchemaMismatch(message)
            } else {
                error_kind(message)
            }
        })?;

        Ok(())
    }

    pub(super) const fn parameter_count(&self) -> usize {
        self.columns.len()
    }

    pub(super) fn prepare_row<'a>(
        &self,
        mut message: ConsumedMessage,
        topic: &'a TopicMetadata,
        metadata: &MessagesMetadata,
        values: &mut Vec<ToSqlOutput<'a>>,
    ) -> Result<(), Error> {
        for column in &self.columns {
            values.push(column.prepare_value(&mut message, topic, metadata)?);
        }

        Ok(())
    }

    pub(super) fn insert_sql(&self) -> &str {
        &self.insert_sql
    }
}

pub fn read_schema_version(connection: &Connection) -> rusqlite::Result<i64> {
    connection
        .prepare_cached("PRAGMA main.schema_version")?
        .query_row([], |row| row.get(0))
}

impl TableSchema {
    fn table_exists(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<bool, Error> {
        let table_name = self.table_name.as_str();
        let mut kind: Option<String> = None;
        connection
            .pragma(Some("main"), "table_list", table_name, |row| {
                kind = Some(row.get(2)?);
                Ok(())
            })
            .map_err(sqlite_error(
                error_kind,
                format_args!("Failed to inspect SQLite target '{table_name}'"),
            ))?;

        match kind.as_deref() {
            Some("table") => Ok(true),
            None => Ok(false),
            Some(kind) => Err(Error::SchemaMismatch(format!(
                "SQLite target '{table_name}' must be an ordinary table, found '{kind}'"
            ))),
        }
    }

    fn create(&self, connection: &Connection) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        let quoted_table = self.table_name.quoted();
        let definitions = self
            .columns
            .iter()
            .map(Column::definition)
            .map(|column| {
                let nullability = if column.not_null { " NOT NULL" } else { "" };
                format!("{} {}{nullability}", column.name, column.declared_type)
            })
            .collect::<Vec<_>>()
            .join(", ");

        let sql = format!("CREATE TABLE IF NOT EXISTS main.{quoted_table} ({definitions})");
        let _: usize = connection
            .execute(&sql, [])
            .map_err(init_error(format_args!(
                "Failed to create SQLite table '{table_name}'"
            )))?;

        Ok(())
    }

    fn validate_columns(
        &self,
        connection: &Connection,
        error_kind: fn(String) -> Error,
    ) -> Result<(), Error> {
        let table_name = self.table_name.as_str();
        let mut table_columns =
            read_table_columns(connection, table_name).map_err(sqlite_error(
                error_kind,
                format_args!("Failed to read SQLite columns for table '{table_name}'"),
            ))?;

        for expected in self.columns.iter().map(Column::definition) {
            let found = table_columns.remove(expected.name).ok_or_else(|| {
                Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' is missing column '{}'",
                    expected.name
                ))
            })?;
            found.ensure_type(expected, table_name)?;
        }

        // A metadata column that is still here is disabled. It must store NULL, so that a default
        // cannot pass for metadata.
        for expected in Column::METADATA.iter().map(Column::definition) {
            if let Some(found) = table_columns.remove(expected.name) {
                found.ensure_type(expected, table_name)?;
                if found.when_omitted != WhenOmitted::StoresNull {
                    return Err(Error::SchemaMismatch(format!(
                        "SQLite table '{table_name}' omitted metadata column '{}' must be a writable, nullable column without a default or primary key",
                        expected.name
                    )));
                }
            }
        }

        // The remaining columns are the user's own.
        for (name, column) in table_columns {
            if column.when_omitted == WhenOmitted::RejectsRow {
                return Err(Error::SchemaMismatch(format!(
                    "SQLite table '{table_name}' column '{name}' must be nullable or have a non-NULL default"
                )));
            }
        }

        Ok(())
    }
}

#[derive(Clone, Copy)]
struct ColumnDefinition {
    name: &'static str,
    declared_type: ColumnType,
    not_null: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnType {
    Integer,
    Text,
    Blob,
}

#[derive(Debug)]
enum Column {
    Id,
    Offset,
    Timestamp,
    Stream,
    Topic,
    PartitionId,
    Checksum,
    OriginTimestamp,
    Payload(PayloadFormat),
}

impl Column {
    const METADATA: [Self; 7] = [
        Self::Offset,
        Self::Timestamp,
        Self::Stream,
        Self::Topic,
        Self::PartitionId,
        Self::Checksum,
        Self::OriginTimestamp,
    ];

    const fn enabled(&self, config: &SqliteSinkConfig) -> bool {
        match self {
            Self::Id | Self::Payload(_) => true,
            Self::Offset | Self::Timestamp | Self::Stream | Self::Topic | Self::PartitionId => {
                config.include_metadata
            }
            Self::Checksum => config.include_checksum,
            Self::OriginTimestamp => config.include_origin_timestamp,
        }
    }

    fn definition(&self) -> ColumnDefinition {
        let (name, declared_type) = match self {
            Self::Id => ("id", ColumnType::Text),
            Self::Offset => ("iggy_offset", ColumnType::Integer),
            Self::Timestamp => ("iggy_timestamp", ColumnType::Integer),
            Self::Stream => ("iggy_stream", ColumnType::Text),
            Self::Topic => ("iggy_topic", ColumnType::Text),
            Self::PartitionId => ("iggy_partition_id", ColumnType::Integer),
            Self::Checksum => ("iggy_checksum", ColumnType::Integer),
            Self::OriginTimestamp => ("iggy_origin_timestamp", ColumnType::Integer),
            Self::Payload(format) => ("payload", ColumnType::from(*format)),
        };
        ColumnDefinition {
            name,
            declared_type,
            not_null: matches!(self, Self::Id | Self::Payload(_)),
        }
    }

    fn prepare_value<'a>(
        &self,
        message: &mut ConsumedMessage,
        topic: &'a TopicMetadata,
        metadata: &MessagesMetadata,
    ) -> Result<ToSqlOutput<'a>, Error> {
        let id = message.id;
        Ok(match self {
            Self::Id => ToSqlOutput::Owned(Value::Text(id.to_string())),
            Self::Offset => checked_sqlite_integer(self, message.offset, id)?,
            Self::Timestamp => checked_sqlite_integer(self, message.timestamp, id)?,
            Self::Stream => ToSqlOutput::Borrowed(ValueRef::Text(topic.stream.as_bytes())),
            Self::Topic => ToSqlOutput::Borrowed(ValueRef::Text(topic.topic.as_bytes())),
            Self::PartitionId => {
                ToSqlOutput::Owned(Value::Integer(i64::from(metadata.partition_id)))
            }
            Self::Checksum => ToSqlOutput::Owned(Value::Integer(message.checksum.cast_signed())),
            Self::OriginTimestamp => checked_sqlite_integer(self, message.origin_timestamp, id)?,
            Self::Payload(format) => {
                // This row owns the message. Move its payload buffer into SQLite's value.
                let payload = std::mem::replace(&mut message.payload, Payload::Raw(Vec::new()));
                ToSqlOutput::Owned(sqlite_payload(*format, payload, id)?)
            }
        })
    }
}

impl ColumnType {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::Text => "TEXT",
            Self::Blob => "BLOB",
        }
    }
}

impl Display for ColumnType {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl From<PayloadFormat> for ColumnType {
    fn from(format: PayloadFormat) -> Self {
        match format {
            PayloadFormat::Blob => Self::Blob,
            PayloadFormat::Json | PayloadFormat::Text => Self::Text,
        }
    }
}

struct TableColumn {
    declared_type: String,
    when_omitted: WhenOmitted,
}

/// What SQLite does with a column that the INSERT leaves out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WhenOmitted {
    StoresNull,
    /// A default, a generated value, or the row number of an `INTEGER PRIMARY KEY`.
    UsesColumnDefinition,
    /// The column is NOT NULL without a usable default. This includes
    /// `INTEGER PRIMARY KEY NOT NULL`, although SQLite could number a rowid alias.
    RejectsRow,
}

impl TableColumn {
    fn ensure_type(&self, expected: ColumnDefinition, table_name: &str) -> Result<(), Error> {
        if self
            .declared_type
            .eq_ignore_ascii_case(expected.declared_type.as_str())
        {
            return Ok(());
        }

        Err(Error::SchemaMismatch(format!(
            "SQLite table '{table_name}' column '{}' must be declared {}, found '{}'",
            expected.name, expected.declared_type, self.declared_type
        )))
    }
}

enum ColumnDefault {
    Absent,
    NullConstant,
    Expression,
}

impl From<Option<&str>> for ColumnDefault {
    fn from(sql: Option<&str>) -> Self {
        match sql {
            None => Self::Absent,
            Some(sql) if is_null_constant(sql) => Self::NullConstant,
            Some(_) => Self::Expression,
        }
    }
}

/// Reads the table's columns by lowercase name, because SQLite ignores case in column names.
fn read_table_columns(
    connection: &Connection,
    table_name: &str,
) -> rusqlite::Result<BTreeMap<String, TableColumn>> {
    let mut columns = BTreeMap::new();

    connection.pragma(Some("main"), "table_xinfo", table_name, |row| {
        let not_null: bool = row.get("notnull")?;
        let default_sql: Option<String> = row.get("dflt_value")?;
        let default = ColumnDefault::from(default_sql.as_deref());
        let primary_key = row.get::<_, i32>("pk")? != 0;
        // In an ordinary table, only generated columns are hidden.
        let generated = row.get::<_, i32>("hidden")? != 0;

        let requires_explicit_value = not_null
            && !generated
            && matches!(default, ColumnDefault::Absent | ColumnDefault::NullConstant);
        let has_default = !matches!(default, ColumnDefault::Absent);
        let when_omitted = if requires_explicit_value {
            WhenOmitted::RejectsRow
        } else if has_default || generated || primary_key {
            WhenOmitted::UsesColumnDefinition
        } else {
            WhenOmitted::StoresNull
        };

        let name: String = row.get("name")?;
        let _: Option<_> = columns.insert(
            name.to_ascii_lowercase(),
            TableColumn {
                declared_type: row.get("type")?,
                when_omitted,
            },
        );
        Ok(())
    })?;

    Ok(columns)
}

fn is_null_constant(sql: &str) -> bool {
    let Ok(tokens) = Tokenizer::new(&SQLiteDialect {}, sql).tokenize() else {
        return false;
    };

    // SQLite treats a BOM at the start of a token as whitespace.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "All other SQL tokens are significant, including operators and punctuation"
    )]
    let mut tokens = tokens.into_iter().filter(|token| match token {
        Token::Whitespace(_) => false,
        Token::Word(word) if word.quote_style.is_none() => {
            !word.value.trim_start_matches('\u{feff}').is_empty()
        }
        _ => true,
    });

    let word = loop {
        match tokens.next() {
            Some(Token::Plus | Token::Minus) => {}
            Some(Token::LParen) => {
                let Some(Token::RParen) = tokens.next_back() else {
                    return false;
                };
            }
            Some(Token::Word(word)) => break word,
            _ => return false,
        }
    };

    word.quote_style.is_none()
        && word
            .value
            .trim_start_matches('\u{feff}')
            .eq_ignore_ascii_case("NULL")
        && tokens.next().is_none()
}

fn checked_sqlite_integer(
    column: &Column,
    value: u64,
    id: u128,
) -> Result<ToSqlOutput<'static>, Error> {
    let integer = i64::try_from(value).map_err(|_| {
        let name = column.definition().name;
        Error::InvalidRecordValue(format!(
            "SQLite column {name} exceeds the INTEGER range for message {id}: {value}"
        ))
    })?;

    Ok(ToSqlOutput::Owned(Value::Integer(integer)))
}

fn sqlite_payload(format: PayloadFormat, payload: Payload, id: u128) -> Result<Value, Error> {
    match (format, payload) {
        (PayloadFormat::Blob, payload) => Ok(Value::Blob(payload.try_into_vec()?)),
        // The stream decoder parsed a `Payload::Json`, so only other variants need the JSON check.
        (PayloadFormat::Text, payload) | (PayloadFormat::Json, payload @ Payload::Json(_)) => {
            utf8_text(payload, id).map(Value::Text)
        }
        (PayloadFormat::Json, payload) => {
            let text = utf8_text(payload, id)?;
            let _: &serde_json::value::RawValue = serde_json::from_str(&text).map_err(|error| {
                Error::InvalidRecordValue(format!("Invalid JSON payload for message {id}: {error}"))
            })?;
            Ok(Value::Text(text))
        }
    }
}

fn utf8_text(payload: Payload, id: u128) -> Result<String, Error> {
    match payload {
        // A `String` is already valid UTF-8.
        Payload::Text(text) | Payload::Proto(text) => Ok(text),
        Payload::Json(value) => simd_json::to_string(&value).map_err(|_| Error::InvalidJsonPayload),
        payload @ (Payload::Raw(_) | Payload::Avro(_) | Payload::FlatBuffer(_)) => {
            String::from_utf8(payload.try_into_vec()?).map_err(|error| {
                Error::InvalidRecordValue(format!(
                    "Invalid UTF-8 payload for message {id}: {error}"
                ))
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_declared_type_when_validating_should_require_an_exact_type_ignoring_case() {
        for (declared, expected, compatible) in [
            ("TEXT", ColumnType::Text, true),
            ("text", ColumnType::Text, true),
            ("Integer", ColumnType::Integer, true),
            ("blob", ColumnType::Blob, true),
            ("VARCHAR", ColumnType::Text, false),
            ("BIGINT", ColumnType::Integer, false),
            ("BLOB", ColumnType::Text, false),
        ] {
            let column = TableColumn {
                declared_type: declared.to_owned(),
                when_omitted: WhenOmitted::StoresNull,
            };
            let result = column.ensure_type(
                ColumnDefinition {
                    name: "payload",
                    declared_type: expected,
                    not_null: false,
                },
                "messages",
            );
            assert_eq!(result.is_ok(), compatible, "{declared} against {expected}");
        }
    }
}
