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

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use serde_json::{Number, Value as Json};

use crate::stream::{Change, Column, DdlChange, Operation, RowChange, Value};

const MESSAGE_ID_BYTES: usize = 16;
pub const OP_DDL: &str = "ddl";

/// A serialized event, kept so that a `NACKed` batch can be sent again without touching Oracle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedMessage {
    pub id: u128,
    pub table: String,
    /// `insert`, `update`, `delete` or [`OP_DDL`].
    pub op: &'static str,
    pub payload: Vec<u8>,
}

/// Oracle gives every LCR a position that is unique and identical on every replay (measured on 19c), so the id does
/// not depend on which LCRs the outbound rules or the `tables` filter let through.
pub fn message_id(position: &[u8]) -> u128 {
    let mut id = [0u8; MESSAGE_ID_BYTES];
    id.copy_from_slice(&blake3::hash(position).as_bytes()[..MESSAGE_ID_BYTES]);
    u128::from_be_bytes(id)
}

pub fn build_message(change: Change) -> Result<StagedMessage, serde_json::Error> {
    match change {
        Change::Row(row) => build_row_message(row),
        Change::Ddl(ddl) => build_ddl_message(ddl),
    }
}

/// Keys are declared in alphabetical order, which is the order the payload had when it was built as a JSON map.
#[derive(Serialize)]
struct RowEvent<'a> {
    after: Json,
    before: Json,
    op: &'a str,
    position: String,
    source_database: &'a str,
    source_time: Option<&'a str>,
    table: &'a str,
    xid: &'a str,
}

#[derive(Serialize)]
struct DdlEvent<'a> {
    command: &'a str,
    op: &'a str,
    position: String,
    source_database: &'a str,
    source_time: Option<&'a str>,
    statement: &'a str,
    table: &'a str,
    xid: &'a str,
}

fn build_row_message(row: RowChange) -> Result<StagedMessage, serde_json::Error> {
    let id = message_id(&row.position);
    let op = row.operation.as_str();
    let (before, after) = match row.operation {
        Operation::Insert => (Json::Null, columns_to_json(row.new)),
        Operation::Update => (columns_to_json(row.old), columns_to_json(row.new)),
        Operation::Delete => (columns_to_json(row.old), Json::Null),
    };
    let payload = serde_json::to_vec(&RowEvent {
        after,
        before,
        op,
        position: hex::encode_upper(&row.position),
        source_database: &row.source_database,
        source_time: row.source_time.as_deref(),
        table: &row.table,
        xid: &row.transaction_id,
    })?;
    Ok(StagedMessage {
        id,
        table: row.table,
        op,
        payload,
    })
}

fn build_ddl_message(ddl: DdlChange) -> Result<StagedMessage, serde_json::Error> {
    let id = message_id(&ddl.position);
    let payload = serde_json::to_vec(&DdlEvent {
        command: &ddl.command,
        op: OP_DDL,
        position: hex::encode_upper(&ddl.position),
        source_database: &ddl.source_database,
        source_time: ddl.source_time.as_deref(),
        statement: &ddl.statement,
        table: &ddl.table,
        xid: &ddl.transaction_id,
    })?;
    Ok(StagedMessage {
        id,
        table: ddl.table,
        op: OP_DDL,
        payload,
    })
}

fn columns_to_json(columns: Vec<Column>) -> Json {
    Json::Object(
        columns
            .into_iter()
            .map(|column| (column.name, value_to_json(column.value)))
            .collect(),
    )
}

fn value_to_json(value: Value) -> Json {
    match value {
        Value::Null | Value::Unsupported => Json::Null,
        Value::Text(text) | Value::Timestamp(text) => Json::String(text),
        Value::Number(text) => number_to_json(text),
        Value::Float(number) => {
            Number::from_f64(number).map_or_else(|| Json::String(number.to_string()), Json::Number)
        }
        Value::Binary(bytes) => Json::String(STANDARD.encode(bytes)),
    }
}

/// A JSON number only when it round-trips exactly, so a 38 digit `NUMBER` is not silently rounded.
fn number_to_json(text: String) -> Json {
    if let Ok(integer) = text.parse::<i64>() {
        return Json::Number(integer.into());
    }
    match text.parse::<f64>() {
        Ok(number) if number.to_string() == text => {
            Number::from_f64(number).map_or(Json::String(text), Json::Number)
        }
        _ => Json::String(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::testing::column;
    use serde_json::json;

    fn update_row() -> RowChange {
        RowChange {
            table: "APP.ORDERS".to_owned(),
            source_database: "PDB1".to_owned(),
            operation: Operation::Update,
            transaction_id: "10.25.831".to_owned(),
            position: vec![0xab, 0xcd],
            source_time: Some("2026-11-25T10:11:12".to_owned()),
            old: vec![
                column("ID", Value::Number("7".to_owned())),
                column("STATUS", Value::Text("NEW".to_owned())),
            ],
            new: vec![
                column("ID", Value::Number("7".to_owned())),
                column("STATUS", Value::Text("SHIPPED".to_owned())),
            ],
        }
    }

    #[test]
    fn given_positions_when_hashing_should_return_one_id_per_position() {
        assert_eq!(message_id(&[0xab, 0xcd]), message_id(&[0xab, 0xcd]));
        assert_ne!(message_id(&[0xab, 0xcd]), message_id(&[0xab, 0xce]));
    }

    #[test]
    fn given_update_row_when_building_should_carry_before_after_and_position() {
        let message = build_message(Change::Row(update_row())).expect("message");
        let event: Json = serde_json::from_slice(&message.payload).expect("json");
        assert_eq!(event["table"], "APP.ORDERS");
        assert_eq!(event["op"], "update");
        assert_eq!(event["position"], "ABCD");
        assert_eq!(event["source_database"], "PDB1");
        assert_eq!(event["xid"], "10.25.831");
        assert_eq!(event["before"]["STATUS"], "NEW");
        assert_eq!(event["after"]["STATUS"], "SHIPPED");
        assert_eq!(event["after"]["ID"], 7);
        assert_eq!(message.id, message_id(&[0xab, 0xcd]));
    }

    #[test]
    fn given_update_row_when_building_should_keep_the_payload_bytes_of_a_sorted_json_object() {
        let payload = build_message(Change::Row(update_row()))
            .expect("message")
            .payload;
        let expected = concat!(
            r#"{"after":{"ID":7,"STATUS":"SHIPPED"},"before":{"ID":7,"STATUS":"NEW"},"#,
            r#""op":"update","position":"ABCD","source_database":"PDB1","#,
            r#""source_time":"2026-11-25T10:11:12","table":"APP.ORDERS","xid":"10.25.831"}"#,
        );
        assert_eq!(String::from_utf8(payload).expect("utf8"), expected);
    }

    #[test]
    fn given_insert_and_delete_when_building_should_leave_the_missing_side_null() {
        let mut row = update_row();
        row.operation = Operation::Insert;
        let insert: Json = serde_json::from_slice(
            &build_message(Change::Row(row.clone()))
                .expect("message")
                .payload,
        )
        .expect("json");
        assert!(insert["before"].is_null());
        assert!(!insert["after"].is_null());
        row.operation = Operation::Delete;
        let delete: Json =
            serde_json::from_slice(&build_message(Change::Row(row)).expect("message").payload)
                .expect("json");
        assert!(delete["after"].is_null());
        assert!(!delete["before"].is_null());
    }

    #[test]
    fn given_ddl_when_building_should_carry_the_statement_and_a_stable_id() {
        let ddl = DdlChange {
            table: "APP.ORDERS".to_owned(),
            source_database: "PDB1".to_owned(),
            command: "ALTER TABLE".to_owned(),
            statement: "ALTER TABLE APP.ORDERS ADD (NOTE VARCHAR2(20))".to_owned(),
            transaction_id: "11.2.9".to_owned(),
            position: vec![0x01, 0xff],
            source_time: None,
        };
        let message = build_message(Change::Ddl(ddl)).expect("message");
        let event: Json = serde_json::from_slice(&message.payload).expect("json");
        assert_eq!(event["op"], "ddl");
        assert_eq!(event["command"], "ALTER TABLE");
        assert_eq!(
            event["statement"],
            "ALTER TABLE APP.ORDERS ADD (NOTE VARCHAR2(20))"
        );
        assert_eq!(event["position"], "01FF");
        assert!(event.get("before").is_none());
        assert_eq!(message.op, OP_DDL);
        assert_eq!(message.id, message_id(&[0x01, 0xff]));
        assert_eq!(event["source_database"], "PDB1");
    }

    #[test]
    fn given_oracle_numbers_when_converting_should_never_round() {
        assert_eq!(number_to_json("42".to_owned()), json!(42));
        assert_eq!(number_to_json("-7".to_owned()), json!(-7));
        assert_eq!(number_to_json("12.5".to_owned()), json!(12.5));
        assert_eq!(number_to_json("0.1".to_owned()), json!(0.1));
        assert_eq!(
            number_to_json("123456789012345678901234567890".to_owned()),
            json!("123456789012345678901234567890")
        );
        assert_eq!(
            number_to_json("0.1234567890123456789".to_owned()),
            json!("0.1234567890123456789")
        );
    }

    #[test]
    fn given_binary_and_float_when_converting_should_use_base64_and_number() {
        assert_eq!(
            value_to_json(Value::Binary(vec![0xde, 0xad, 0xbe, 0xef])),
            json!("3q2+7w==")
        );
        assert_eq!(value_to_json(Value::Float(1.5)), json!(1.5));
        assert_eq!(value_to_json(Value::Float(f64::NAN)), json!("NaN"));
        assert_eq!(value_to_json(Value::Null), Json::Null);
    }
}
