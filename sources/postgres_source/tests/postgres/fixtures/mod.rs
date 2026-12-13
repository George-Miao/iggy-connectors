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

use iggy_connector_testing::TestMessage;
use sqlx::{Pool, Postgres};

mod cdc;
mod source;

pub use cdc::{PostgresSourceCdcFixture, PostgresSourceCdcSlowPollFixture};
pub use iggy_connector_testing::postgres::{PostgresOps, PostgresSourceOps};
pub use source::{
    PostgresSourceByteaFixture, PostgresSourceDeleteFixture, PostgresSourceDeleteSlowPollFixture,
    PostgresSourceJsonFixture, PostgresSourceJsonbFixture, PostgresSourceMarkFixture,
    PostgresSourceNonUniqueCleanupFixture, PostgresSourceNonUniqueTrackingFixture,
    PostgresSourceNumericTrackingFixture, PostgresSourceTextKeyFixture,
};

async fn insert_message(pool: &Pool<Postgres>, table: &str, row: &TestMessage) {
    let id = i32::try_from(row.id).unwrap();
    let tag = format!("{:<10}", format!("tag_{id}"));
    let query = format!(
        "INSERT INTO {table} (id, name, count, amount, active, timestamp, tag) VALUES ($1, $2, $3, $4, $5, $6, $7)"
    );
    sqlx::query(sqlx::AssertSqlSafe(query))
        .bind(id)
        .bind(&row.name)
        .bind(i32::try_from(row.count).unwrap())
        .bind(row.amount)
        .bind(row.active)
        .bind(row.timestamp)
        .bind(tag)
        .execute(pool)
        .await
        .unwrap_or_else(|e| panic!("Failed to insert row: {e}"));
}
