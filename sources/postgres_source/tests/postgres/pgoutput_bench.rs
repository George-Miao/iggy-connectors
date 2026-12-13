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

use std::time::{Duration, Instant};

use iggy_connector_postgres_source::PostgresSource;
use iggy_connector_sdk::{Source, source::SourceBatchResult};
use iggy_connector_testing::postgres::PostgresContainer;
use serde_json::json;

#[tokio::test]
#[ignore = "manual CDC throughput measurement with PostgreSQL"]
async fn measure_cdc_backlog_throughput_and_ack_latency() {
    const TRANSACTIONS: i64 = 512;
    const ROWS_PER_TRANSACTION: i64 = 128;
    let postgres = PostgresContainer::start_with_logical_replication()
        .await
        .unwrap();
    let pool = postgres.create_pool().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE events (id bigint PRIMARY KEY, label text, price numeric, data jsonb);
         CREATE PUBLICATION bench_events FOR TABLE events",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut sources = Vec::new();
    for backend in ["builtin", "pgoutput"] {
        let slot = format!("bench_{backend}");
        let mut config = json!({
            "connection_string": postgres.connection_string, "tables":["events"], "mode":"cdc",
            "cdc_backend":backend, "replication_slot":slot, "poll_interval":"1ms",
            "backlog_poll_interval":"0ms", "batch_size":1024
        });
        if backend == "pgoutput" {
            config["publication"] = "bench_events".into();
        }
        let mut source = PostgresSource::new(1, serde_json::from_value(config).unwrap(), None);
        source.open().await.unwrap();
        sources.push((backend, slot, source));
    }
    for transaction in 0..TRANSACTIONS {
        sqlx::query("INSERT INTO events SELECT id, repeat('x', 64), 123456789.123456, jsonb_build_object('sequence', id) FROM generate_series($1::bigint, $2::bigint) AS id")
            .bind(transaction * ROWS_PER_TRANSACTION + 1)
            .bind((transaction + 1) * ROWS_PER_TRANSACTION)
            .execute(&pool).await.unwrap();
    }
    for (backend, slot, mut source) in sources {
        let lag = || {
            sqlx::query_scalar::<_, i64>("SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), confirmed_flush_lsn)::bigint FROM pg_replication_slots WHERE slot_name=$1")
            .bind(&slot).fetch_one(&pool)
        };
        let lag_before = lag().await.unwrap();
        let start = Instant::now();
        let mut messages = 0usize;
        let mut bytes = 0usize;
        let mut times = Vec::new();
        while messages < usize::try_from(TRANSACTIONS * ROWS_PER_TRANSACTION).unwrap() {
            let begin = Instant::now();
            let batch = source.poll().await.unwrap();
            let count = batch.messages.len();
            bytes += batch
                .messages
                .iter()
                .map(|message| message.payload.len())
                .sum::<usize>();
            source
                .on_batch_result(SourceBatchResult::Ack)
                .await
                .unwrap();
            messages += count;
            if count > 0 {
                let retired = source.poll().await.unwrap();
                assert!(retired.messages.is_empty() && retired.state.is_some());
                source
                    .on_batch_result(SourceBatchResult::Ack)
                    .await
                    .unwrap();
                times.push(begin.elapsed());
            }
            assert!(
                start.elapsed() < Duration::from_secs(120),
                "CDC did not drain"
            );
        }
        let elapsed = start.elapsed();
        assert_eq!(
            messages,
            usize::try_from(TRANSACTIONS * ROWS_PER_TRANSACTION).unwrap()
        );
        let lag_after = lag().await.unwrap();
        times.sort();
        let percentile =
            |p: usize| times[(times.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.0;
        println!(
            "{backend} rows={messages} payload_bytes={bytes} batches={} seconds={:.3} rows_per_second={:.0} poll_ack_ms_p50={:.2} poll_ack_ms_p95={:.2} poll_ack_ms_p99={:.2} lag_before_bytes={lag_before} lag_after_bytes={lag_after}",
            times.len(),
            elapsed.as_secs_f64(),
            f64::from(u32::try_from(messages).unwrap()) / elapsed.as_secs_f64(),
            percentile(50),
            percentile(95),
            percentile(99)
        );
        source.close().await.unwrap();
    }
}
