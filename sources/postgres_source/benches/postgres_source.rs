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

use criterion::{criterion_group, criterion_main, Criterion};
use iggy_common::Utc;
use iggy_connector_postgres_source::benchmark::{
    convert_row_to_produced_message, SourceRow, SourceRowColumn, SourceRowConversionConfig,
};
use iggy_connector_postgres_source::PayloadFormat;
use iggy_connector_testing::source_benchmark::bench_source_group;
use serde_json::json;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    Flat,
    Nested,
    Wide,
    LargeValues,
}

fn col(name: &str, value: serde_json::Value) -> SourceRowColumn {
    SourceRowColumn {
        name: name.to_string(),
        value,
    }
}

fn source_config(_shape: Shape) -> SourceRowConversionConfig {
    SourceRowConversionConfig {
        table_name: "benchmark_table".to_string(),
        payload_column: None,
        payload_format: PayloadFormat::Json,
        snake_case_columns: false,
        include_metadata: true,
    }
}

fn generate_row(shape: Shape, index: usize) -> SourceRow {
    match shape {
        Shape::Flat => {
            let columns = vec![
                col("id", json!(index)),
                col("name", json!(format!("user_{index}"))),
                col("count", json!(index as u64 * 10)),
                col("amount", json!(index as f64 * 1.5)),
                col("active", json!(index % 2 == 0)),
                col("timestamp", json!(index as i64)),
                col("field_6", json!(format!("string_{index}"))),
                col("field_7", json!(vec![index, index + 1])),
                col("field_8", json!({"key": index})),
                col("field_9", json!(null)),
            ];
            SourceRow { columns, extracted_payload: None }
        }
        Shape::Nested => {
            let columns = vec![
                col("id", json!(index)),
                col("name", json!(format!("nested_{index}"))),
                col("nested", json!({
                    "level1": {
                        "level2": {
                            "level3": [
                                {"tag": "a", "values": [1, 2, 3]},
                                {"tag": "b", "values": [4, 5]}
                            ]
                        }
                    }
                })),
            ];
            SourceRow { columns, extracted_payload: None }
        }
        Shape::Wide => {
            let mut columns = Vec::with_capacity(200);
            for field_index in 0..200 {
                let value = if field_index % 3 == 0 {
                    json!(index + field_index)
                } else if field_index % 3 == 1 {
                    json!(format!("field_{field_index}_{index}"))
                } else {
                    json!(true)
                };
                columns.push(col(&format!("field_{field_index}"), value));
            }
            SourceRow { columns, extracted_payload: None }
        }
        Shape::LargeValues => {
            let large_text = "x".repeat(10_000);
            let large_binary_hex = "ab".repeat(5_000); // 10KB hex text
            let columns = vec![
                col("id", json!(index)),
                col("large_text", json!(large_text)),
                col("large_binary", json!(large_binary_hex)),
            ];
            SourceRow { columns, extracted_payload: None }
        }
    }
}

fn generate_rows(shape: Shape, count: usize) -> Vec<SourceRow> {
    (0..count).map(|i| generate_row(shape, i)).collect()
}

fn estimate_bytes_per_record(
    rows: &[SourceRow],
    config: &SourceRowConversionConfig,
    now: iggy_common::DateTime<Utc>,
) -> usize {
    let sample_size = rows.len().min(10);
    if sample_size == 0 {
        return 0;
    }
    let total_bytes: usize = rows[..sample_size]
        .iter()
        .map(|row| convert_row_to_produced_message(row, config, now).unwrap().payload.len())
        .sum();
    (total_bytes as f64 / sample_size as f64).round() as usize
}

fn bench_postgres_source(c: &mut Criterion) {
    let batch_sizes = [1_000usize, 10_000, 100_000];
    let shapes = [
        (Shape::Flat, "flat"),
        (Shape::Nested, "nested"),
        (Shape::Wide, "wide"),
        (Shape::LargeValues, "large_values"),
    ];

    let mut results = Vec::new();

    for (shape, shape_name) in shapes {
        let config = source_config(shape);
        let now = Utc::now();
        for batch_size in batch_sizes {
            let rows = generate_rows(shape, batch_size);
            let bytes_per_record = estimate_bytes_per_record(&rows, &config, now);
            let group_name = format!("postgres_source/{shape_name}");
            let result = bench_source_group(
                c,
                &group_name,
                batch_size,
                bytes_per_record,
                &rows,
                |row| convert_row_to_produced_message(row, &config, now).unwrap(),
            );
            results.push(result);
        }
    }

    println!("\n## Benchmark Results (markdown table)\n");
    println!("| Source | Shape | Batch Size | records/s | MB/s | p50 | p99 |");
    println!("|--------|-------|------------|----------:|-----:|-----|-----|");
    for result in results {
        println!(
            "| {} | {} | {} | {:.2} | {:.2} | {:?} | {:?} |",
            result.source,
            result.shape,
            result.batch_size,
            result.records_per_sec,
            result.mb_per_sec,
            result.p50,
            result.p99,
        );
    }
}

criterion_group!(benches, bench_postgres_source);
criterion_main!(benches);