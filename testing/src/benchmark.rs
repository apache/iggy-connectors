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

use std::hint::black_box;
use std::time::{Duration, Instant};

use base64::Engine;
use criterion::{BenchmarkId, Criterion, Throughput};
use iggy_connector_sdk::{Source, source::SourceBatchResult};
use serde_json::{Map, Value, json};
use tokio::runtime::Runtime;

const LARGE_VALUE_BYTES: usize = 1024;

pub const BATCH_SIZES: [usize; 3] = [1_000, 10_000, 100_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FixtureShape {
    Flat,
    Nested,
    Wide,
    LargeTextBinary,
}

impl FixtureShape {
    pub const ALL: [Self; 4] = [Self::Flat, Self::Nested, Self::Wide, Self::LargeTextBinary];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Flat => "flat",
            Self::Nested => "nested",
            Self::Wide => "wide",
            Self::LargeTextBinary => "large_text_binary",
        }
    }
}

#[derive(Debug, Clone)]
pub struct BenchmarkFixture {
    shape: FixtureShape,
    batch_size: usize,
    record: Value,
    bytes_per_record: u64,
}

impl BenchmarkFixture {
    pub fn new(shape: FixtureShape, batch_size: usize) -> Self {
        let record = fixture_record(shape);
        let bytes_per_record = serde_json::to_vec(&record)
            .map(|bytes| bytes.len() as u64)
            .unwrap_or_default();

        Self {
            shape,
            batch_size,
            record,
            bytes_per_record,
        }
    }

    pub const fn shape(&self) -> FixtureShape {
        self.shape
    }

    pub const fn batch_size(&self) -> usize {
        self.batch_size
    }

    pub const fn bytes_per_record(&self) -> u64 {
        self.bytes_per_record
    }

    pub fn record(&self, index: usize) -> Value {
        let mut record = self.record.clone();
        if let Some(fields) = record.as_object_mut() {
            fields.insert("id".to_string(), Value::from(index as u64));
        }
        record
    }

    pub const fn total_bytes(&self) -> u64 {
        self.bytes_per_record * self.batch_size as u64
    }
}

pub fn benchmark_source<S>(
    criterion: &mut Criterion,
    runtime: &Runtime,
    source_name: &str,
    fixture: &BenchmarkFixture,
    source_factory: impl FnOnce() -> S,
) where
    S: Source,
{
    let benchmark_id = BenchmarkId::new(fixture.shape.name(), fixture.batch_size);
    let mut group = criterion.benchmark_group(source_name);
    group.throughput(Throughput::ElementsAndBytes {
        elements: fixture.batch_size as u64,
        bytes: fixture.total_bytes(),
    });
    let mut source = None;
    let mut source_factory = Some(source_factory);
    let mut samples = Vec::new();
    group.bench_function(benchmark_id, |bencher| {
        if source.is_none() {
            source = Some(source_factory
                .take()
                .expect("Criterion invokes each benchmark setup at least once")(
            ));
        }
        bencher.iter_custom(|iterations| {
            run_iterations(
                runtime,
                iterations,
                source
                    .as_ref()
                    .expect("source is initialized before the benchmark runs"),
                fixture.batch_size,
                Some(&mut samples),
            )
        });
    });
    group.finish();
    report_latency_percentiles(source_name, fixture, &mut samples);
    if let Some(mut source) = source {
        runtime
            .block_on(source.close())
            .unwrap_or_else(|error| panic!("source benchmark close failed: {error}"));
    }
}

fn run_iterations<S>(
    runtime: &Runtime,
    iterations: u64,
    source: &S,
    expected_batch_size: usize,
    mut samples: Option<&mut Vec<Duration>>,
) -> Duration
where
    S: Source,
{
    runtime.block_on(async {
        let mut elapsed = Duration::ZERO;
        for _ in 0..iterations {
            let started = Instant::now();
            let polled = source.poll().await;
            let batch_elapsed = started.elapsed();
            let messages =
                polled.unwrap_or_else(|error| panic!("source benchmark poll failed: {error}"));
            assert_eq!(
                messages.messages.len(),
                expected_batch_size,
                "source benchmark poll returned an unexpected batch size"
            );
            black_box(messages);
            source
                .on_batch_result(SourceBatchResult::Nack)
                .await
                .unwrap_or_else(|error| panic!("source benchmark NACK failed: {error}"));

            elapsed += batch_elapsed;
            if let Some(samples) = samples.as_deref_mut() {
                samples.push(batch_elapsed);
            }
        }
        elapsed
    })
}

fn report_latency_percentiles(
    source_name: &str,
    fixture: &BenchmarkFixture,
    samples: &mut [Duration],
) {
    if samples.is_empty() {
        return;
    }
    samples.sort_unstable();
    let p50 = latency_percentile(samples, 50);
    let p99 = latency_percentile(samples, 99);

    eprintln!(
        "{source_name}/{}/{}/latency: batch p50={p50:?}, p99={p99:?} ({} measured polls)",
        fixture.shape.name(),
        fixture.batch_size,
        samples.len(),
    );
}

fn latency_percentile(sorted_samples: &[Duration], percentile: usize) -> Duration {
    let index = (percentile * sorted_samples.len())
        .div_ceil(100)
        .saturating_sub(1);
    sorted_samples[index]
}

fn fixture_record(shape: FixtureShape) -> Value {
    match shape {
        FixtureShape::Flat => json!({
            "id": 0,
            "name": "fixture-record",
            "enabled": true,
            "count": 42,
            "ratio": 3.5,
            "category": "benchmark",
            "active": false,
            "score": 9001,
            "region": "north",
            "sequence": 7,
        }),
        FixtureShape::Nested => json!({
            "id": 0,
            "event": {
                "account": {
                    "profile": {
                        "name": "fixture-record",
                        "labels": ["alpha", "beta", "gamma"],
                        "measurements": [1, 2, 3, 4],
                    },
                    "active": true,
                },
                "attributes": [
                    {"key": "region", "value": "north"},
                    {"key": "tier", "value": "gold"},
                ],
            },
        }),
        FixtureShape::Wide => {
            let mut fields = Map::new();
            fields.insert("id".to_string(), Value::from(0));
            for index in 1..200 {
                fields.insert(format!("f{index}"), Value::from((index % 10) as u64));
            }
            Value::Object(fields)
        }
        FixtureShape::LargeTextBinary => {
            let mut fields = Map::new();
            fields.insert("id".to_string(), Value::from(0));
            fields.insert(
                "text_value".to_string(),
                Value::String("t".repeat(LARGE_VALUE_BYTES)),
            );
            let binary = vec![0x5a; LARGE_VALUE_BYTES];
            let encoded = base64::engine::general_purpose::STANDARD.encode(binary);
            fields.insert("binary_value".to_string(), Value::String(encoded));
            Value::Object(fields)
        }
    }
}
