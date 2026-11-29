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

use criterion::{BatchSize, BenchmarkGroup, BenchmarkId, Criterion, Throughput};
use std::cell::RefCell;
use std::time::{Duration, Instant};

pub struct SourceBenchmarkResult {
    pub source: String,
    pub shape: String,
    pub batch_size: usize,
    pub records_per_sec: f64,
    pub mb_per_sec: f64,
    pub p50: Duration,
    pub p99: Duration,
}

pub fn bench_source_group<Row, F>(
    criterion: &mut Criterion,
    group_name: &str,
    batch_size: usize,
    bytes_per_record: usize,
    rows: &[Row],
    convert: F,
) -> SourceBenchmarkResult
where
    F: Fn(&Row) + Copy,
{
    let durations = RefCell::new(Vec::new());
    let mut group = criterion.benchmark_group(group_name.to_string());
    group.throughput(Throughput::Elements(batch_size as u64));
    group.throughput(Throughput::Bytes((batch_size * bytes_per_record) as u64));
    group.bench_function(BenchmarkId::from_parameter(batch_size), |b| {
        b.iter_batched(
            || rows,
            |rows| {
                let start = Instant::now();
                for row in rows {
                    criterion::black_box(convert(row));
                }
                durations.borrow_mut().push(start.elapsed());
            },
            BatchSize::SmallInput,
        )
    });
    group.finish();

    let durations = durations.borrow();
    let mut sorted = durations.clone();
    sorted.sort();
    let avg_duration = average(&sorted);
    let records_per_sec = batch_size as f64 / avg_duration.as_secs_f64();
    let mb_per_sec = (batch_size * bytes_per_record) as f64 / (1024.0 * 1024.0) / avg_duration.as_secs_f64();
    let p50 = percentile(&sorted, 50.0);
    let p99 = percentile(&sorted, 99.0);

    SourceBenchmarkResult {
        source: group_name.split('/').next().unwrap_or("").to_string(),
        shape: group_name.split('/').nth(1).unwrap_or("").to_string(),
        batch_size,
        records_per_sec,
        mb_per_sec,
        p50,
        p99,
    }
}

fn average(durations: &[Duration]) -> Duration {
    if durations.is_empty() {
        return Duration::from_nanos(0);
    }
    let total_ns: u64 = durations.iter().map(|d| d.as_nanos() as u64).sum();
    Duration::from_nanos(total_ns / durations.len() as u64)
}

fn percentile(durations: &[Duration], p: f64) -> Duration {
    if durations.is_empty() {
        return Duration::from_nanos(0);
    }
    let idx = ((durations.len() as f64 - 1.0) * p / 100.0).round() as usize;
    durations[idx]
}