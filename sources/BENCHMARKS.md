<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Source connector benchmarks

## Purpose

This benchmark framework measures source connector polling through the public `Source::poll()` API. It is intended to compare how source polling behaves with different batch sizes
and record shapes. Fixture creation and source initialization happen before the timed interval.

The benchmark code lives outside production source modules. It does not need access to connector-private functions or changes to a connector's production implementation. Each
connector package provides a small adapter that builds its fixture and calls the shared runner.

## Shared runner

The common implementation is feature-gated in `testing/src/benchmark.rs` and exported as `iggy_connector_testing::benchmark`. Enable the `benchmark` feature on a package's
`iggy_connector_testing` dev-dependency to use it. This feature also enables the SDK `Source` trait dependency, Criterion, and benchmark-only fixture code without adding them
to regular testing-library consumers.

The runner currently defines four fixture shapes and three batch sizes:

| Fixture shape | Contents |
| --- | --- |
| `Flat` | A small object with scalar fields |
| `Nested` | Nested objects and arrays |
| `Wide` | An object with 199 scalar fields plus an `id` |
| `LargeTextBinary` | A 1 KiB text value and a 1 KiB binary value, represented as base64 in the generated JSON fixture |

The batch sizes are 1,000, 10,000, and 100,000 records. `BenchmarkFixture` exposes the
selected shape, batch size, a generated record by index, estimated bytes per record, and
total estimated fixture bytes. A source adapter may use these records directly or map them to its backend's fixture format.

`benchmark_source` accepts a Criterion instance, Tokio runtime, source label, fixture, and
reference to any implementation of the SDK `Source` trait. The shared runner owns the repeated
benchmark loop: it starts the timer, calls `Source::poll()`, stops the timer as soon as polling
returns, black-boxes the result, then sends a NACK outside the timed interval. This gives every
adapter the same public processing boundary and reset behavior. The runner also owns the Criterion
groups for records per second and estimated fixture JSON bytes per second, plus the observed
per-poll p50 and p99 reporting.

In short, all sources share fixture shapes and batch sizes, the polling/timing/NACK
lifecycle, Criterion iteration and throughput reporting, and percentile calculation. Each source adapter only prepares its backend-specific fixture, constructs/configures the
source, opens it, passes it to `benchmark_source`, and closes it. If a source cannot safely repeat the same input after a NACK, the adapter must arrange an equivalent reset outside the timed poll interval.

The p50/p99 collector sees polls executed during both Criterion warm-up and measurement. Criterion's own time and throughput estimates are based on its statistical measurement
samples. The byte throughput is an estimate derived from JSON-serialized fixture records; it is not a count of database wire bytes or final encoded Iggy message bytes.

## PostgreSQL adapter

The first adapter is `sources/postgres_source/benches/postgres_source.rs`, registered as
the `postgres_source` Cargo benchmark target. It uses the existing `PostgresContainer` testing fixture and starts one temporary PostgreSQL container for a run.

For each shape, the adapter creates a table whose columns match the fixture. The flat fixture maps its 10 scalar fields, including the tracking `id`, to PostgreSQL scalar
columns. The wide fixture maps all 200 fields to scalar columns, so polling exercises conversion for each column instead of decoding one JSONB document. The nested fixture
stores its nested value as JSONB. The large text/binary fixture stores text as `TEXT` and
decodes the base64 value into `BYTEA`. It seeds 100,000 rows before starting the benchmarks, using insert chunks sized to stay within PostgreSQL's bind-parameter limit. It
then opens `PostgresSource` with polling mode, a zero poll interval, and the current benchmark batch size.

The shared runner starts an `Instant` immediately before `source.poll()` and reads elapsed time
immediately after that future returns. It passes the returned batch to `black_box` so the compiler
cannot discard it, then sends a NACK so the source resets its candidate offset and the next poll
reads the same rows. PostgreSQL-specific setup remains in this adapter: container startup, table
creation, inserts, source configuration/open, and close. Those steps and the shared NACK are
outside the measured poll interval. Container teardown runs inside the Tokio runtime context.

The measured interval includes the work performed by this source's public poll path: the query, row decoding, message construction, and candidate state serialization. It does not include the runtime's delivery of messages to Iggy or its handling of the batch result.

## Reading the measurements

Each fixture and batch size has two Criterion results. The `records` group reports throughput in elements per second, where one element is one input record. The `bytes` group reports throughput using the fixture's estimated JSON size. It runs the poll again to measure that group, so these are two independent measurement runs of the same case.

Criterion's `time: [low estimate high]` line is its confidence interval and central
estimate for the time per benchmark iteration. In this runner, one iteration invokes one
source poll, so this is the estimated time to poll one batch at the selected batch size.
The confidence interval reflects variation in the collected samples; it is not a guaranteed
range for every future poll.

The runner also prints `batch p50` and `p99` after the `records` group. These are percentiles of individual poll durations observed by the adapter: p50 is the median, and
p99 is the value at or below which 99% of those observed polls fell. The collector currently includes Criterion warm-up polls as well as its measurement polls. Treat p99 as
descriptive, especially in short runs with relatively few observed polls.

The `change` line compares the current run with Criterion's saved previous result for the same
benchmark. Its three percentages are the lower bound, estimated difference, and upper bound of the
change. For the `time` group, a negative percentage means the poll got faster relative to that
saved result; a positive percentage means it got slower. Throughput moves in the opposite
direction. The `p` value indicates how much evidence Criterion found for a difference rather than
random variation. A message such as `No change in performance detected` means the run did not
provide enough evidence to call a change; it does not prove the two runs are identical. Background
load, container performance, and sample count can all affect the comparison.

## Running the PostgreSQL benchmark

Docker must be available because the adapter starts a temporary PostgreSQL container. Run the full matrix with Criterion's defaults:

```bash
cargo bench -p iggy_connector_postgres_source --bench postgres_source
```

The full default run can take a long time. Criterion uses 100 samples by default, and each
sample of the 100,000-row wide fixture is itself expensive. For a quicker, directional run across the matrix, lower the sample count and target time:

```bash
cargo bench -p iggy_connector_postgres_source --bench postgres_source -- \
  --sample-size 10 --warm-up-time 0.5 --measurement-time 1
```

Criterion requires a sample size of at least 10. Measurement time is a target, not a hard
timeout: when one poll takes longer, Criterion still completes the requested samples. The warm-up and measurement periods execute polls, but fixture generation remains outside both.

To select only the 1,000-record flat case, use a regex filter anchored at the end. Without `$`, `1000` also matches `10000` and `100000`:

```bash
cargo bench -p iggy_connector_postgres_source --bench postgres_source -- \
  'postgres_source/flat/1000$' \
  --sample-size 10 --warm-up-time 0.5 --measurement-time 1
```

The adapter starts PostgreSQL, seeds the selected shape, and opens its source only after
Criterion selects a benchmark. Batch sizes for the same shape reuse the seeded table.
Each benchmark reports records per second and bytes per second from the same samples.
Reports and saved comparison data are written under `target/criterion`.

Criterion's `change` section compares the current run with the previous saved result for that benchmark. A named baseline can be saved with `--save-baseline NAME` and selected for
comparison with `--baseline NAME`. Keep the machine load and benchmark settings similar when comparing results. Short samples are useful for checking that a benchmark runs, but
should be treated as directional rather than as strong evidence of a small performance change.

To check that the benchmark target compiles without starting Docker:

```bash
cargo check -p iggy_connector_postgres_source --bench postgres_source
```

## Adding another source

Each source has different fixture and reset requirements, so the adapter is source-specific while the fixture model and reporting remain shared.

1. Add a `[[bench]]` target with `harness = false` to the source package's `Cargo.toml`,
add Criterion as a dev-dependency, and enable the `benchmark` feature on its `iggy_connector_testing` dev-dependency.
2. Add a file under that package's `benches/` directory. Build the source's fixture using
the shared `FixtureShape` and `BATCH_SIZES`, or map `BenchmarkFixture::record(index)` into the source's native fixture format.
3. Prepare the upstream data before the timed section. Start any container or local test
service, seed the required number of rows/messages, construct the source, and call its public `open()` method first.
4. Call `benchmark_source` for each shape and batch size with a closure that prepares and
returns the opened source. Criterion invokes that closure only for a selected case. The
shared runner times `Source::poll()`, consumes its result, and sends a NACK outside the timer.
5. Ensure each source restores equivalent work after `on_batch_result(Nack)`, because the
shared runner sends a NACK after every measured poll. For a read-only source, rows can remain
unchanged. If the source consumes input in a way that NACK cannot restore, reset or recreate
equivalent fixture state outside the timed interval.
6. Close the source and upstream fixture after measurement. Keep all source-specific setup and teardown in the benchmark adapter, not in production connector code.

The shared runner targets the public SDK `Source` interface, so source-specific differences do not require production hooks or benchmark traits. If a new record shape is generally
useful, add it once in `testing/src/benchmark.rs` so all adapters can reuse it. Backend-specific fixture encoding and setup stay in the adapter.
