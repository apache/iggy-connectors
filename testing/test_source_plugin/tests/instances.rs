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

//! The plugin entry points that `source_connector!` exports, called the way the runtime calls
//! them, with every instance of the library in one map.

#![expect(
    unsafe_code,
    clippy::expect_used,
    reason = "The test calls the C entry points that the plugin exports and fails fast"
)]

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use iggy_connector_sdk::LogCallback;
use iggy_connector_sdk::source::{SendCallback, SourceBatchResult};

// Linked for the entry points that it exports, which no Rust path names.
extern crate iggy_connector_test_source_plugin;

unsafe extern "C" {
    fn iggy_source_open(
        id: u32,
        config_ptr: *const u8,
        config_len: usize,
        state_ptr: *const u8,
        state_len: usize,
        log_callback: LogCallback,
    ) -> i32;
    fn iggy_source_handle_v2(id: u32, callback: SendCallback) -> i32;
    fn iggy_source_batch_result(id: u32, batch_id: u64, result: u8) -> i32;
    fn iggy_source_close(id: u32) -> i32;
}

const SLOW_CALL: Duration = Duration::from_secs(3);
/// Enough ids that some share a part of the instance map with the slow one, on any number of
/// CPUs that a test host has.
const OTHER_INSTANCES: u32 = 256;
const BATCH_BUDGET: Duration = Duration::from_secs(10);

/// The batch that each instance sent last and still waits for, by instance id.
static SENT_BATCHES: LazyLock<Mutex<HashMap<u32, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

const extern "C" fn discard_log(
    _level: u8,
    _target_ptr: *const u8,
    _target_len: usize,
    _message_ptr: *const u8,
    _message_len: usize,
) {
}

extern "C" fn record_batch(id: u32, batch_id: u64, _messages_ptr: *const u8, _len: usize) -> i32 {
    let _previous = SENT_BATCHES
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(id, batch_id);
    0
}

fn open(id: u32, config: &str) -> i32 {
    unsafe {
        iggy_source_open(
            id,
            config.as_ptr(),
            config.len(),
            std::ptr::null(),
            0,
            discard_log,
        )
    }
}

fn start(id: u32, config: &str) {
    assert_eq!(open(id, config), 0, "source {id} should open");
    assert_eq!(
        unsafe { iggy_source_handle_v2(id, record_batch) },
        0,
        "source {id} should start"
    );
}

fn wait_for_batch(id: u32) -> u64 {
    let deadline = Instant::now() + BATCH_BUDGET;
    loop {
        if let Some(batch_id) = SENT_BATCHES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&id)
        {
            return *batch_id;
        }
        assert!(Instant::now() < deadline, "source {id} sent no batch");
        thread::sleep(Duration::from_millis(5));
    }
}

fn acknowledge(id: u32, batch_id: u64) -> i32 {
    unsafe { iggy_source_batch_result(id, batch_id, SourceBatchResult::Ack as u8) }
}

#[test]
fn given_a_source_in_a_long_batch_result_when_other_sources_open_and_close_should_not_wait_for_it()
{
    const SLOW_ID: u32 = 1;
    let slow_config = format!(r#"{{"batch_result_delay_ms": {}}}"#, SLOW_CALL.as_millis());
    start(SLOW_ID, &slow_config);
    let batch_id = wait_for_batch(SLOW_ID);
    let slow = thread::spawn(move || acknowledge(SLOW_ID, batch_id));
    thread::sleep(Duration::from_millis(500));

    let started = Instant::now();
    for id in (SLOW_ID + 1)..=(SLOW_ID + OTHER_INSTANCES) {
        assert_eq!(open(id, "{}"), 0, "source {id} should open");
        assert_eq!(
            unsafe { iggy_source_close(id) },
            0,
            "source {id} should close"
        );
    }
    let elapsed = started.elapsed();

    assert!(
        elapsed < SLOW_CALL / 2,
        "the opens and closes of other sources should not wait for the result of source {SLOW_ID}, took {elapsed:?}"
    );
    assert!(
        !slow.is_finished(),
        "the slow result should still run, so the opens and closes ran beside it"
    );
    assert_eq!(slow.join().expect("the result should return"), 0);
    assert_eq!(unsafe { iggy_source_close(SLOW_ID) }, 0);
}
