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

//! The plugin entry points that `sink_connector!` exports, called the way the runtime calls
//! them, with every instance of the library in one map.

#![expect(
    unsafe_code,
    clippy::expect_used,
    reason = "The test calls the C entry points that the plugin exports and fails fast"
)]

use std::thread;
use std::time::{Duration, Instant};

use iggy_connector_sdk::{LogCallback, MessagesMetadata, RawMessages, Schema, TopicMetadata};

// Linked for the entry points that it exports, which no Rust path names.
extern crate iggy_connector_test_plugin;

unsafe extern "C" {
    fn iggy_sink_open(
        id: u32,
        config_ptr: *const u8,
        config_len: usize,
        log_callback: LogCallback,
    ) -> i32;
    fn iggy_sink_consume(
        id: u32,
        topic_meta_ptr: *const u8,
        topic_meta_len: usize,
        messages_meta_ptr: *const u8,
        messages_meta_len: usize,
        messages_ptr: *const u8,
        messages_len: usize,
    ) -> i32;
    fn iggy_sink_close(id: u32) -> i32;
}

const BUSY_ID: u32 = 1;
const CONSUME_DELAY: Duration = Duration::from_secs(5);
/// Enough ids that some share a part of the instance map with the busy one, on any number of
/// CPUs that a test host has.
const OTHER_INSTANCES: u32 = 1024;

const extern "C" fn discard_log(
    _level: u8,
    _target_ptr: *const u8,
    _target_len: usize,
    _message_ptr: *const u8,
    _message_len: usize,
) {
}

fn open(id: u32, config: &str) -> i32 {
    unsafe { iggy_sink_open(id, config.as_ptr(), config.len(), discard_log) }
}

fn consume(id: u32) -> i32 {
    let topic_meta = postcard::to_allocvec(&TopicMetadata {
        stream: "test_stream".to_owned(),
        topic: "test_topic".to_owned(),
    })
    .expect("serialize the topic metadata");
    let messages_meta = postcard::to_allocvec(&MessagesMetadata {
        partition_id: 0,
        current_offset: 0,
        schema: Schema::Json,
    })
    .expect("serialize the messages metadata");
    let messages = postcard::to_allocvec(&RawMessages {
        schema: Schema::Json,
        messages: Vec::new(),
    })
    .expect("serialize the messages");
    unsafe {
        iggy_sink_consume(
            id,
            topic_meta.as_ptr(),
            topic_meta.len(),
            messages_meta.as_ptr(),
            messages_meta.len(),
            messages.as_ptr(),
            messages.len(),
        )
    }
}

#[test]
fn given_a_sink_in_a_long_consume_when_other_sinks_open_and_close_should_not_wait_for_it() {
    let busy_config = format!(r#"{{"consume_delay_ms": {}}}"#, CONSUME_DELAY.as_millis());
    assert_eq!(open(BUSY_ID, &busy_config), 0, "the busy sink should open");
    let busy = thread::spawn(|| consume(BUSY_ID));
    // The consume runs once the plugin logs it, which it does not report to the caller.
    thread::sleep(Duration::from_millis(500));

    let started = Instant::now();
    for id in (BUSY_ID + 1)..=(BUSY_ID + OTHER_INSTANCES) {
        assert_eq!(open(id, "{}"), 0, "sink {id} should open");
        assert_eq!(unsafe { iggy_sink_close(id) }, 0, "sink {id} should close");
    }
    let elapsed = started.elapsed();
    assert!(
        elapsed < CONSUME_DELAY / 2,
        "the opens and closes of other sinks should not wait for the consume of sink {BUSY_ID}, took {elapsed:?}"
    );
    assert!(
        !busy.is_finished(),
        "the busy sink should still consume, so the opens and closes ran beside it"
    );

    assert_eq!(busy.join().expect("the consume should return"), 0);
    assert_eq!(unsafe { iggy_sink_close(BUSY_ID) }, 0);
}
