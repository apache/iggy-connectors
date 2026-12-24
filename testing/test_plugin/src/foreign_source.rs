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

//! The source entry points of a plugin of another plugin interface version.
//!
//! They are written by hand, because `source_connector!` always reports the version of the SDK
//! it comes from. The source accepts every call and never sends a batch.

#![expect(
    unsafe_code,
    reason = "A plugin exports its entry points under their unmangled names"
)]

use std::ffi::c_char;

use iggy_connector_sdk::source::SendCallback;
use iggy_connector_sdk::{LogCallback, PLUGIN_INTERFACE_VERSION};

/// The plugin interface version that this source reports, one that the SDK does not implement.
pub const FOREIGN_INTERFACE_VERSION: u32 = PLUGIN_INTERFACE_VERSION + 1;

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_open(
    _id: u32,
    _config_ptr: *const u8,
    _config_len: usize,
    _state_ptr: *const u8,
    _state_len: usize,
    _log_callback: LogCallback,
) -> i32 {
    0
}

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_handle_v2(_id: u32, _callback: SendCallback) -> i32 {
    0
}

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_batch_result(_id: u32, _batch_id: u64, _result: u8) -> i32 {
    -1
}

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_close(_id: u32) -> i32 {
    0
}

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_version() -> *const c_char {
    c"0.0.1".as_ptr()
}

#[unsafe(no_mangle)]
const extern "C" fn iggy_source_interface_version() -> u32 {
    FOREIGN_INTERFACE_VERSION
}
