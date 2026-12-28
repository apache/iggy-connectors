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

pub mod sink;
pub mod source;

use crate::error::RuntimeError;
use std::future::Future;

/// Runs `work` in a task of its own and waits for it, so that a caller that stops waiting, such
/// as an HTTP request whose client disconnected, does not cancel it halfway.
pub async fn run_detached<T: Send + 'static>(
    work: impl Future<Output = Result<T, RuntimeError>> + Send + 'static,
) -> Result<T, RuntimeError> {
    tokio::spawn(work)
        .await
        .map_err(|error| RuntimeError::TaskFailed(error.to_string()))?
}

/// Runs a synchronous plugin FFI call off the Tokio scheduler worker when on a
/// multi-threaded runtime so a stalled plugin call cannot starve signal handling
/// when `TOKIO_WORKER_THREADS=1`.
pub fn block_in_place_if_multi_thread<R>(f: impl FnOnce() -> R) -> R {
    if matches!(
        tokio::runtime::Handle::try_current().map(|handle| handle.runtime_flavor()),
        Ok(tokio::runtime::RuntimeFlavor::MultiThread)
    ) {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}
