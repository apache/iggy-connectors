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

use std::time::Duration;

mod container;
mod failure;
mod sink;

/// One wait budget for every poll in this suite: 30s, long enough for a
/// restarted sink to reopen and redeliver on a slow runner.
pub const POLL_ATTEMPTS: usize = 300;
pub const POLL_INTERVAL: Duration = Duration::from_millis(100);

pub use container::OpenSearchOps;
pub use failure::OpenSearchFailureFixture;
pub use sink::{
    OpenSearchAliasSinkFixture, OpenSearchAtLeastOnceSinkFixture, OpenSearchIdFieldSinkFixture,
    OpenSearchSinkFixture, SINK_CONSUMER_GROUP,
};
