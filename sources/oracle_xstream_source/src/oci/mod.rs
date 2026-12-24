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

//! A runtime-loaded binding to the Oracle Call Interface functions that `XStream` Out and the statement layer need.
//! Nothing here links against Oracle, so the crate builds without an Oracle installation. `unsafe` code sits in
//! `loader`, `connection`, `session` and `statement`.

mod checks;
mod connection;
mod install;
mod loader;
mod session;
mod statement;
mod value;

pub use install::check_configured_client;
pub use loader::Client;
pub use session::{Attach, Session};
