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

//! In-process fake of the Databricks surfaces the sink uses:
//!
//! - REST, served by axum: the workspace OAuth token endpoint and the Unity
//!   Catalog table lookup, returning a configurable column list.
//! - gRPC `databricks.zerobus.Zerobus/InsertRecords`, served by tonic. No
//!   server stubs are published for this service, so the routing and the two
//!   prost messages below are written by hand from `zerobus_service.proto`.
//!
//! Each `InsertRecords` call takes the next scripted failure, or else rejects
//! a field that the table has no column for, as Zerobus does by default. Every
//! call is recorded with its rows, so tests can assert on exactly what the
//! sink sent.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::{BoxFuture, Context, Poll, Service, http};
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Code, Status};
use tonic_prost::ProstCodec;

pub const CLIENT_ID: &str = "fake-client";
pub const CLIENT_SECRET: &str = "fake-secret";
const INSERT_RECORDS: &str = "/databricks.zerobus.Zerobus/InsertRecords";

/// `InsertRecordsRequest` of `zerobus_service.proto`.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct InsertRecordsRequest {
    #[prost(string, optional, tag = "1")]
    pub table_name: Option<String>,
    #[prost(bytes = "vec", optional, tag = "3")]
    pub records_json: Option<Vec<u8>>,
}

/// `InsertRecordsResponse` of `zerobus_service.proto`. Success or failure is
/// carried by the gRPC status.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct InsertRecordsResponse {}

/// One `InsertRecords` call as the fake saw it.
#[derive(Debug, Clone)]
pub struct ReceivedInsert {
    pub table_name: Option<String>,
    pub authorization: Option<String>,
    pub rows: Vec<Map<String, Value>>,
    pub stored: bool,
}

#[derive(Debug, Default)]
struct FakeState {
    columns: Mutex<Vec<String>>,
    hide_columns: AtomicBool,
    tokens_issued: AtomicU64,
    token_retry_after: Mutex<Option<u64>>,
    script: Mutex<VecDeque<Code>>,
    inserts: Mutex<Vec<ReceivedInsert>>,
}

pub struct FakeDatabricks {
    pub workspace_url: String,
    pub zerobus_endpoint: String,
    state: Arc<FakeState>,
}

impl FakeDatabricks {
    /// Start both servers with a table that has `columns`.
    pub async fn start(columns: &[&str]) -> Self {
        let state = Arc::new(FakeState::default());
        *state.columns.lock().unwrap() = columns.iter().map(|c| (*c).to_owned()).collect();

        let rest = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest.local_addr().unwrap();
        let router = Router::new()
            .route("/oidc/v1/token", post(token))
            .route("/api/2.1/unity-catalog/tables/{name}", get(table))
            .with_state(state.clone());
        tokio::spawn(async move {
            axum::serve(rest, router).await.unwrap();
        });

        let grpc = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let grpc_addr = grpc.local_addr().unwrap();
        let service = ZerobusService {
            state: state.clone(),
        };
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(grpc))
                .await
                .unwrap();
        });

        Self {
            workspace_url: format!("http://{rest_addr}"),
            zerobus_endpoint: format!("http://{grpc_addr}"),
            state,
        }
    }

    /// Answer table reads with 403, as Unity Catalog does for a principal
    /// that has the grants but no workspace entitlement.
    pub fn hide_columns(&self) {
        self.state.hide_columns.store(true, Ordering::Relaxed);
    }

    /// Answer the next token request with 429 and this `Retry-After`.
    pub fn throttle_next_token(&self, retry_after_secs: u64) {
        *self.state.token_retry_after.lock().unwrap() = Some(retry_after_secs);
    }

    /// The `authorization` header of a call with the newest access token.
    pub fn newest_authorization(&self) -> String {
        authorization(self.state.tokens_issued.load(Ordering::Relaxed))
    }

    /// Fail the next `InsertRecords` calls with these codes, in order.
    pub fn fail_next_inserts(&self, codes: &[Code]) {
        self.state.script.lock().unwrap().extend(codes);
    }

    /// Every `InsertRecords` call, stored or not.
    pub fn inserts(&self) -> Vec<ReceivedInsert> {
        self.state.inserts.lock().unwrap().clone()
    }

    /// Rows of the calls that succeeded, in arrival order.
    pub fn stored_rows(&self) -> Vec<Map<String, Value>> {
        self.inserts()
            .into_iter()
            .filter(|insert| insert.stored)
            .flat_map(|insert| insert.rows)
            .collect()
    }
}

/// The header that carries the access token with this number. Each token
/// request gets its own token, so a test can tell a fresh one from a reused
/// one.
fn authorization(token: u64) -> String {
    format!("Bearer fake-token-{token}")
}

async fn token(State(state): State<Arc<FakeState>>, headers: HeaderMap) -> Response {
    let throttled = state.token_retry_after.lock().unwrap().take();
    if let Some(seconds) = throttled {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", seconds.to_string())],
        )
            .into_response();
    }
    let expected = format!(
        "Basic {}",
        STANDARD.encode(format!("{CLIENT_ID}:{CLIENT_SECRET}"))
    );
    let authorized = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        == Some(expected.as_str());
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"error": "invalid_client"})),
        )
            .into_response();
    }
    let issued = state.tokens_issued.fetch_add(1, Ordering::Relaxed) + 1;
    axum::Json(json!({
        "access_token": format!("fake-token-{issued}"),
        "token_type": "Bearer",
        "expires_in": 3600
    }))
    .into_response()
}

async fn table(
    State(state): State<Arc<FakeState>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    let newest = authorization(state.tokens_issued.load(Ordering::Relaxed));
    if headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        != Some(newest.as_str())
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if state.hide_columns.load(Ordering::Relaxed) {
        return (
            StatusCode::FORBIDDEN,
            axum::Json(json!({
                "error_code": 403,
                "message": "This API is disabled for users without the databricks-sql-access or workspace-access or workspace-consume entitlements."
            })),
        )
            .into_response();
    }
    let parts: Vec<&str> = name.split('.').collect();
    let [catalog, schema, table] = parts.as_slice() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let columns: Vec<Value> = state
        .columns
        .lock()
        .unwrap()
        .iter()
        .map(|column| json!({"name": column, "type_name": "STRING"}))
        .collect();
    axum::Json(json!({
        "name": table,
        "catalog_name": catalog,
        "schema_name": schema,
        "columns": columns
    }))
    .into_response()
}

/// The failure for the first field that the table has no column for.
fn unknown_column(state: &FakeState, rows: &[Map<String, Value>]) -> Option<Status> {
    let columns = state.columns.lock().unwrap();
    rows.iter()
        .flat_map(Map::keys)
        .find(|field| !columns.contains(field))
        .map(|field| Status::invalid_argument(format!("the table has no column {field}")))
}

#[derive(Clone)]
struct ZerobusService {
    state: Arc<FakeState>,
}

impl NamedService for ZerobusService {
    const NAME: &'static str = "databricks.zerobus.Zerobus";
}

impl<B> Service<http::Request<B>> for ZerobusService
where
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let state = self.state.clone();
        match request.uri().path() {
            INSERT_RECORDS => Box::pin(async move {
                let mut grpc = Grpc::new(ProstCodec::default());
                Ok(grpc.unary(InsertRecordsHandler { state }, request).await)
            }),
            _ => Box::pin(async move { Ok(Status::unimplemented("not faked").into_http()) }),
        }
    }
}

struct InsertRecordsHandler {
    state: Arc<FakeState>,
}

impl UnaryService<InsertRecordsRequest> for InsertRecordsHandler {
    type Response = InsertRecordsResponse;
    type Future = BoxFuture<tonic::Response<InsertRecordsResponse>, Status>;

    fn call(&mut self, request: tonic::Request<InsertRecordsRequest>) -> Self::Future {
        let state = self.state.clone();
        Box::pin(async move {
            let authorization = request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let body = request.into_inner();
            let rows: Vec<Map<String, Value>> =
                body.records_json.as_deref().map_or_else(Vec::new, |bytes| {
                    serde_json::from_slice(bytes).expect("body is a JSON array of objects")
                });
            let scripted = state.script.lock().unwrap().pop_front();
            let failure = scripted
                .map(|code| Status::new(code, "scripted InsertRecords failure"))
                .or_else(|| unknown_column(&state, &rows));
            state.inserts.lock().unwrap().push(ReceivedInsert {
                table_name: body.table_name,
                authorization,
                rows,
                stored: failure.is_none(),
            });
            failure.map_or_else(|| Ok(tonic::Response::new(InsertRecordsResponse {})), Err)
        })
    }
}
