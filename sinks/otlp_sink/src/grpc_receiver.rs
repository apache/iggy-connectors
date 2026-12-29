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

//! A gRPC logs receiver for the unit tests, for statuses a real collector does not return on
//! demand and for the metadata of each call.

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use prost::bytes::Bytes;
use prost::encoding;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status};

/// How the receiver answers one export: a response, or the status of a failure.
pub type Reply = Result<ExportLogsServiceResponse, Status>;

pub const RETRY_INFO_TYPE: &str = "type.googleapis.com/google.rpc.RetryInfo";

/// A failure with `code` and no details.
pub fn refusal(code: Code) -> Reply {
    Err(Status::new(code, "scripted"))
}

/// A failure with `code` whose details hold a `RetryInfo` that asks for `delay`.
///
/// The bytes follow `google/rpc/status.proto` and `google/rpc/error_details.proto` field by
/// field, so that the test input does not come from the types that the exporter reads with.
pub fn refusal_with_retry_info(code: Code, delay: Duration) -> Reply {
    let mut retry_delay = Vec::new();
    // google.protobuf.Duration: seconds = 1, nanos = 2.
    encoding::int64::encode(
        1,
        &i64::try_from(delay.as_secs()).expect("seconds"),
        &mut retry_delay,
    );
    encoding::int32::encode(
        2,
        &i32::try_from(delay.subsec_nanos()).expect("nanos"),
        &mut retry_delay,
    );
    // google.rpc.RetryInfo: retry_delay = 1.
    let mut retry_info = Vec::new();
    encoding::bytes::encode(1, &retry_delay, &mut retry_info);
    Err(status_with_detail(code, RETRY_INFO_TYPE, &retry_info))
}

/// A status with `code` whose details hold one message of the type `type_url`.
pub fn status_with_detail(code: Code, type_url: &str, value: &[u8]) -> Status {
    // google.protobuf.Any: type_url = 1, value = 2.
    let mut any = Vec::new();
    encoding::string::encode(1, &type_url.to_owned(), &mut any);
    encoding::bytes::encode(2, &value.to_vec(), &mut any);
    // google.rpc.Status: code = 1, message = 2, details = 3.
    let mut status = Vec::new();
    encoding::int32::encode(1, &i32::from(code), &mut status);
    encoding::string::encode(2, &"scripted".to_owned(), &mut status);
    encoding::bytes::encode(3, &any, &mut status);
    Status::with_details(code, "scripted", Bytes::from(status))
}

/// One export as the receiver got it.
#[derive(Debug)]
pub struct Received {
    pub request: ExportLogsServiceRequest,
    pub metadata: MetadataMap,
    pub at: Instant,
}

/// Answers the first exports with the scripted replies in order, then every later one with
/// the last of them. Without a script, every export succeeds.
#[derive(Debug, Clone, Default)]
pub struct ScriptedReceiver {
    replies: Arc<[Reply]>,
    received: Arc<Mutex<Vec<Received>>>,
}

impl ScriptedReceiver {
    pub fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        Self {
            replies: replies.into_iter().collect(),
            received: Arc::default(),
        }
    }

    /// Serve on a free local port.
    pub async fn start(&self) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        self.serve(listener)
    }

    /// Serve on `address`, which an earlier receiver has left.
    pub async fn start_on(&self, address: SocketAddr) -> Running {
        let listener = TcpListener::bind(address).await.expect("bind");
        self.serve(listener)
    }

    /// Every export received so far, in arrival order. A second call starts after the first.
    pub fn take_received(&self) -> Vec<Received> {
        std::mem::take(&mut self.received.lock().expect("lock"))
    }

    fn serve(&self, listener: TcpListener) -> Running {
        let address = listener.local_addr().expect("address");
        let service =
            LogsServiceServer::new(self.clone()).accept_compressed(CompressionEncoding::Gzip);
        let (stop, stopped) = oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async {
                    let _: Option<()> = stopped.await.ok();
                })
                .await
                .expect("serve");
        });
        Running {
            address,
            stop,
            server,
        }
    }
}

#[tonic::async_trait]
impl LogsService for ScriptedReceiver {
    async fn export(
        &self,
        request: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        let reply = {
            let mut received = self.received.lock().expect("lock");
            let reply = self
                .replies
                .get(received.len())
                .or_else(|| self.replies.last())
                .cloned();
            received.push(Received {
                request,
                metadata,
                at: Instant::now(),
            });
            reply
        };
        match reply {
            None => Ok(Response::new(ExportLogsServiceResponse::default())),
            Some(Ok(response)) => Ok(Response::new(response)),
            Some(Err(status)) => Err(status),
        }
    }
}

/// A receiver that is serving.
#[derive(Debug)]
pub struct Running {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
}

impl Running {
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Stop serving and close the connections, so that the port is free again.
    pub async fn stop(self) {
        let _: Option<()> = self.stop.send(()).ok();
        self.server.await.expect("server task");
    }
}
