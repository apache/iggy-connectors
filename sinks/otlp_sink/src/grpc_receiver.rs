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
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::codec::CompressionEncoding;
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

/// How the receiver answers one export: a response, or the code of a failure.
pub type Reply = Result<ExportLogsServiceResponse, tonic::Code>;

/// One export as the receiver got it.
#[derive(Debug)]
pub struct Received {
    pub request: ExportLogsServiceRequest,
    pub metadata: MetadataMap,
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
            received.push(Received { request, metadata });
            reply
        };
        match reply {
            None => Ok(Response::new(ExportLogsServiceResponse::default())),
            Some(Ok(response)) => Ok(Response::new(response)),
            Some(Err(code)) => Err(Status::new(code, "scripted")),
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
