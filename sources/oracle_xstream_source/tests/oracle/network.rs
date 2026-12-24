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

//! A network that drops packets without closing the connection: the OCI call timeout must end the receive, and the
//! connector must attach again over a new connection and lose no row. A forwarder in the test process stands between
//! the connector and the listener, so the test does not touch the database host.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use iggy_connector_oracle_xstream_source::OracleSource;
use iggy_connector_sdk::{Error, Source};
use serial_test::serial;

use crate::env::OracleEnv;
use crate::fixture::OracleFixture;
use crate::support::{DEFAULT_DEADLINE, acknowledge, collect, poll_before, row_id, settle};

const PUMP_BUFFER: usize = 16 * 1024;
const PUMP_POLL: Duration = Duration::from_millis(100);
const CALL_TIMEOUT_CODE: &str = "ORA-03156";

/// Forwards every connection to `upstream` until `cut` drops the packets of the connections that exist at that
/// moment. A cut connection stays open and swallows what it reads, as a dead route does, so the database keeps the
/// session attached. `release` closes the cut connections towards the database, as its dead connection detection
/// does after a while. Connections made after the cut are forwarded as before.
struct Forwarder {
    address: SocketAddr,
    connections: Arc<Mutex<Vec<Connection>>>,
    stopped: Arc<AtomicBool>,
}

struct Connection {
    dropped: Arc<AtomicBool>,
    database: TcpStream,
}

impl Forwarder {
    fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind the forwarder");
        listener
            .set_nonblocking(true)
            .expect("make the listener non-blocking");
        let address = listener.local_addr().expect("forwarder address");
        let connections: Arc<Mutex<Vec<Connection>>> = Arc::default();
        let stopped = Arc::new(AtomicBool::new(false));
        let (known, quit) = (Arc::clone(&connections), Arc::clone(&stopped));
        thread::spawn(move || {
            while !quit.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((client, _)) => {
                        let dropped = Arc::new(AtomicBool::new(false));
                        let server = TcpStream::connect(upstream).expect("connect to the listener");
                        known.lock().expect("connection list").push(Connection {
                            dropped: Arc::clone(&dropped),
                            database: server.try_clone().expect("clone the socket"),
                        });
                        pump(&client, &server, &dropped, &quit);
                        pump(&server, &client, &dropped, &quit);
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(PUMP_POLL);
                    }
                    Err(error) => panic!("forwarder accept failed: {error}"),
                }
            }
        });
        Self {
            address,
            connections,
            stopped,
        }
    }

    fn cut(&self) {
        for connection in self.connections.lock().expect("connection list").iter() {
            connection.dropped.store(true, Ordering::Relaxed);
        }
    }

    fn release(&self) {
        for connection in self.connections.lock().expect("connection list").iter() {
            if connection.dropped.load(Ordering::Relaxed) {
                connection.database.shutdown(Shutdown::Both).ok();
            }
        }
    }
}

impl Drop for Forwarder {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Relaxed);
    }
}

fn pump(from: &TcpStream, to: &TcpStream, dropped: &Arc<AtomicBool>, quit: &Arc<AtomicBool>) {
    let (mut from, mut to) = (
        from.try_clone().expect("clone the socket"),
        to.try_clone().expect("clone the socket"),
    );
    from.set_read_timeout(Some(PUMP_POLL))
        .expect("set the read timeout");
    let (dropped, quit) = (Arc::clone(dropped), Arc::clone(quit));
    thread::spawn(move || {
        let mut buffer = [0_u8; PUMP_BUFFER];
        while !quit.load(Ordering::Relaxed) {
            match from.read(&mut buffer) {
                Ok(0) => return,
                Ok(read) => {
                    if !dropped.load(Ordering::Relaxed) && to.write_all(&buffer[..read]).is_err() {
                        return;
                    }
                }
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                Err(_) => return,
            }
        }
    });
}

/// The connect string of the tests is `host:port/service`, so the forwarder can take the place of `host:port`.
fn split_easy_connect(connect_string: &str) -> (SocketAddr, &str) {
    let (endpoint, service) = connect_string
        .split_once('/')
        .expect("the network test needs an Easy Connect string, host:port/service");
    let upstream = endpoint
        .to_socket_addrs()
        .expect("resolve the listener of the connect string")
        .find(SocketAddr::is_ipv4)
        .expect("an IPv4 address for the listener");
    (upstream, service)
}

#[tokio::test]
#[serial]
#[ignore = "needs a licensed Oracle with an XStream administrator, see the README"]
async fn given_a_network_that_drops_packets_when_polling_should_time_out_attach_again_and_lose_no_row()
 {
    let Some(env) = OracleEnv::require() else {
        return;
    };
    let fixture = OracleFixture::start(env, &[("T", "(ID NUMBER PRIMARY KEY)")]);
    let table = fixture.table("T");
    fixture.sql(&format!("INSERT INTO {table} VALUES (1);\nCOMMIT;\n"));

    let mut config = fixture.config(None, None);
    let connect_string = config.connect_string.clone();
    let (upstream, service) = split_easy_connect(&connect_string);
    let forwarder = Forwarder::start(upstream);
    config.connect_string = format!("{}/{service}", forwarder.address);
    config.reattach_backoff = Some("1s".to_owned());

    let mut source = OracleSource::new(1, config, None);
    source.open().await.expect("open through the forwarder");
    let mut state = None;
    let first = collect(&source, &mut state, 1).await;
    assert_eq!(first.len(), 1);
    settle(&source, &mut state).await;

    forwarder.cut();
    fixture.sql(&format!("INSERT INTO {table} VALUES (2);\nCOMMIT;\n"));

    let (mut first_error, mut rows) = (None::<Error>, Vec::new());
    let deadline = Instant::now() + DEFAULT_DEADLINE;
    while rows.is_empty() && Instant::now() < deadline {
        match poll_before(&source, deadline).await {
            Ok(batch) => {
                rows.extend(
                    batch
                        .messages
                        .iter()
                        .map(|message| row_id(&message.payload)),
                );
                acknowledge(&source).await;
            }
            Err(error) => {
                first_error.get_or_insert(error);
                forwarder.release();
            }
        }
    }
    let error = first_error.expect("the cut connection must fail a poll");
    assert!(
        error.to_string().contains(CALL_TIMEOUT_CODE),
        "expected the call timeout, got: {error}"
    );
    assert_eq!(rows, [2]);
    settle(&source, &mut state).await;
    source.close().await.expect("close");
}
