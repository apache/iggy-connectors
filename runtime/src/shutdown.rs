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

use crate::error::RuntimeError;
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;
use tracing::{info, warn};

/// The exit code after SIGINT arrives during shutdown, as a shell reports a process ended by SIGINT.
const FORCED_EXIT_CODE: i32 = 130;

/// Whether SIGINT or SIGTERM asked the runtime to shut down.
///
/// The runtime listens from before it opens the first plugin. Until then the default action of
/// the signals applies, which ends the process without closing anything.
#[derive(Debug, Clone)]
pub struct ShutdownSignal {
    requested: watch::Receiver<bool>,
}

impl ShutdownSignal {
    /// Installs the handlers of the signals and listens for them in a task of its own.
    ///
    /// Once shutdown is underway, any SIGINT ends the process at once, for a shutdown that hangs.
    /// A repeated SIGTERM is only logged, because an orchestrator sends SIGKILL itself once its
    /// grace period ends, and a repeated SIGTERM must not cut a shutdown short that is still
    /// within it.
    pub fn listen() -> Result<Self, RuntimeError> {
        let (sender, requested) = watch::channel(false);
        #[cfg(unix)]
        {
            let interrupt = signal(SignalKind::interrupt())?;
            let terminate = signal(SignalKind::terminate())?;
            drop(tokio::spawn(listen_for_signals(
                sender, interrupt, terminate,
            )));
        }
        #[cfg(not(unix))]
        drop(tokio::spawn(listen_for_ctrl_c(sender)));
        Ok(Self { requested })
    }

    #[cfg(test)]
    pub fn channel() -> (watch::Sender<bool>, Self) {
        let (sender, requested) = watch::channel(false);
        (sender, Self { requested })
    }

    pub fn is_requested(&self) -> bool {
        *self.requested.borrow()
    }

    /// Waits until a signal asks the runtime to shut down. It also returns when the runtime can
    /// no longer receive signals.
    pub async fn requested(&mut self) {
        drop(self.requested.wait_for(|requested| *requested).await);
    }
}

#[cfg(unix)]
async fn listen_for_signals(
    sender: watch::Sender<bool>,
    mut interrupt: Signal,
    mut terminate: Signal,
) {
    tokio::select! {
        Some(()) = interrupt.recv() => {
            info!("Received SIGINT. Shutting down connectors runtime...");
        }
        Some(()) = terminate.recv() => {
            info!("Received SIGTERM. Shutting down connectors runtime...");
        }
        else => return,
    }
    let _: bool = sender.send_replace(true);
    loop {
        tokio::select! {
            Some(()) = interrupt.recv() => exit_at_once("SIGINT"),
            Some(()) = terminate.recv() => {
                warn!(
                    "Received SIGTERM again. The shutdown goes on. Send SIGINT to exit at once without closing the remaining connectors."
                );
            }
            else => return,
        }
    }
}

#[cfg(not(unix))]
async fn listen_for_ctrl_c(sender: watch::Sender<bool>) {
    if tokio::signal::ctrl_c().await.is_err() {
        return;
    }
    info!("Received Ctrl+C. Shutting down connectors runtime...");
    let _: bool = sender.send_replace(true);
    if tokio::signal::ctrl_c().await.is_ok() {
        exit_at_once("Ctrl+C");
    }
}

fn exit_at_once(signal: &str) -> ! {
    warn!("Received {signal} again. Exiting at once without closing the remaining connectors.");
    std::process::exit(FORCED_EXIT_CODE)
}
