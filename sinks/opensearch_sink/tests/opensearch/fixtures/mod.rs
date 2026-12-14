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

use integration::harness::TestBinaryError;
use tokio::time::{Instant, sleep, timeout};

mod container;
mod failure;
mod sink;

pub use container::OpenSearchOps;
pub use failure::OpenSearchFailureFixture;
pub use sink::{
    OpenSearchAliasSinkFixture, OpenSearchAtLeastOnceSinkFixture, OpenSearchIdFieldSinkFixture,
    OpenSearchSinkFixture, SINK_CONSUMER_GROUP,
};

/// Runs `probe` every `POLL_INTERVAL` until it returns `Ok`. A probe returns
/// `Err` with why the condition does not hold yet, and one still running after
/// `PROBE_TIMEOUT` is cancelled. Every probe gets the full `PROBE_TIMEOUT`, so
/// the poll gives up after the first probe that ends past `POLL_TIMEOUT`, never
/// before. Its error then reads `after the <POLL_TIMEOUT> deadline, <reason>`,
/// where the reason is the last answer a probe returned, noting when the final
/// probe got none.
pub async fn poll_until<T, F, Fut>(mut probe: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, String>>,
{
    let deadline = Instant::now() + POLL_TIMEOUT;
    let mut last_answer: Option<String> = None;
    loop {
        let answered = match timeout(PROBE_TIMEOUT, probe()).await {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(reason)) => {
                last_answer = Some(reason);
                true
            }
            Err(_) => false,
        };
        if Instant::now() >= deadline {
            let reason = match (answered, last_answer) {
                (true, Some(answer)) => answer,
                (_, Some(answer)) => format!(
                    "the last probe got no answer within {PROBE_TIMEOUT:?}, and before that {answer}"
                ),
                (_, None) => format!("no probe answered within {PROBE_TIMEOUT:?}"),
            };
            return Err(format!("after the {POLL_TIMEOUT:?} deadline, {reason}"));
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// A fixture error as a probe's reason. `InvalidState` would otherwise print
/// its "Invalid state:" prefix inside the caller's own `InvalidState`.
pub fn probe_reason(error: TestBinaryError) -> String {
    if let TestBinaryError::InvalidState { message } = error {
        message
    } else {
        error.to_string()
    }
}

/// One wait budget for every poll in this suite, long enough for a restarted
/// sink to reopen and redeliver on a slow runner.
const POLL_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// Caps one probe, so a stalled request costs a few seconds of the budget
/// rather than all of it, whatever timeout and retries its client has. Above
/// the at most 7s of backoff between `create_http_client`'s three retries, so
/// a transient status that is answered quickly reaches the probe's reason.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests {
    use std::{future::pending, time::Duration};

    use tokio::time::{Instant, sleep};

    use super::{POLL_INTERVAL, POLL_TIMEOUT, PROBE_TIMEOUT, poll_until};

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_never_answers_should_give_up_soon_after_the_deadline() {
        let started = Instant::now();

        let result = poll_until(pending::<Result<(), String>>).await;

        assert_eq!(
            result,
            Err("after the 30s deadline, no probe answered within 10s".to_string())
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed >= POLL_TIMEOUT && elapsed <= POLL_TIMEOUT + POLL_INTERVAL + PROBE_TIMEOUT,
            "{elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_stops_answering_should_keep_its_last_answer() {
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let call = calls;
            async move {
                if call <= 2 {
                    Err::<(), String>(format!("answer {call}"))
                } else {
                    pending().await
                }
            }
        })
        .await;

        assert_eq!(
            result,
            Err("after the 30s deadline, the last probe got no answer within 10s, and before that answer 2".to_string())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_keeps_answering_should_report_its_last_answer() {
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let call = calls;
            async move { Err::<(), String>(format!("answer {call}")) }
        })
        .await;

        assert!(calls > 1, "the probe should run more than once");
        assert_eq!(
            result,
            Err(format!("after the 30s deadline, answer {calls}"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_succeeds_after_failing_should_return_its_value() {
        let mut calls = 0;

        let result = poll_until(|| {
            calls += 1;
            let attempt = calls;
            async move {
                if attempt < 3 {
                    Err(format!("attempt {attempt} is not ready"))
                } else {
                    Ok(attempt)
                }
            }
        })
        .await;

        assert_eq!(result, Ok(3));
    }

    #[tokio::test(start_paused = true)]
    async fn given_probe_when_it_answers_after_the_deadline_should_return_its_value() {
        let started = Instant::now();

        let result = poll_until(|| async move {
            if started.elapsed() < POLL_TIMEOUT.checked_sub(Duration::from_secs(1)).unwrap() {
                return Err::<(), String>("not yet".to_string());
            }
            sleep(PROBE_TIMEOUT.checked_sub(Duration::from_secs(1)).unwrap()).await;
            Ok(())
        })
        .await;

        assert_eq!(result, Ok(()));
        assert!(started.elapsed() > POLL_TIMEOUT, "{:?}", started.elapsed());
    }
}
