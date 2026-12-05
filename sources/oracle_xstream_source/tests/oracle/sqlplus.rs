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

//! Runs SQL on a second connection through `sqlplus`, so the tests need no Rust Oracle driver. The password goes in
//! on standard input and never shows in the process list.

use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const ARGUMENTS: [&str; 3] = ["-s", "-L", "/nolog"];
const SETTINGS: &str = "SET ECHO OFF FEEDBACK OFF HEADING OFF PAGESIZE 0 LINESIZE 32767 TRIMSPOOL ON VERIFY OFF SERVEROUTPUT ON SIZE UNLIMITED";
const CALL_TIMEOUT: Duration = Duration::from_secs(900);
const WAIT_STEP: Duration = Duration::from_millis(50);
const ERROR_PREFIXES: [&str; 3] = ["ORA-", "SP2-", "PLS-"];

#[derive(Debug, Clone)]
pub struct Sqlplus {
    command: Vec<String>,
}

impl Sqlplus {
    /// `command` is the program and its leading arguments, for example
    /// `docker exec -i -e NLS_LANG=.AL32UTF8 iggy-oracle-19c sqlplus`.
    pub fn new(command: &str) -> Option<Self> {
        let command: Vec<String> = command.split_whitespace().map(str::to_owned).collect();
        (!command.is_empty()).then_some(Self { command })
    }

    /// Runs `script` after `connect` and fails on the first Oracle error.
    pub fn run(&self, connect: &str, script: &str) -> Result<String, String> {
        let output = self.execute(connect, script, true)?;
        match first_error(&output.text) {
            Some(line) => Err(format!("{line}\n--- output ---\n{}", output.text)),
            None if !output.success => Err(format!("sqlplus failed\n{}", output.text)),
            None => Ok(output.text),
        }
    }

    /// Runs `script` and keeps going after an error. For cleanup, which must not hide the failure of a test.
    pub fn run_lenient(&self, connect: &str, script: &str) -> String {
        match self.execute(connect, script, false) {
            Ok(output) => output.text,
            Err(error) => error,
        }
    }

    fn execute(&self, connect: &str, script: &str, strict: bool) -> Result<Output, String> {
        let on_error = if strict { "EXIT FAILURE" } else { "CONTINUE" };
        let input = format!(
            "{SETTINGS}\nWHENEVER SQLERROR {on_error}\nWHENEVER OSERROR EXIT FAILURE\nCONNECT {connect}\n{script}\nEXIT\n"
        );
        let mut child = Command::new(&self.command[0])
            .args(&self.command[1..])
            .args(ARGUMENTS)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("cannot start {}: {error}", self.command[0]))?;
        let mut stdin = child.stdin.take().ok_or("no stdin")?;
        let writer = thread::spawn(move || stdin.write_all(input.as_bytes()));
        let stdout = read_in_thread(child.stdout.take().ok_or("no stdout")?);
        let stderr = read_in_thread(child.stderr.take().ok_or("no stderr")?);

        let deadline = Instant::now() + CALL_TIMEOUT;
        let status = loop {
            if let Some(status) = child.try_wait().map_err(|error| error.to_string())? {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("sqlplus did not finish within {CALL_TIMEOUT:?}"));
            }
            thread::sleep(WAIT_STEP);
        };
        let _ = writer.join();
        let mut text = stdout.join().unwrap_or_default();
        text.push_str(&stderr.join().unwrap_or_default());
        Ok(Output {
            text,
            success: status.success(),
        })
    }
}

struct Output {
    text: String,
    success: bool,
}

fn read_in_thread(mut source: impl Read + Send + 'static) -> thread::JoinHandle<String> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = source.read_to_end(&mut bytes);
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

fn first_error(text: &str) -> Option<&str> {
    text.lines().find(|line| {
        ERROR_PREFIXES.iter().any(|prefix| {
            line.find(prefix).is_some_and(|at| {
                line[at + prefix.len()..]
                    .chars()
                    .next()
                    .is_some_and(|next| next.is_ascii_digit())
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::first_error;

    #[test]
    fn given_oracle_error_line_when_scanning_should_find_it() {
        assert!(first_error("ok\nORA-00942: table or view does not exist\n").is_some());
        assert!(first_error("SP2-0640: Not connected").is_some());
    }

    #[test]
    fn given_plain_output_when_scanning_should_find_nothing() {
        assert!(first_error("PL/SQL procedure successfully completed.\nORA- not a code").is_none());
    }
}
