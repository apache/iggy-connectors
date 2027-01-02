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

#![expect(
    unsafe_code,
    reason = "OCI handles and Instant Client symbols are raw pointers and foreign functions"
)]

use std::ptr::null_mut;
use std::sync::Arc;

use super::loader::{Client, Handle, Sword};
use crate::stream::StreamError;

pub(super) const OCI_SUCCESS: Sword = 0;
pub(super) const OCI_SUCCESS_WITH_INFO: Sword = 1;
pub(super) const OCI_NO_DATA: Sword = 100;
pub(super) const OCI_DEFAULT: u32 = 0;
const OCI_THREADED: u32 = 1;
const OCI_OBJECT: u32 = 2;
const HTYPE_ENV: u32 = 1;
pub(super) const HTYPE_ERROR: u32 = 2;
const HTYPE_SVCCTX: u32 = 3;
const HTYPE_SERVER: u32 = 8;
const HTYPE_SESSION: u32 = 9;
const ATTR_SERVER: u32 = 6;
const ATTR_SESSION: u32 = 7;
const ATTR_USERNAME: u32 = 22;
const ATTR_PASSWORD: u32 = 23;
const ATTR_CALL_TIMEOUT: u32 = 531;
const CRED_RDBMS: u32 = 1;
const CRED_EXT: u32 = 2;
/// Oracle character set id of AL32UTF8. Passing it to `OCIEnvNlsCreate` makes the client independent of `NLS_LANG`.
const CHARSET_AL32UTF8: u16 = 873;
const ERROR_MESSAGE_CAPACITY: u32 = 1024;
/// Longest time one round trip to the database waits while the session streams. Oracle applies it to each round
/// trip, so a call with several round trips has no deadline for the whole. Without it a receive on a connection that
/// died without a reset blocks until the host's TCP timeouts end it. An idle receive returns after about 2 seconds, so
/// 10 seconds is no limit on a healthy one (measured on 19c).
pub(super) const RECEIVE_CALL_TIMEOUT_MS: u32 = 10_000;
/// Longest time one round trip of a dictionary query at `open` waits. A large dictionary needs longer than a receive,
/// and a query that fails here fails every attempt.
pub(super) const CHECK_CALL_TIMEOUT_MS: u32 = 60_000;
/// Oracle's `ocixstream.h` defines `OCI_LCR_MAX_POSITION_LEN`, the longest position, as 64 bytes. The buffers for a
/// received position and for a position built from an SCN hold more.
pub(super) const POSITION_CAPACITY: u16 = 256;
/// `sizeof(OCINumber)`.
const OCI_NUMBER_BYTES: usize = 22;
/// `OCI_NUMBER_UNSIGNED`: the integer that `OCINumberFromInt` reads has no sign.
const OCI_NUMBER_UNSIGNED: u32 = 0;
const SCN_BYTES: u32 = u64::BITS / 8;
/// `OCI_LCRID_V1` and `OCI_LCRID_V2`, the two position formats. A position for `start_scn` must use the format of
/// the outbound server, `LCRID_VERSION` in `DBA_XSTREAM_OUTBOUND`: a 19c server with version 2 positions delivered
/// nothing after a version 1 position (measured).
pub(super) const OCI_LCRID_V1: u8 = 1;
/// The largest SCN that a version 1 position holds. For a larger SCN the 19.33 client aborted the process inside
/// `OCILCRSCNToPosition2` (OCI-21500, "kgepop: no error frame to pop to") instead of returning an error (measured).
pub(super) const OCI_LCRID_V1_MAX_SCN: u64 = (1 << 47) - 1;
pub(super) const OCI_LCRID_V2: u8 = 2;

/// One logged-in OCI service context. All raw handles are owned here and released in `Drop`.
///
/// OCI calls are made from whichever blocking thread the caller picks, one call at a time: the owner moves the
/// connection out of its mutex for the duration of a call, so two threads never use the handles together.
pub(super) struct Connection {
    pub(super) client: Arc<Client>,
    pub(super) error: Handle,
    pub(super) service: Handle,
    pub(super) env: Handle,
    server: Handle,
    user: Handle,
    server_attached: bool,
    session_begun: bool,
}

// SAFETY: the handles are plain OCI pointers with no thread affinity when the environment is created with
// OCI_THREADED, and the owner never uses them from two threads at once (see the type documentation).
unsafe impl Send for Connection {}

/// `External` sends no identity: the client takes it from the wallet or the TLS certificate. Oracle ignores a user
/// name and a password for it, so the type does not carry them.
pub(super) enum Credentials<'a> {
    Password {
        username: &'a str,
        password: &'a str,
    },
    External,
}

impl Connection {
    pub(super) fn login(
        client: Arc<Client>,
        connect_string: &str,
        credentials: &Credentials,
    ) -> Result<Self, StreamError> {
        let mut connection = Self {
            client,
            env: null_mut(),
            error: null_mut(),
            server: null_mut(),
            service: null_mut(),
            user: null_mut(),
            server_attached: false,
            session_begun: false,
        };
        connection.open(connect_string, credentials)?;
        Ok(connection)
    }

    fn open(&mut self, connect_string: &str, credentials: &Credentials) -> Result<(), StreamError> {
        let client = Arc::clone(&self.client);
        // SAFETY: every pointer passed below is either null where OCI documents null, or a handle allocated
        // in this function, or a buffer that outlives the call.
        unsafe {
            let env_rc = (client.env_nls_create)(
                &raw mut self.env,
                OCI_THREADED | OCI_OBJECT,
                null_mut(),
                null_mut(),
                null_mut(),
                null_mut(),
                0,
                null_mut(),
                CHARSET_AL32UTF8,
                CHARSET_AL32UTF8,
            );
            if !succeeded(env_rc) {
                return Err(StreamError::Oci {
                    operation: "OCIEnvNlsCreate",
                    code: env_rc,
                    message: "cannot create the OCI environment (check the client installation)"
                        .to_owned(),
                });
            }
            for (handle, kind) in [
                (&mut self.error, HTYPE_ERROR),
                (&mut self.server, HTYPE_SERVER),
                (&mut self.service, HTYPE_SVCCTX),
                (&mut self.user, HTYPE_SESSION),
            ] {
                let alloc_rc = (client.handle_alloc)(self.env, handle, kind, 0, null_mut());
                if alloc_rc != OCI_SUCCESS {
                    return Err(StreamError::Oci {
                        operation: "OCIHandleAlloc",
                        code: alloc_rc,
                        message: format!("handle type {kind}"),
                    });
                }
            }
            let connect = connect_string.as_bytes();
            self.check(
                (client.server_attach)(
                    self.server,
                    self.error,
                    connect.as_ptr(),
                    i32::try_from(connect.len()).map_err(|_| {
                        StreamError::Protocol(
                            "connect string exceeds the OCI length limit".to_owned(),
                        )
                    })?,
                    OCI_DEFAULT,
                ),
                "OCIServerAttach",
            )?;
            self.server_attached = true;
            self.set_service_attr(self.server, ATTR_SERVER, "OCIAttrSet server")?;
            let credential_type = match credentials {
                Credentials::Password { username, password } => {
                    for (kind, text) in [(ATTR_USERNAME, username), (ATTR_PASSWORD, password)] {
                        let credential_rc = (client.attr_set)(
                            self.user,
                            HTYPE_SESSION,
                            text.as_ptr().cast_mut().cast(),
                            u32::try_from(text.len()).map_err(|_| {
                                StreamError::Protocol(
                                    "credential exceeds the OCI length limit".to_owned(),
                                )
                            })?,
                            kind,
                            self.error,
                        );
                        self.check(credential_rc, "OCIAttrSet credentials")?;
                    }
                    CRED_RDBMS
                }
                Credentials::External => CRED_EXT,
            };
            self.check(
                (client.session_begin)(
                    self.service,
                    self.error,
                    self.user,
                    credential_type,
                    OCI_DEFAULT,
                ),
                "OCISessionBegin",
            )?;
            self.session_begun = true;
            self.set_service_attr(self.user, ATTR_SESSION, "OCIAttrSet session")
        }
    }

    /// Sets how long one round trip to the database may take from now on.
    pub(super) fn set_call_timeout(&self, mut milliseconds: u32) -> Result<(), StreamError> {
        // SAFETY: the service and error handles are live, and OCI copies the value before it returns.
        let rc = unsafe {
            (self.client.attr_set)(
                self.service,
                HTYPE_SVCCTX,
                (&raw mut milliseconds).cast(),
                0,
                ATTR_CALL_TIMEOUT,
                self.error,
            )
        };
        self.check(rc, "OCIAttrSet call timeout")
    }

    fn set_service_attr(
        &self,
        value: Handle,
        kind: u32,
        operation: &'static str,
    ) -> Result<(), StreamError> {
        // SAFETY: the service context, `value` and the error handle are live handles of this connection.
        let rc = unsafe {
            (self.client.attr_set)(self.service, HTYPE_SVCCTX, value, 0, kind, self.error)
        };
        self.check(rc, operation)
    }

    /// The position, in the format `version` of the outbound server, that makes it skip every change with a commit SCN
    /// below `scn`. A transaction that committed at `scn` is still sent with all its rows (measured on 19c).
    pub(super) fn position_for_scn(&self, scn: u64, version: u8) -> Result<Vec<u8>, StreamError> {
        let mut number = [0u8; OCI_NUMBER_BYTES];
        let mut position = [0u8; POSITION_CAPACITY as usize];
        let mut length = 0u16;
        // SAFETY: `scn`, `number` and `position` outlive both calls, and `number` and `position` have the size that
        // Oracle documents for an `OCINumber` and a position.
        unsafe {
            self.check(
                (self.client.number_from_int)(
                    self.error,
                    (&raw const scn).cast(),
                    SCN_BYTES,
                    OCI_NUMBER_UNSIGNED,
                    number.as_mut_ptr().cast(),
                ),
                "OCINumberFromInt",
            )?;
            self.check(
                (self.client.scn_to_position)(
                    self.service,
                    self.error,
                    position.as_mut_ptr(),
                    &raw mut length,
                    number.as_ptr().cast(),
                    version,
                    OCI_DEFAULT,
                ),
                "OCILCRSCNToPosition2 for start_scn",
            )?;
        }
        position
            .get(..usize::from(length))
            .filter(|position| !position.is_empty())
            .map(<[u8]>::to_vec)
            .ok_or_else(|| {
                StreamError::Protocol(
                    "OCILCRSCNToPosition2 for start_scn returned a bad length".to_owned(),
                )
            })
    }

    pub(super) fn check(&self, rc: Sword, operation: &'static str) -> Result<(), StreamError> {
        if succeeded(rc) {
            return Ok(());
        }
        let mut code = 0i32;
        let mut message = [0u8; ERROR_MESSAGE_CAPACITY as usize];
        // SAFETY: `error` is a live error handle and `message` is a writable buffer of the stated size.
        unsafe {
            let _: Sword = (self.client.error_get)(
                self.error,
                1,
                null_mut(),
                &raw mut code,
                message.as_mut_ptr(),
                ERROR_MESSAGE_CAPACITY,
                HTYPE_ERROR,
            );
        }
        let end = message
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(message.len());
        Err(StreamError::Oci {
            operation,
            code,
            message: String::from_utf8_lossy(&message[..end]).trim().to_owned(),
        })
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let client = &self.client;
        // SAFETY: each handle is released at most once, and only if it was created.
        unsafe {
            if self.session_begun {
                let _: Sword =
                    (client.session_end)(self.service, self.error, self.user, OCI_DEFAULT);
            }
            if self.server_attached {
                let _: Sword = (client.server_detach)(self.server, self.error, OCI_DEFAULT);
            }
            for (handle, kind) in [
                (self.service, HTYPE_SVCCTX),
                (self.user, HTYPE_SESSION),
                (self.server, HTYPE_SERVER),
                (self.error, HTYPE_ERROR),
                (self.env, HTYPE_ENV),
            ] {
                if !handle.is_null() {
                    let _: Sword = (client.handle_free)(handle, kind);
                }
            }
        }
    }
}

pub(super) const fn succeeded(rc: Sword) -> bool {
    rc == OCI_SUCCESS || rc == OCI_SUCCESS_WITH_INFO
}
