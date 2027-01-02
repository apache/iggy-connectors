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

//! Read-only SQL on a [`Connection`]: constant `SELECT` text, text binds, text columns. Nothing from the configuration
//! or from the database can become statement text, because a [`Select`] is built from a `&'static CStr` only.
//!
//! The layer cannot prove that a statement writes nothing: a `SELECT` can call a function that does, and
//! `SELECT ... FOR UPDATE` locks rows. The database account of the connector must not hold privileges that make this
//! matter.

use std::ffi::CStr;
use std::ptr::{null, null_mut};

use tracing::warn;

use super::connection::{Connection, OCI_DEFAULT, OCI_NO_DATA, OCI_SUCCESS};
use super::loader::Handle;
use crate::stream::StreamError;

const HTYPE_STMT: u32 = 4;
const ATTR_STMT_TYPE: u32 = 24;
const STMT_SELECT: u16 = 1;
const NTV_SYNTAX: u32 = 1;
const FETCH_NEXT: u16 = 2;
const SQLT_CHR: u16 = 1;
/// The VARCHAR2 limit without extended data types. Every dictionary column that the checks read is shorter.
const TEXT_CAPACITY: usize = 4000;
/// Size in bytes of an Oracle `ub2` attribute value.
const UB2_SIZE: u32 = 2;
const UB4_SIZE: u32 = 4;
const ATTR_PREFETCH_ROWS: u32 = 11;
/// Rows that OCI fetches per round trip. The default is one row, so a schema wildcard over many columns would cost one
/// round trip per column.
const PREFETCH_ROWS: u32 = 200;
const INDICATOR_NULL: i16 = -1;
const INDICATOR_OK: i16 = 0;
const RETURN_CODE_OK: u16 = 0;

/// The text of one `SELECT` and its column count. It cannot be built from a runtime string. `OCIStmtPrepare2` requires
/// the text to end with a NUL byte, which a C string literal has.
#[derive(Clone, Copy)]
pub(super) struct Select {
    text: &'static CStr,
    columns: usize,
}

impl Select {
    /// `columns` is the number of text columns that the statement selects.
    pub(super) const fn new(text: &'static CStr, columns: usize) -> Self {
        Self { text, columns }
    }
}

/// One output column. OCI writes the value, the indicator, the length and the column return code on every fetch.
struct Define {
    value: Box<[u8]>,
    indicator: Box<i16>,
    length: Box<u16>,
    return_code: Box<u16>,
}

impl Define {
    fn new() -> Self {
        Self {
            value: vec![0; TEXT_CAPACITY].into_boxed_slice(),
            indicator: Box::new(INDICATOR_OK),
            length: Box::new(0),
            return_code: Box::new(RETURN_CODE_OK),
        }
    }

    /// `None` is a NULL. A value that did not fit the buffer is an error, never a shortened name.
    fn read(&self) -> Result<Option<String>, StreamError> {
        if *self.indicator == INDICATOR_NULL {
            return Ok(None);
        }
        if *self.indicator != INDICATOR_OK || *self.return_code != RETURN_CODE_OK {
            return Err(StreamError::Protocol(format!(
                "a database value does not fit {TEXT_CAPACITY} bytes (indicator {}, column return code {})",
                *self.indicator, *self.return_code
            )));
        }
        let length = usize::from(*self.length).min(self.value.len());
        std::str::from_utf8(&self.value[..length])
            .map(|text| Some(text.to_owned()))
            .map_err(|_| StreamError::Protocol("a database value is not valid UTF-8".to_owned()))
    }
}

/// A prepared and executed `SELECT`. It borrows the connection, so it is released before the connection ends.
pub(super) struct Statement<'connection> {
    connection: &'connection Connection,
    handle: Handle,
    // OCI keeps pointers into these until the release, so they are dropped after `Drop::drop` has released the handle.
    binds: Vec<Box<[u8]>>,
    columns: Vec<Define>,
}

impl Connection {
    /// Runs `select` with `binds` as text values for `:1`, `:2` and so on.
    pub(super) fn query(
        &self,
        select: Select,
        binds: &[&str],
    ) -> Result<Statement<'_>, StreamError> {
        let mut statement = Statement {
            connection: self,
            handle: null_mut(),
            binds: Vec::with_capacity(binds.len()),
            columns: (0..select.columns).map(|_| Define::new()).collect(),
        };
        statement.prepare(select)?;
        statement.prefetch()?;
        statement.bind(binds)?;
        statement.define()?;
        statement.execute()?;
        Ok(statement)
    }
}

impl Statement<'_> {
    /// The next row, or `None` after the last one.
    pub(super) fn fetch(&mut self) -> Result<Option<Vec<Option<String>>>, StreamError> {
        let connection = self.connection;
        // SAFETY: the statement and error handles are live, and the define buffers are owned by `self`.
        let rc = unsafe {
            (connection.client.stmt_fetch)(
                self.handle,
                connection.error,
                1,
                FETCH_NEXT,
                0,
                OCI_DEFAULT,
            )
        };
        if rc == OCI_NO_DATA {
            return Ok(None);
        }
        connection.check(rc, "OCIStmtFetch2")?;
        self.columns
            .iter()
            .map(Define::read)
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    fn prepare(&mut self, select: Select) -> Result<(), StreamError> {
        let connection = self.connection;
        let text = select.text;
        // SAFETY: the service and error handles are live, `text` is NUL-terminated and outlives the call, and OCI copies it.
        let prepare_rc = unsafe {
            (connection.client.stmt_prepare)(
                connection.service,
                &raw mut self.handle,
                connection.error,
                text.as_ptr().cast(),
                length::<u32>(text.count_bytes())?,
                null(),
                0,
                NTV_SYNTAX,
                OCI_DEFAULT,
            )
        };
        connection.check(prepare_rc, "OCIStmtPrepare2")?;
        let mut statement_type = 0u16;
        let mut size = UB2_SIZE;
        // SAFETY: the statement handle is live and `statement_type` is a writable `ub2`.
        let attr_rc = unsafe {
            (connection.client.attr_get)(
                self.handle,
                HTYPE_STMT,
                (&raw mut statement_type).cast(),
                &raw mut size,
                ATTR_STMT_TYPE,
                connection.error,
            )
        };
        connection.check(attr_rc, "OCIAttrGet statement type")?;
        require_select(statement_type)
    }

    fn prefetch(&mut self) -> Result<(), StreamError> {
        let connection = self.connection;
        let mut rows = PREFETCH_ROWS;
        // SAFETY: the statement handle is live and OCI copies the `ub4` value during the call.
        let rc = unsafe {
            (connection.client.attr_set)(
                self.handle,
                HTYPE_STMT,
                (&raw mut rows).cast(),
                UB4_SIZE,
                ATTR_PREFETCH_ROWS,
                connection.error,
            )
        };
        connection.check(rc, "OCIAttrSet prefetch rows")
    }

    fn bind(&mut self, values: &[&str]) -> Result<(), StreamError> {
        let connection = self.connection;
        self.binds.extend(
            values
                .iter()
                .map(|value| Box::<[u8]>::from(value.as_bytes())),
        );
        for (index, value) in self.binds.iter_mut().enumerate() {
            let mut handle: Handle = null_mut();
            // SAFETY: the statement and error handles are live. OCI keeps the pointer of the value until the execute,
            // so all values are in `self.binds` before the first pointer is taken, and nothing moves or frees them
            // before the release, which is when OCI stops reading them.
            let rc = unsafe {
                (connection.client.bind_by_pos)(
                    self.handle,
                    &raw mut handle,
                    connection.error,
                    length::<u32>(index + 1)?,
                    value.as_mut_ptr().cast(),
                    length::<i32>(value.len())?,
                    SQLT_CHR,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    0,
                    null_mut(),
                    OCI_DEFAULT,
                )
            };
            connection.check(rc, "OCIBindByPos")?;
        }
        Ok(())
    }

    fn define(&mut self) -> Result<(), StreamError> {
        let connection = self.connection;
        for (index, column) in self.columns.iter_mut().enumerate() {
            let mut handle: Handle = null_mut();
            // SAFETY: the statement and error handles are live. The buffers are owned by `self` and are neither moved
            // nor freed before the release, which is when OCI stops writing them.
            let rc = unsafe {
                (connection.client.define_by_pos)(
                    self.handle,
                    &raw mut handle,
                    connection.error,
                    length::<u32>(index + 1)?,
                    column.value.as_mut_ptr().cast(),
                    length::<i32>(column.value.len())?,
                    SQLT_CHR,
                    (&raw mut *column.indicator).cast(),
                    &raw mut *column.length,
                    &raw mut *column.return_code,
                    OCI_DEFAULT,
                )
            };
            connection.check(rc, "OCIDefineByPos")?;
        }
        Ok(())
    }

    fn execute(&mut self) -> Result<(), StreamError> {
        let connection = self.connection;
        // SAFETY: the service, statement and error handles are live. Zero iterations only runs the query, and the
        // fetch reads the rows.
        let rc = unsafe {
            (connection.client.stmt_execute)(
                connection.service,
                self.handle,
                connection.error,
                0,
                0,
                null_mut(),
                null_mut(),
                OCI_DEFAULT,
            )
        };
        connection.check(rc, "OCIStmtExecute")
    }
}

impl Drop for Statement<'_> {
    fn drop(&mut self) {
        if self.handle.is_null() {
            return;
        }
        let connection = self.connection;
        // SAFETY: the statement handle was prepared on this connection and is released once, before the connection.
        let rc = unsafe {
            (connection.client.stmt_release)(self.handle, connection.error, null(), 0, OCI_DEFAULT)
        };
        if rc != OCI_SUCCESS {
            warn!("OCIStmtRelease failed with return code {rc}");
        }
    }
}

/// A length that does not fit the OCI parameter type is a defect of the caller, so it is an error and not a cast.
fn length<T: TryFrom<usize>>(value: usize) -> Result<T, StreamError> {
    T::try_from(value).map_err(|_| {
        StreamError::Protocol(format!(
            "statement value of {value} exceeds the OCI length limit"
        ))
    })
}

fn require_select(statement_type: u16) -> Result<(), StreamError> {
    if statement_type == STMT_SELECT {
        return Ok(());
    }
    Err(StreamError::Protocol(format!(
        "the statement layer runs SELECT only, OCI reports statement type {statement_type}"
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::connection::Credentials;
    use super::super::loader::Client;
    use super::*;

    fn filled(text: &str, indicator: i16, return_code: u16) -> Define {
        let mut define = Define::new();
        define.value[..text.len()].copy_from_slice(text.as_bytes());
        *define.length = u16::try_from(text.len()).unwrap();
        *define.indicator = indicator;
        *define.return_code = return_code;
        define
    }

    /// Skips like the live tests of `tests/oracle`: `None` and a message that names the missing setting, a failure
    /// that names it when `ORACLE_XSTREAM_REQUIRE_ALL` is `1`.
    fn live_connection() -> Option<Connection> {
        const NAMES: [&str; 4] = [
            "ORACLE_XSTREAM_LIBRARY",
            "ORACLE_XSTREAM_CONNECT",
            "ORACLE_XSTREAM_USER",
            "ORACLE_XSTREAM_PASSWORD",
        ];
        let settings = NAMES.map(|name| std::env::var(name).ok());
        let [Some(library), Some(connect), Some(user), Some(password)] = settings else {
            let missing = NAMES
                .iter()
                .zip(&settings)
                .find_map(|(name, value)| value.is_none().then_some(*name))
                .unwrap_or_default();
            assert!(
                std::env::var("ORACLE_XSTREAM_REQUIRE_ALL").as_deref() != Ok("1"),
                "{missing} is not set and ORACLE_XSTREAM_REQUIRE_ALL is 1"
            );
            eprintln!("skipped: {missing} is not set, see the README");
            return None;
        };
        let client = Client::load(Some(&library)).unwrap();
        Some(
            Connection::login(
                Arc::new(client),
                &connect,
                &Credentials::Password {
                    username: &user,
                    password: &password,
                },
            )
            .unwrap(),
        )
    }

    #[test]
    #[ignore = "needs an Oracle database, see the README"]
    fn given_select_from_dual_with_binds_when_fetching_should_return_the_bound_values() {
        let Some(connection) = live_connection() else {
            return;
        };
        let mut rows = connection
            .query(
                Select::new(c"SELECT :1, :2, NULL FROM dual", 3),
                &["ORCLPDB1", "own\u{e9}"],
            )
            .unwrap();
        assert_eq!(
            rows.fetch().unwrap(),
            Some(vec![
                Some("ORCLPDB1".to_owned()),
                Some("own\u{e9}".to_owned()),
                None
            ])
        );
        assert_eq!(rows.fetch().unwrap(), None);
    }

    #[test]
    #[ignore = "needs an Oracle database, see the README"]
    fn given_a_failing_statement_when_querying_should_return_the_oracle_error() {
        let Some(connection) = live_connection() else {
            return;
        };
        let error = connection
            .query(Select::new(c"SELECT 1 FROM no_such_table_131", 1), &[])
            .err()
            .unwrap();
        assert_eq!(error.ora_code(), Some(942));
    }

    #[test]
    #[ignore = "needs an Oracle database, see the README"]
    fn given_more_rows_than_the_prefetch_when_fetching_should_return_every_row_in_order() {
        let Some(connection) = live_connection() else {
            return;
        };
        let total = PREFETCH_ROWS * 3 + 7;
        let mut rows = connection
            .query(
                Select::new(c"SELECT TO_CHAR(level) FROM dual CONNECT BY level <= :1", 1),
                &[&total.to_string()],
            )
            .unwrap();
        let mut seen = 0u32;
        while let Some(row) = rows.fetch().unwrap() {
            seen += 1;
            assert_eq!(row, vec![Some(seen.to_string())]);
        }
        assert_eq!(seen, total);
    }

    #[test]
    #[ignore = "needs an Oracle database, see the README"]
    fn given_an_empty_string_bind_when_fetching_should_read_as_null() {
        let Some(connection) = live_connection() else {
            return;
        };
        let mut rows = connection
            .query(
                Select::new(
                    c"SELECT CASE WHEN :1 IS NULL THEN 'null' ELSE 'text' END FROM dual",
                    1,
                ),
                &[""],
            )
            .unwrap();
        assert_eq!(rows.fetch().unwrap(), Some(vec![Some("null".to_owned())]));
    }

    #[test]
    fn given_a_statement_type_when_checking_should_accept_only_a_select() {
        let insert = 3;
        assert!(require_select(STMT_SELECT).is_ok());
        assert!(matches!(
            require_select(insert),
            Err(StreamError::Protocol(_))
        ));
    }

    #[test]
    fn given_a_value_or_a_null_indicator_when_reading_a_column_should_return_the_text_or_none() {
        assert_eq!(
            filled("ORCLPDB1", INDICATOR_OK, RETURN_CODE_OK)
                .read()
                .unwrap(),
            Some("ORCLPDB1".to_owned())
        );
        assert_eq!(filled("", INDICATOR_NULL, 1405).read().unwrap(), None);
    }

    #[test]
    fn given_a_value_that_is_not_exact_text_when_reading_a_column_should_return_an_error() {
        let mut not_utf8 = Define::new();
        not_utf8.value[0] = 0xff;
        *not_utf8.length = 1;
        assert!(
            matches!(not_utf8.read(), Err(StreamError::Protocol(_))),
            "bytes that are not UTF-8"
        );

        let truncated_indicator = 5000;
        assert!(
            matches!(
                filled("ORCL", truncated_indicator, 1406).read(),
                Err(StreamError::Protocol(_))
            ),
            "a value larger than the buffer, not a shortened value"
        );
    }
}
