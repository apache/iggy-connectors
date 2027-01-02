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
    reason = "The session owns OCI handles and copies borrowed data before the next receive"
)]

use std::fmt;
use std::ptr::{null, null_mut};
use std::sync::Arc;
use std::time::{Duration, Instant};

use secrecy::ExposeSecret;
use tracing::warn;

use super::checks;
use super::connection::{
    CHECK_CALL_TIMEOUT_MS, Connection, Credentials, OCI_DEFAULT, OCI_NO_DATA, OCI_SUCCESS,
    POSITION_CAPACITY, RECEIVE_CALL_TIMEOUT_MS, succeeded,
};
use super::loader::{Client, Handle, Sword, Text};
use super::value::{
    DateTimeParts, SQLT_TIMESTAMP_LTZ, SQLT_TIMESTAMP_TZ, decode_date, decode_scalar,
    format_timestamp, is_datetime_descriptor,
};
use crate::config::OracleSourceConfig;
use crate::stream::{
    ATTACH_OPERATION, Column, DdlChange, LcrStream, Operation, Received, RowChange, StreamError,
    Value, forwards_ddl,
};

const OCI_STILL_EXECUTING: Sword = -3123;
const LCR_XDDL: u8 = 4;
const COLUMN_VALUE_OLD: u16 = 0;
const COLUMN_VALUE_NEW: u16 = 1;
const MORE_ROW_DATA: u64 = 1;
const COLUMN_AL16UTF16: u64 = 0x10;
/// Oracle allows at most 1000 columns per table.
const MAX_COLUMNS: u16 = 1000;
const OCI_DATE_BUFFER: usize = 16;
const DETACH_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

const COMMAND_COMMIT: &str = "COMMIT";
const COMMAND_INSERT: &str = "INSERT";
const COMMAND_UPDATE: &str = "UPDATE";
const COMMAND_DELETE: &str = "DELETE";

/// Why a session attaches. Every attach reads the row of the outbound server, because a start at `start_scn` needs
/// the position format of the server, and a server that is missing, `ABORTED` or has another connect user cannot be
/// attached anyway. Only `Open` checks the tables, and a `Reattach` after a lost session does not repeat that
/// check. `saved_position` tells whether the state of the open holds a position. It stays
/// true when a position reset drops the position for the retry, and it is true for an undecodable state that
/// `allow_position_reset` lets start, because the commits since the processed low position still lie before any
/// change that made a named table unsupported. The checks then only warn, and a check that fails is skipped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attach {
    Open { saved_position: bool },
    Reattach,
}

/// Where the attach begins. A saved position always wins. `start_scn` applies only to a source without a saved
/// state, so an undecodable state that `allow_position_reset` lets start ignores it and starts at the server's own
/// position, as the documentation of that reset promises.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start {
    /// The saved position of the last acknowledged commit.
    Saved(Vec<u8>),
    /// The configured `start_scn`.
    Scn(u64),
    /// The processed low position of the outbound server.
    Server,
}

impl Start {
    pub fn new(position: Option<Vec<u8>>, start_scn: Option<u64>, state_unreadable: bool) -> Self {
        match (position, start_scn) {
            (Some(position), _) => Self::Saved(position),
            (None, Some(scn)) if !state_unreadable => Self::Scn(scn),
            (None, _) => Self::Server,
        }
    }

    /// The advice for a start that Oracle rejects because it lies below the processed low position of the server,
    /// which the server's own position cannot. The advice for `start_scn` names no lower bound: on 19.3 Oracle also
    /// rejected an SCN equal to `PROCESSED_LOW_SCN` of `ALL_XSTREAM_OUTBOUND_PROGRESS` and the one above it.
    pub const fn low_position_advice(&self) -> Option<&'static str> {
        match self {
            Self::Saved(_) => Some(
                "Set allow_position_reset = true to resume from the server's position and skip them",
            ),
            Self::Scn(_) => Some("Remove start_scn to start from the server's position"),
            Self::Server => None,
        }
    }

    /// Only a saved position may be reset to the server's position. A rejected `start_scn` is a configuration
    /// mistake, and removing it gives the same start without a standing `allow_position_reset`.
    pub const fn resettable(&self) -> bool {
        matches!(self, Self::Saved(_))
    }
}

impl fmt::Display for Start {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Saved(_) => f.write_str("saved position"),
            Self::Scn(scn) => write!(f, "start_scn {scn}"),
            Self::Server => f.write_str("outbound server's position"),
        }
    }
}

/// One attached `XStream` Out session. The raw handles belong to `Connection`, which releases them in `Drop`.
///
/// OCI calls are made from whichever blocking thread the caller picks, one call at a time: the source moves the
/// session out of its mutex for the duration of a call, so two threads never use the handles together.
pub struct Session {
    connection: Connection,
    buffers: ColumnBuffers,
    /// Database that this attachment accepts: the saved one, else the one of the outbound server, else the one named by
    /// the first LCR. An empty name means that none is known yet.
    source_database: String,
}

// SAFETY: the connection is `Send`, and the column buffers hold pointers that only the owner reads, after a receive
// call on the same thread (see the `Connection` type documentation).
#[expect(
    clippy::non_send_fields_in_send_ty,
    reason = "OCI_THREADED allows the sole owner to move handles between worker threads"
)]
unsafe impl Send for Session {}

struct ColumnBuffers {
    names: Vec<Text>,
    name_lengths: Vec<u16>,
    dtypes: Vec<u16>,
    values: Vec<Handle>,
    indicators: Vec<i16>,
    lengths: Vec<u16>,
    charset_forms: Vec<u8>,
    flags: Vec<u64>,
    charset_ids: Vec<u16>,
}

impl ColumnBuffers {
    fn new() -> Self {
        Self {
            names: vec![null_mut(); MAX_COLUMNS as usize],
            name_lengths: vec![0; MAX_COLUMNS as usize],
            dtypes: vec![0; MAX_COLUMNS as usize],
            values: vec![null_mut(); MAX_COLUMNS as usize],
            indicators: vec![0; MAX_COLUMNS as usize],
            lengths: vec![0; MAX_COLUMNS as usize],
            charset_forms: vec![0; MAX_COLUMNS as usize],
            flags: vec![0; MAX_COLUMNS as usize],
            charset_ids: vec![0; MAX_COLUMNS as usize],
        }
    }
}

struct Header {
    /// The database of this LCR, when it differs from the one that the attachment accepts.
    other_database: Option<String>,
    command: String,
    owner: String,
    object: String,
    pending: PendingDetails,
}

/// The header values that only a forwarded LCR needs. They stay in the memory of OCI until the filter has decided, so
/// a skipped row costs no allocation for them.
#[derive(Clone, Copy)]
struct PendingDetails {
    transaction: TextOut,
    position: TextOut,
    date: [u8; OCI_DATE_BUFFER],
}

struct Details {
    transaction_id: String,
    position: Vec<u8>,
    source_time: Option<String>,
}

impl PendingDetails {
    /// # Safety
    /// No OCI call may have been made on the session since the `OCILCRHeaderGet` that filled these values, because
    /// the next call can invalidate the memory that they point at.
    unsafe fn read(self) -> Details {
        // SAFETY: guaranteed by the caller.
        unsafe {
            Details {
                transaction_id: self.transaction.text(),
                position: self.position.bytes(),
                source_time: decode_date(&self.date),
            }
        }
    }
}

impl Session {
    /// Connects and attaches to the outbound server at `start`. `expected_database` is the database that the saved
    /// state belongs to, and without it the outbound server names it on `Attach::Open`: a change from any other
    /// database ends the stream with an error. With a saved position, a named table that the checks refuse is
    /// named in a warning instead. `connector` names the source in the warnings of the checks, because the SDK
    /// drops separate tracing fields.
    pub fn connect(
        client: Arc<Client>,
        config: &OracleSourceConfig,
        start: Start,
        expected_database: Option<&str>,
        attach: Attach,
        connector: &str,
    ) -> Result<Self, StreamError> {
        let credentials = if config.uses_external_auth() {
            Credentials::External
        } else {
            Credentials::Password {
                username: config.username.as_deref().unwrap_or_default(),
                password: config
                    .password
                    .as_ref()
                    .map_or("", |password| password.expose_secret()),
            }
        };
        let connection = Connection::login(client, &config.connect_string, &credentials)?;
        connection.set_call_timeout(CHECK_CALL_TIMEOUT_MS)?;
        let server = checks::outbound_server(&connection, &config.outbound_server)?;
        let mut source_database = expected_database.unwrap_or_default().to_owned();
        if let Attach::Open { saved_position } = attach {
            match &server.source_database {
                Some(reported) if source_database.is_empty() => {
                    source_database.clone_from(reported);
                }
                Some(reported) if *reported != source_database => warn!(
                    "the saved state holds database {source_database}, but outbound server {} reports {reported} now: open continues, and a change of {reported} stops the connector ({connector})",
                    config.outbound_server
                ),
                _ => {}
            }
            if let Some(root) = &server.remote_root {
                warn!(
                    "outbound server {} captures from another CDB ({root}), so the `tables` entries are not checked at open: the dictionary of the connected CDB does not describe its tables ({connector})",
                    config.outbound_server
                );
            } else if let Err(error) = checks::tables(
                &connection,
                config.tables.as_deref().unwrap_or(&[]),
                &source_database,
                !saved_position,
                connector,
            ) {
                if !saved_position {
                    return Err(error);
                }
                warn!(
                    "the table checks failed and are skipped, because a saved position exists and they could only warn: {error} ({connector})"
                );
            }
        }
        connection.set_call_timeout(RECEIVE_CALL_TIMEOUT_MS)?;
        let position = match start {
            Start::Saved(position) => Some(position),
            Start::Scn(scn) => {
                let format = checks::start_scn_format(&server, &config.outbound_server, scn)
                    .map_err(StreamError::Setup)?;
                Some(connection.position_for_scn(scn, format)?)
            }
            Start::Server => None,
        };
        let session = Self {
            connection,
            buffers: ColumnBuffers::new(),
            source_database,
        };
        session.attach(&config.outbound_server, position.as_deref())?;
        Ok(session)
    }

    fn attach(&self, server: &str, position: Option<&[u8]>) -> Result<(), StreamError> {
        let name = server.as_bytes();
        let position_ptr = position.map_or(null(), <[u8]>::as_ptr);
        let position_len = u16::try_from(position.unwrap_or_default().len()).map_err(|_| {
            StreamError::Protocol("position exceeds the OCI length limit".to_owned())
        })?;
        // SAFETY: the live session owns both handles and the borrowed buffers outlive the call.
        unsafe {
            self.connection.check(
                (self.connection.client.out_attach)(
                    self.connection.service,
                    self.connection.error,
                    name.as_ptr(),
                    u16::try_from(name.len()).map_err(|_| {
                        StreamError::Protocol(
                            "outbound server name exceeds the OCI length limit".to_owned(),
                        )
                    })?,
                    position_ptr,
                    position_len,
                    OCI_DEFAULT,
                ),
                ATTACH_OPERATION,
            )
        }
    }

    fn read_ddl_statement(&self, lcr: Handle) -> Result<String, StreamError> {
        let mut statement: Text = null_mut();
        let mut statement_len = 0u32;
        // Oracle documents these outputs as optional, but passing NULL crashes the 19c client (exit 139).
        let mut slots = [TextOut::default(); 5];
        let [
            object_type,
            logon_user,
            current_schema,
            base_owner,
            base_name,
        ] = &mut slots;
        let mut flag = 0u64;
        // SAFETY: all out parameters point at live locals; the statement pointer is copied into an owned string
        // below before the next OCI call can invalidate it.
        let rc = unsafe {
            (self.connection.client.ddl_info_get)(
                self.connection.service,
                self.connection.error,
                &raw mut object_type.pointer,
                &raw mut object_type.length,
                &raw mut statement,
                &raw mut statement_len,
                &raw mut logon_user.pointer,
                &raw mut logon_user.length,
                &raw mut current_schema.pointer,
                &raw mut current_schema.length,
                &raw mut base_owner.pointer,
                &raw mut base_owner.length,
                &raw mut base_name.pointer,
                &raw mut base_name.length,
                &raw mut flag,
                lcr,
                OCI_DEFAULT,
            )
        };
        self.connection.check(rc, "OCILCRDDLInfoGet")?;
        // SAFETY: the pair was just filled in by OCILCRDDLInfoGet.
        Ok(unsafe { text_long(statement, statement_len) })
    }

    fn read_header(&mut self, lcr: Handle) -> Result<Header, StreamError> {
        let mut slots = [TextOut::default(); 7];
        let [
            source_db,
            command,
            owner,
            object,
            tag,
            transaction,
            position,
        ] = &mut slots;
        let (mut old_columns, mut new_columns) = (0u16, 0u16);
        let mut date = [0u8; OCI_DATE_BUFFER];
        let mut flags = 0u64;
        // SAFETY: all out parameters point at live locals; the text pointers returned by OCI are copied
        // into owned values below before the next OCI call can invalidate them.
        let rc = unsafe {
            (self.connection.client.header_get)(
                self.connection.service,
                self.connection.error,
                &raw mut source_db.pointer,
                &raw mut source_db.length,
                &raw mut command.pointer,
                &raw mut command.length,
                &raw mut owner.pointer,
                &raw mut owner.length,
                &raw mut object.pointer,
                &raw mut object.length,
                &raw mut tag.pointer,
                &raw mut tag.length,
                &raw mut transaction.pointer,
                &raw mut transaction.length,
                date.as_mut_ptr() as Handle,
                &raw mut old_columns,
                &raw mut new_columns,
                &raw mut position.pointer,
                &raw mut position.length,
                &raw mut flags,
                lcr,
                OCI_DEFAULT,
            )
        };
        self.connection.check(rc, "OCILCRHeaderGet")?;
        // SAFETY: each (pointer, length) pair was just filled in by OCILCRHeaderGet.
        unsafe {
            Ok(Header {
                other_database: self.note_database(source_db.slice()),
                command: command.text(),
                owner: owner.text(),
                object: object.text(),
                pending: PendingDetails {
                    transaction: *transaction,
                    position: *position,
                    date,
                },
            })
        }
    }

    /// Takes the database of the first LCR when none is known yet, and returns the name of any other one. Comparing
    /// bytes keeps the common case free of allocations.
    fn note_database(&mut self, name: &[u8]) -> Option<String> {
        if self.source_database.is_empty() {
            self.source_database = String::from_utf8_lossy(name).into_owned();
            None
        } else if self.source_database.as_bytes() != name {
            Some(String::from_utf8_lossy(name).into_owned())
        } else {
            None
        }
    }

    fn read_columns(&mut self, lcr: Handle, value_type: u16) -> Result<Vec<Column>, StreamError> {
        let mut count = 0u16;
        let buffers = &mut self.buffers;
        // SAFETY: every array has MAX_COLUMNS entries, the array size passed matches, and `lcr` is the LCR
        // returned by the receive that is still active.
        let rc = unsafe {
            (self.connection.client.row_column_info_get)(
                self.connection.service,
                self.connection.error,
                value_type,
                &raw mut count,
                buffers.names.as_mut_ptr(),
                buffers.name_lengths.as_mut_ptr(),
                buffers.dtypes.as_mut_ptr(),
                buffers.values.as_mut_ptr(),
                buffers.indicators.as_mut_ptr(),
                buffers.lengths.as_mut_ptr(),
                buffers.charset_forms.as_mut_ptr(),
                buffers.flags.as_mut_ptr(),
                buffers.charset_ids.as_mut_ptr(),
                lcr,
                MAX_COLUMNS,
                OCI_DEFAULT,
            )
        };
        self.connection.check(rc, "OCILCRRowColumnInfoGet")?;
        let mut columns = Vec::with_capacity(usize::from(count));
        for index in 0..usize::from(count).min(usize::from(MAX_COLUMNS)) {
            // SAFETY: index < count, and OCI filled the first `count` entries of each array.
            let name = unsafe {
                TextOut::new(self.buffers.names[index], self.buffers.name_lengths[index]).text()
            };
            columns.push(Column {
                name,
                value: self.column_value(index),
            });
        }
        Ok(columns)
    }

    fn column_value(&self, index: usize) -> Value {
        let buffers = &self.buffers;
        if buffers.indicators[index] != 0 {
            return Value::Null;
        }
        let dtype = buffers.dtypes[index];
        let data = buffers.values[index];
        // The environment asks OCI for AL32UTF8 text, and national columns (NCHAR, NVARCHAR2) arrive converted with
        // this flag clear, as measured on 19c with an AL16UTF16 national character set. Text that kept the flag
        // would decode as garbage, so it stops the connector instead.
        if dtype == SQLT_TIMESTAMP_LTZ || buffers.flags[index] & COLUMN_AL16UTF16 != 0 {
            return Value::Unsupported;
        }
        if is_datetime_descriptor(dtype) {
            return self.datetime_value(dtype, data);
        }
        let raw = if data.is_null() {
            &[][..]
        } else {
            // SAFETY: OCI reports `lengths[index]` readable bytes at `values[index]`, valid until the next receive.
            unsafe {
                std::slice::from_raw_parts(data as *const u8, usize::from(buffers.lengths[index]))
            }
        };
        decode_scalar(dtype, raw).unwrap_or(Value::Unsupported)
    }

    fn datetime_value(&self, dtype: u16, descriptor: Handle) -> Value {
        let (mut year, mut month, mut day) = (0i16, 0u8, 0u8);
        let (mut hour, mut minute, mut second, mut nanoseconds) = (0u8, 0u8, 0u8, 0u32);
        let (mut offset_hours, mut offset_minutes) = (0i8, 0i8);
        // SAFETY: `descriptor` is a datetime descriptor owned by the active LCR; the outputs are live locals.
        let statuses = unsafe {
            let date_rc = (self.connection.client.date_time_get_date)(
                self.connection.env,
                self.connection.error,
                descriptor,
                &raw mut year,
                &raw mut month,
                &raw mut day,
            );
            let time_rc = (self.connection.client.date_time_get_time)(
                self.connection.env,
                self.connection.error,
                descriptor,
                &raw mut hour,
                &raw mut minute,
                &raw mut second,
                &raw mut nanoseconds,
            );
            let offset_rc = if dtype == SQLT_TIMESTAMP_TZ {
                (self.connection.client.date_time_get_offset)(
                    self.connection.env,
                    self.connection.error,
                    descriptor,
                    &raw mut offset_hours,
                    &raw mut offset_minutes,
                )
            } else {
                OCI_SUCCESS
            };
            [date_rc, time_rc, offset_rc]
        };
        if statuses.iter().any(|rc| *rc != OCI_SUCCESS) {
            return Value::Unsupported;
        }
        Value::Timestamp(format_timestamp(&DateTimeParts {
            year,
            month,
            day,
            hour,
            minute,
            second,
            nanoseconds,
            offset: (dtype == SQLT_TIMESTAMP_TZ).then_some((offset_hours, offset_minutes)),
        }))
    }

    /// Reads every pending chunk of an LCR that carries LOB, LONG or `XMLType` data. Those values are not
    /// forwarded, so only the column names are kept, to report them.
    fn drain_chunks(&self) -> Result<Vec<String>, StreamError> {
        let mut names = Vec::new();
        loop {
            let mut name = TextOut::default();
            let mut data: Text = null_mut();
            let (mut dtype, mut charset_id) = (0u16, 0u16);
            let (mut flags, mut more) = (0u64, 0u64);
            let mut length = 0u32;
            // SAFETY: all out parameters are live locals, and the receive that produced this LCR is active.
            let rc = unsafe {
                (self.connection.client.chunk_receive)(
                    self.connection.service,
                    self.connection.error,
                    &raw mut name.pointer,
                    &raw mut name.length,
                    &raw mut dtype,
                    &raw mut flags,
                    &raw mut charset_id,
                    &raw mut length,
                    &raw mut data,
                    &raw mut more,
                    OCI_DEFAULT,
                )
            };
            if rc != OCI_STILL_EXECUTING {
                self.connection.check(rc, "OCIXStreamOutChunkReceive")?;
            }
            // SAFETY: `name` was just filled in by the chunk receive.
            let column = unsafe { name.text() };
            if !column.is_empty() && !names.contains(&column) {
                names.push(column);
            }
            if more & MORE_ROW_DATA == 0 {
                return Ok(names);
            }
        }
    }

    fn row_change(
        &mut self,
        table: String,
        operation: Operation,
        details: Details,
        lcr: Handle,
        more_row_data: bool,
    ) -> Result<RowChange, StreamError> {
        // OCI rejects the other side: an INSERT has only NEW values and a DELETE only OLD values, whatever the
        // header column counts say.
        let mut old = match operation {
            Operation::Insert => Vec::new(),
            Operation::Update | Operation::Delete => self.read_columns(lcr, COLUMN_VALUE_OLD)?,
        };
        let mut new = match operation {
            Operation::Delete => Vec::new(),
            Operation::Insert | Operation::Update => self.read_columns(lcr, COLUMN_VALUE_NEW)?,
        };
        if more_row_data {
            for name in self.drain_chunks()? {
                mark_unsupported(&mut old, &name);
                mark_unsupported(&mut new, &name);
                if operation == Operation::Delete {
                    continue;
                }
                if !new.iter().any(|column| column.name == name) {
                    new.push(Column {
                        name,
                        value: Value::Unsupported,
                    });
                }
            }
        }
        Ok(RowChange {
            table,
            source_database: self.source_database.clone(),
            operation,
            transaction_id: details.transaction_id,
            position: details.position,
            source_time: details.source_time,
            old,
            new,
        })
    }
}

impl LcrStream for Session {
    fn source_database(&self) -> Option<&str> {
        (!self.source_database.is_empty()).then_some(self.source_database.as_str())
    }

    fn receive(&mut self, wanted: &dyn Fn(&str) -> bool) -> Result<Received, StreamError> {
        let mut lcr: Handle = null_mut();
        let (mut lcr_type, mut flags) = (0u8, 0u64);
        let mut fetch_position = [0u8; POSITION_CAPACITY as usize];
        let mut fetch_len = POSITION_CAPACITY;
        // SAFETY: the out parameters are live locals and the position buffer has the stated capacity.
        let rc = unsafe {
            (self.connection.client.out_receive)(
                self.connection.service,
                self.connection.error,
                &raw mut lcr,
                &raw mut lcr_type,
                &raw mut flags,
                fetch_position.as_mut_ptr(),
                &raw mut fetch_len,
                OCI_DEFAULT,
            )
        };
        // OCI_STILL_EXECUTING arrives together with an LCR and means the receive stays active;
        // success with no LCR is the idle return.
        if rc != OCI_STILL_EXECUTING {
            if lcr.is_null() && (succeeded(rc) || rc == OCI_NO_DATA) {
                return Ok(Received::Idle);
            }
            self.connection.check(rc, "OCIXStreamOutLCRReceive")?;
        }
        let mut header = self.read_header(lcr)?;
        if let Some(other) = header.other_database.take() {
            // Pending chunks must be received before the next LCR, whatever the command.
            if flags & MORE_ROW_DATA != 0 {
                let _: Vec<_> = self.drain_chunks()?;
            }
            return Ok(Received::OtherDatabase {
                first: self.source_database.clone(),
                other,
            });
        }
        if lcr_type == LCR_XDDL {
            let table = format!("{}.{}", header.owner, header.object);
            if !forwards_ddl(wanted, &table, &header.command) {
                return Ok(Received::Skipped);
            }
            // SAFETY: no OCI call was made since `read_header`.
            let details = unsafe { header.pending.read() };
            return Ok(Received::Ddl(DdlChange {
                table,
                source_database: self.source_database.clone(),
                command: header.command,
                statement: self.read_ddl_statement(lcr)?,
                transaction_id: details.transaction_id,
                position: details.position,
                source_time: details.source_time,
            }));
        }
        let more_row_data = flags & MORE_ROW_DATA != 0;
        let operation = match header.command.as_str() {
            COMMAND_COMMIT => {
                return Ok(Received::Commit {
                    // SAFETY: no OCI call was made since `read_header`.
                    position: unsafe { header.pending.position.bytes() },
                });
            }
            COMMAND_INSERT => Operation::Insert,
            COMMAND_UPDATE => Operation::Update,
            COMMAND_DELETE => Operation::Delete,
            other => {
                let table = format!("{}.{}", header.owner, header.object);
                // Pending chunks must be received before the next LCR, whatever the command.
                if more_row_data {
                    let _: Vec<_> = self.drain_chunks()?;
                }
                if !wanted(&table) {
                    return Ok(Received::Skipped);
                }
                return Ok(Received::UnsupportedCommand {
                    table,
                    command: other.to_owned(),
                });
            }
        };
        let table = format!("{}.{}", header.owner, header.object);
        if !wanted(&table) {
            // Pending chunks must be received before the next LCR, wanted or not.
            if more_row_data {
                let _: Vec<_> = self.drain_chunks()?;
            }
            return Ok(Received::Skipped);
        }
        // SAFETY: no OCI call was made since `read_header`.
        let details = unsafe { header.pending.read() };
        self.row_change(table, operation, details, lcr, more_row_data)
            .map(Received::Row)
    }

    fn set_processed_low_position(&mut self, position: &[u8]) -> Result<(), StreamError> {
        // SAFETY: `position` is a readable buffer of the stated length for the duration of the call.
        let rc = unsafe {
            (self.connection.client.out_lwm_set)(
                self.connection.service,
                self.connection.error,
                position.as_ptr(),
                u16::try_from(position.len()).map_err(|_| {
                    StreamError::Protocol("position exceeds the OCI length limit".to_owned())
                })?,
                OCI_DEFAULT,
            )
        };
        self.connection.check(rc, "OCIXStreamOutProcessedLWMSet")
    }

    fn detach(&mut self) -> Result<(), StreamError> {
        let deadline = Instant::now() + DETACH_DRAIN_TIMEOUT;
        loop {
            if matches!(self.receive(&|_| false), Ok(Received::Idle) | Err(_)) {
                break;
            }
            if Instant::now() >= deadline {
                return Err(StreamError::Protocol(
                    "the stream was still active at the detach deadline".to_owned(),
                ));
            }
        }
        // SAFETY: the service context and error handle are live and the receive is idle.
        let rc = unsafe {
            (self.connection.client.out_detach)(
                self.connection.service,
                self.connection.error,
                OCI_DEFAULT,
            )
        };
        self.connection.check(rc, "OCIXStreamOutDetach")
    }
}

fn mark_unsupported(columns: &mut [Column], name: &str) {
    for column in columns.iter_mut().filter(|column| column.name == name) {
        column.value = Value::Unsupported;
    }
}

/// A (pointer, length) pair that OCI fills in for a text or byte value it owns.
#[derive(Clone, Copy)]
struct TextOut {
    pointer: Text,
    length: u16,
}

impl Default for TextOut {
    fn default() -> Self {
        Self::new(null_mut(), 0)
    }
}

impl TextOut {
    const fn new(pointer: Text, length: u16) -> Self {
        Self { pointer, length }
    }

    /// # Safety
    /// `pointer` must be null or point at `length` readable bytes, which stay valid and unchanged while the slice is
    /// used.
    unsafe fn slice<'a>(self) -> &'a [u8] {
        if self.pointer.is_null() || self.length == 0 {
            return &[];
        }
        // SAFETY: guaranteed by the caller.
        unsafe { std::slice::from_raw_parts(self.pointer, usize::from(self.length)) }
    }

    /// # Safety
    /// Same contract as [`TextOut::slice`].
    unsafe fn bytes(self) -> Vec<u8> {
        // SAFETY: guaranteed by the caller.
        unsafe { self.slice() }.to_vec()
    }

    /// # Safety
    /// Same contract as [`TextOut::slice`].
    unsafe fn text(self) -> String {
        // SAFETY: guaranteed by the caller.
        String::from_utf8_lossy(unsafe { self.slice() }).into_owned()
    }
}

/// # Safety
/// `pointer` must be null or point at `length` readable bytes.
unsafe fn text_long(pointer: Text, length: u32) -> String {
    if pointer.is_null() || length == 0 {
        return String::new();
    }
    // SAFETY: guaranteed by the caller.
    let raw = unsafe { std::slice::from_raw_parts(pointer, length as usize) };
    // On 19c the reported length of a DDL statement includes the terminating NUL byte.
    String::from_utf8_lossy(raw)
        .trim_end_matches('\0')
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_statement_with_terminating_nul_when_reading_should_drop_the_nul() {
        let mut raw = b"ALTER TABLE t ADD (c NUMBER)\0".to_vec();
        // SAFETY: the pointer and length describe the live vector.
        let statement = unsafe { text_long(raw.as_mut_ptr(), u32::try_from(raw.len()).unwrap()) };
        assert_eq!(statement, "ALTER TABLE t ADD (c NUMBER)");
    }

    #[test]
    fn given_null_pointer_when_reading_text_should_return_an_empty_string() {
        // SAFETY: a null pointer is allowed by the contract.
        assert_eq!(unsafe { text_long(null_mut(), 5) }, "");
    }

    #[test]
    fn given_a_saved_position_when_choosing_the_start_should_ignore_start_scn() {
        let start = Start::new(Some(vec![1, 2]), Some(500), false);
        assert_eq!(start, Start::Saved(vec![1, 2]));
        assert_eq!(start.to_string(), "saved position");
        assert!(start.low_position_advice().is_some());
        assert!(start.resettable());
    }

    #[test]
    fn given_no_saved_state_when_choosing_the_start_should_use_start_scn() {
        let start = Start::new(None, Some(500), false);
        assert_eq!(start, Start::Scn(500));
        assert_eq!(start.to_string(), "start_scn 500");
        assert!(
            start
                .low_position_advice()
                .is_some_and(|advice| advice.starts_with("Remove start_scn")
                    && !advice.contains("allow_position_reset"))
        );
        assert!(!start.resettable());
    }

    #[test]
    fn given_an_undecodable_state_when_choosing_the_start_should_ignore_start_scn() {
        assert_eq!(Start::new(None, Some(500), true), Start::Server);
        assert_eq!(Start::new(None, None, false), Start::Server);
        assert_eq!(Start::Server.low_position_advice(), None);
        assert!(!Start::Server.resettable());
    }
}
