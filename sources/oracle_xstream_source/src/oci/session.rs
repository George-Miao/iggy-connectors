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

use std::ptr::{null, null_mut};
use std::sync::Arc;
use std::time::{Duration, Instant};

use secrecy::ExposeSecret;

use super::loader::{Client, Handle, Sword, Text};
use super::value::{
    DateTimeParts, SQLT_TIMESTAMP_LTZ, SQLT_TIMESTAMP_TZ, decode_date, decode_scalar,
    format_timestamp, is_datetime_descriptor,
};
use crate::config::OracleSourceConfig;
use crate::stream::{
    Column, DdlChange, LcrStream, Operation, Received, RowChange, StreamError, Value, forwards_ddl,
};

const OCI_SUCCESS: Sword = 0;
const OCI_SUCCESS_WITH_INFO: Sword = 1;
const OCI_NO_DATA: Sword = 100;
const OCI_STILL_EXECUTING: Sword = -3123;
const OCI_DEFAULT: u32 = 0;
const OCI_THREADED: u32 = 1;
const OCI_OBJECT: u32 = 2;
const HTYPE_ENV: u32 = 1;
const HTYPE_ERROR: u32 = 2;
const HTYPE_SVCCTX: u32 = 3;
const HTYPE_SERVER: u32 = 8;
const HTYPE_SESSION: u32 = 9;
const ATTR_SERVER: u32 = 6;
const ATTR_SESSION: u32 = 7;
const ATTR_USERNAME: u32 = 22;
const ATTR_PASSWORD: u32 = 23;
const ATTR_CALL_TIMEOUT: u32 = 531;
const CRED_RDBMS: u32 = 1;
const LCR_XDDL: u8 = 4;
const COLUMN_VALUE_OLD: u16 = 0;
const COLUMN_VALUE_NEW: u16 = 1;
const MORE_ROW_DATA: u64 = 1;
const COLUMN_AL16UTF16: u64 = 0x10;
/// Oracle character set id of AL32UTF8. Passing it to `OCIEnvNlsCreate` makes the client independent of `NLS_LANG`.
const CHARSET_AL32UTF8: u16 = 873;
const POSITION_CAPACITY: u16 = 256;
const ERROR_MESSAGE_CAPACITY: u32 = 1024;
/// Oracle allows at most 1000 columns per table.
const MAX_COLUMNS: u16 = 1000;
const OCI_DATE_BUFFER: usize = 16;
const DETACH_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);
/// Longest time one OCI call waits for the database. Without it a receive on a connection that died without a reset
/// blocks until the host's TCP timeouts end it. An idle receive returns after about 2 seconds, so 10 seconds is no
/// limit on a healthy one (measured on 19c).
const CALL_TIMEOUT_MS: u32 = 10_000;

const COMMAND_COMMIT: &str = "COMMIT";
const COMMAND_INSERT: &str = "INSERT";
const COMMAND_UPDATE: &str = "UPDATE";
const COMMAND_DELETE: &str = "DELETE";

/// One attached `XStream` Out session. All raw handles are owned here and released in `Drop`.
///
/// OCI calls are made from whichever blocking thread the caller picks, one call at a time: the source moves the
/// session out of its mutex for the duration of a call, so two threads never use the handles together.
pub struct Session {
    client: Arc<Client>,
    env: Handle,
    error: Handle,
    server: Handle,
    service: Handle,
    user: Handle,
    server_attached: bool,
    authenticated: bool,
    buffers: ColumnBuffers,
    /// Database that this attachment accepts: the saved one, or the one named by the first LCR. An empty name means
    /// that none is known yet.
    source_database: String,
}

// SAFETY: the handles are plain OCI pointers with no thread affinity when the environment is created with
// OCI_THREADED, and the owner never uses them from two threads at once (see the type documentation).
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
    /// The database of this LCR, when it differs from the one of the first LCR.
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
    /// Connects and attaches to the outbound server. `position` is the saved position, or `None` to let the
    /// server derive the start from its processed low position. `expected_database` is the database that the saved
    /// state belongs to: a change from any other database ends the stream with an error.
    pub fn connect(
        client: Arc<Client>,
        config: &OracleSourceConfig,
        position: Option<&[u8]>,
        expected_database: Option<&str>,
    ) -> Result<Self, StreamError> {
        let mut session = Self {
            client,
            env: null_mut(),
            error: null_mut(),
            server: null_mut(),
            service: null_mut(),
            user: null_mut(),
            server_attached: false,
            authenticated: false,
            buffers: ColumnBuffers::new(),
            source_database: expected_database.unwrap_or_default().to_owned(),
        };
        session.open(config, position)?;
        Ok(session)
    }

    fn open(
        &mut self,
        config: &OracleSourceConfig,
        position: Option<&[u8]>,
    ) -> Result<(), StreamError> {
        let client = Arc::clone(&self.client);
        // SAFETY: every pointer passed below is either null where OCI documents null, or a handle allocated
        // in this function, or a buffer that outlives the call.
        unsafe {
            let env_status = (client.env_nls_create)(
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
            if !succeeded(env_status) {
                return Err(StreamError::Oci {
                    operation: "OCIEnvNlsCreate",
                    code: env_status,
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
                let rc = (client.handle_alloc)(self.env, handle, kind, 0, null_mut());
                if rc != OCI_SUCCESS {
                    return Err(StreamError::Oci {
                        operation: "OCIHandleAlloc",
                        code: rc,
                        message: format!("handle type {kind}"),
                    });
                }
            }
            let connect = config.connect_string.as_bytes();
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
            for (kind, text) in [
                (ATTR_USERNAME, config.username.as_str()),
                (ATTR_PASSWORD, config.password.expose_secret()),
            ] {
                let rc = (client.attr_set)(
                    self.user,
                    HTYPE_SESSION,
                    text.as_ptr().cast_mut().cast(),
                    u32::try_from(text.len()).map_err(|_| {
                        StreamError::Protocol("credential exceeds the OCI length limit".to_owned())
                    })?,
                    kind,
                    self.error,
                );
                self.check(rc, "OCIAttrSet credentials")?;
            }
            self.check(
                (client.session_begin)(
                    self.service,
                    self.error,
                    self.user,
                    CRED_RDBMS,
                    OCI_DEFAULT,
                ),
                "OCISessionBegin",
            )?;
            self.authenticated = true;
            self.set_service_attr(self.user, ATTR_SESSION, "OCIAttrSet session")?;
            let mut call_timeout = CALL_TIMEOUT_MS;
            self.check(
                (client.attr_set)(
                    self.service,
                    HTYPE_SVCCTX,
                    (&raw mut call_timeout).cast(),
                    0,
                    ATTR_CALL_TIMEOUT,
                    self.error,
                ),
                "OCIAttrSet call timeout",
            )?;
        }
        self.attach(&config.outbound_server, position)
    }

    fn attach(&self, server: &str, position: Option<&[u8]>) -> Result<(), StreamError> {
        let name = server.as_bytes();
        let position_ptr = position.map_or(null(), <[u8]>::as_ptr);
        let position_len = u16::try_from(position.unwrap_or_default().len()).map_err(|_| {
            StreamError::Protocol("position exceeds the OCI length limit".to_owned())
        })?;
        // SAFETY: the live session owns both handles and the borrowed buffers outlive the call.
        unsafe {
            self.check(
                (self.client.out_attach)(
                    self.service,
                    self.error,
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
                "OCIXStreamOutAttach",
            )
        }
    }

    fn set_service_attr(
        &self,
        value: Handle,
        kind: u32,
        operation: &'static str,
    ) -> Result<(), StreamError> {
        // SAFETY: the service context, `value` and the error handle are live handles of this session.
        let rc = unsafe {
            (self.client.attr_set)(self.service, HTYPE_SVCCTX, value, 0, kind, self.error)
        };
        self.check(rc, operation)
    }

    fn check(&self, rc: Sword, operation: &'static str) -> Result<(), StreamError> {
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
            (self.client.ddl_info_get)(
                self.service,
                self.error,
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
        self.check(rc, "OCILCRDDLInfoGet")?;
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
            (self.client.header_get)(
                self.service,
                self.error,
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
        self.check(rc, "OCILCRHeaderGet")?;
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

    /// Remembers the database of the first LCR and returns the name of any other one. Comparing bytes keeps the
    /// common case free of allocations.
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
            (self.client.row_column_info_get)(
                self.service,
                self.error,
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
        self.check(rc, "OCILCRRowColumnInfoGet")?;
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
            let date_rc = (self.client.date_time_get_date)(
                self.env,
                self.error,
                descriptor,
                &raw mut year,
                &raw mut month,
                &raw mut day,
            );
            let time_rc = (self.client.date_time_get_time)(
                self.env,
                self.error,
                descriptor,
                &raw mut hour,
                &raw mut minute,
                &raw mut second,
                &raw mut nanoseconds,
            );
            let offset_rc = if dtype == SQLT_TIMESTAMP_TZ {
                (self.client.date_time_get_offset)(
                    self.env,
                    self.error,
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
                (self.client.chunk_receive)(
                    self.service,
                    self.error,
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
                self.check(rc, "OCIXStreamOutChunkReceive")?;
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
    fn receive(&mut self, wanted: &dyn Fn(&str) -> bool) -> Result<Received, StreamError> {
        let mut lcr: Handle = null_mut();
        let (mut lcr_type, mut flags) = (0u8, 0u64);
        let mut fetch_position = [0u8; POSITION_CAPACITY as usize];
        let mut fetch_len = POSITION_CAPACITY;
        // SAFETY: the out parameters are live locals and the position buffer has the stated capacity.
        let rc = unsafe {
            (self.client.out_receive)(
                self.service,
                self.error,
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
            self.check(rc, "OCIXStreamOutLCRReceive")?;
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
            (self.client.out_lwm_set)(
                self.service,
                self.error,
                position.as_ptr(),
                u16::try_from(position.len()).map_err(|_| {
                    StreamError::Protocol("position exceeds the OCI length limit".to_owned())
                })?,
                OCI_DEFAULT,
            )
        };
        self.check(rc, "OCIXStreamOutProcessedLWMSet")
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
        let rc = unsafe { (self.client.out_detach)(self.service, self.error, OCI_DEFAULT) };
        self.check(rc, "OCIXStreamOutDetach")
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let client = &self.client;
        // SAFETY: each handle is released at most once, in reverse order of creation, and only if it was created.
        unsafe {
            if self.authenticated {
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

fn mark_unsupported(columns: &mut [Column], name: &str) {
    for column in columns.iter_mut().filter(|column| column.name == name) {
        column.value = Value::Unsupported;
    }
}

const fn succeeded(rc: Sword) -> bool {
    rc == OCI_SUCCESS || rc == OCI_SUCCESS_WITH_INFO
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
}
