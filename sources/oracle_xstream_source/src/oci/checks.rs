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

//! Checks that run once at `open`, on the login that the XStream attach uses, before the attach.

use super::connection::Connection;
use super::statement::Select;
use crate::stream::{SetupError, StreamError};

const OUTBOUND_VIEW: &str = "DBA_XSTREAM_OUTBOUND";
const STATUS_ABORTED: &str = "ABORTED";
const OUTBOUND_SERVER: Select = Select::new(
    "SELECT status, source_database, connect_user, SYS_CONTEXT('USERENV', 'SESSION_USER') \
     FROM dba_xstream_outbound WHERE UPPER(server_name) = UPPER(:1)",
);

/// What the check read about the outbound server.
struct OutboundRow {
    status: String,
    source_database: Option<String>,
    connect_user: Option<String>,
    login_user: String,
}

/// Refuses an outbound server that does not exist, is aborted, or belongs to another connect user. Returns the
/// database that the server captures from, which the connector expects in every LCR.
///
/// An `ATTACHED` server is not refused: after a killed runtime Oracle still shows the old client as attached until it
/// notices the dead connection, and the attach retry handles that.
pub(super) fn outbound_server(
    connection: &Connection,
    name: &str,
) -> Result<Option<String>, StreamError> {
    let mut rows = connection
        .query(OUTBOUND_SERVER, &[name], 4)
        .map_err(|error| error.or_missing_privilege(OUTBOUND_VIEW))?;
    let row = rows
        .fetch()
        .map_err(|error| error.or_missing_privilege(OUTBOUND_VIEW))?
        .map(|mut columns| {
            let mut next = || columns.remove(0);
            OutboundRow {
                status: next().unwrap_or_default(),
                source_database: next(),
                connect_user: next(),
                login_user: next().unwrap_or_default(),
            }
        });
    judge_outbound(name, row).map_err(StreamError::Setup)
}

fn judge_outbound(name: &str, row: Option<OutboundRow>) -> Result<Option<String>, SetupError> {
    let name = name.to_owned();
    let Some(row) = row else {
        return Err(SetupError::MissingServer { name });
    };
    if row.status == STATUS_ABORTED {
        return Err(SetupError::AbortedServer { name });
    }
    if let Some(connect_user) = row.connect_user
        && connect_user != row.login_user
    {
        return Err(SetupError::OtherConnectUser {
            name,
            user: row.login_user,
            connect_user,
        });
    }
    Ok(row.source_database)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(status: &str, connect_user: Option<&str>) -> Option<OutboundRow> {
        Some(OutboundRow {
            status: status.to_owned(),
            source_database: Some("ORCLPDB1".to_owned()),
            connect_user: connect_user.map(str::to_owned),
            login_user: "C##XSTRMADMIN".to_owned(),
        })
    }

    #[test]
    fn given_no_row_when_judging_should_refuse_with_the_create_hint() {
        let error = judge_outbound("IGGY", None).unwrap_err();
        assert!(matches!(error, SetupError::MissingServer { .. }));
        assert!(error.to_string().contains("CREATE_OUTBOUND"));
    }

    #[test]
    fn given_status_aborted_when_judging_should_refuse() {
        assert!(matches!(
            judge_outbound("IGGY", row(STATUS_ABORTED, None)),
            Err(SetupError::AbortedServer { .. })
        ));
    }

    #[test]
    fn given_status_attached_or_disabled_when_judging_should_return_the_database() {
        for status in ["ATTACHED", "DISABLED", "DETACHED"] {
            assert_eq!(
                judge_outbound("IGGY", row(status, Some("C##XSTRMADMIN"))),
                Ok(Some("ORCLPDB1".to_owned()))
            );
        }
    }

    #[test]
    fn given_another_connect_user_when_judging_should_name_both_users() {
        let error = judge_outbound("IGGY", row("DETACHED", Some("OTHER"))).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("C##XSTRMADMIN") && message.contains("OTHER"));
    }

    #[test]
    fn given_no_connect_user_when_judging_should_not_restrict_the_login() {
        assert!(judge_outbound("IGGY", row("DETACHED", None)).is_ok());
    }
}
