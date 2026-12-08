-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- Removes what the Oracle source tests and the setup left behind: the test outbound servers and schemas (names of the
-- form IGGYT_<six hex digits>_<number>, as the tests make them, so a schema with the prefix and another name stays) and
-- the XStream administrator. Run as SYSDBA in the CDB root, and name the PDBs that hold test
-- schemas, one or two:
--   sqlplus / as sysdba @xstream_teardown.sql c##xstrmadmin ORCLPDB1 [ORCLPDB2]
-- It needs a CDB. On a non-CDB, drop the IGGYT_ servers, the IGGYT_ users and the administrator by hand.
-- Outbound servers that you made for real use are not touched, but the administrator cannot be dropped while they exist.
-- The script stops at the first error and drops no schema before every test server is gone. Fix the error and run it again.

WHENEVER SQLERROR EXIT FAILURE
SET SERVEROUTPUT ON VERIFY OFF
DEFINE admin_name = '&1'
-- Defines the optional third argument as empty when it is missing. Otherwise SQL*Plus stops and asks for it.
SET TERMOUT OFF
COLUMN optional_pdb NEW_VALUE 3 NOPRINT
SELECT NULL AS optional_pdb FROM dual WHERE 1 = 0;
SET TERMOUT ON
COLUMN second_pdb NEW_VALUE second_pdb NOPRINT
SELECT NVL('&3', '&2') AS second_pdb FROM dual;

BEGIN
  FOR old IN (SELECT server_name FROM dba_xstream_outbound WHERE REGEXP_LIKE(server_name, '^IGGYT_[0-9A-F]{6}_[0-9]+$')) LOOP
    DBMS_XSTREAM_ADM.DROP_OUTBOUND(old.server_name);
  END LOOP;
END;
/

ALTER SESSION SET CONTAINER = &2;
BEGIN
  FOR old IN (SELECT username FROM dba_users WHERE REGEXP_LIKE(username, '^IGGYT_[0-9A-F]{6}_[0-9]+$')) LOOP
    EXECUTE IMMEDIATE 'DROP USER ' || old.username || ' CASCADE';
  END LOOP;
END;
/

ALTER SESSION SET CONTAINER = &second_pdb;
BEGIN
  FOR old IN (SELECT username FROM dba_users WHERE REGEXP_LIKE(username, '^IGGYT_[0-9A-F]{6}_[0-9]+$')) LOOP
    EXECUTE IMMEDIATE 'DROP USER ' || old.username || ' CASCADE';
  END LOOP;
END;
/

ALTER SESSION SET CONTAINER = CDB$ROOT;
BEGIN
  FOR old IN (SELECT username FROM dba_users WHERE username = UPPER('&admin_name')) LOOP
    EXECUTE IMMEDIATE 'DROP USER ' || old.username || ' CASCADE';
  END LOOP;
END;
/
EXIT
