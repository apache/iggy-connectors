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

-- Removes what the Oracle source tests and the setup left behind: the test outbound servers and schemas, and then the
-- administrator when the setup created it. A test object is one whose name matches IGGYT_<8 hex digits>_<4 hex digits>_<number>.
-- Other objects stay, also when they start with IGGYT. Run as SYSDBA in the CDB root, and name the administrator and the
-- PDBs that hold test schemas, one or two:
--   sqlplus / as sysdba @xstream_teardown.sql c##xstrmadmin ORCLPDB1 [ORCLPDB2]
-- It needs a CDB. On a non-CDB, drop the test servers, the test users and the administrator by hand.
-- It drops every test object regardless of age, so do not run it while a suite runs. The tests remove the leftovers of a
-- dead run themselves, but only after 6 hours (STALE_AFTER_SECONDS in tests/oracle/fixture.rs). Use this script to remove
-- them sooner.
-- Outbound servers that you made for real use are not touched, but the administrator cannot be dropped while they exist.
-- The administrator is dropped only when xstream_setup_19c.sql created it, which the table IGGYT_ADMIN_CREATED in the
-- account proves. An account that existed before the setup, or that a version of the setup without that table made, stays.
-- An account that holds any object besides that table stays untouched, and the script says so. The account is dropped
-- without CASCADE as a second guard.
-- The script stops at the first error and drops no schema before every test server is gone. Fix the error and run it
-- again.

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

DECLARE
  names SYS.ODCIVARCHAR2LIST;
BEGIN
  SELECT server_name BULK COLLECT INTO names FROM dba_xstream_outbound WHERE REGEXP_LIKE(server_name, '^IGGYT_[0-9A-F]{8}_[0-9A-F]{4}_[0-9]+$');
  FOR i IN 1 .. names.COUNT LOOP
    DBMS_XSTREAM_ADM.DROP_OUTBOUND(names(i));
  END LOOP;
END;
/

@@xstream_teardown_pdb.sql &2
@@xstream_teardown_pdb.sql &second_pdb

DECLARE
  found NUMBER;
  others NUMBER;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_users WHERE username = UPPER('&admin_name');
  IF found = 0 THEN
    RETURN;
  END IF;
  SELECT (SELECT COUNT(*) FROM dba_objects WHERE owner = UPPER('&admin_name') AND object_type NOT IN ('INDEX', 'LOB') AND object_name <> 'IGGYT_ADMIN_CREATED')
       + (SELECT COUNT(*) FROM dba_indexes WHERE owner = UPPER('&admin_name') AND table_name <> 'IGGYT_ADMIN_CREATED')
    INTO others FROM dual;
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&admin_name') AND table_name = 'IGGYT_ADMIN_CREATED';
  IF found = 0 THEN
    DBMS_OUTPUT.PUT_LINE('The account &admin_name was not created by xstream_setup_19c.sql, so it stays. Drop it by hand if it is yours.');
  ELSIF others > 0 THEN
    DBMS_OUTPUT.PUT_LINE('The account &admin_name holds ' || others || ' objects besides the marker table, so it stays and nothing in it is dropped.');
  ELSE
    -- The account is dropped without CASCADE as a second guard, so an object that appears after the check above still
    -- keeps the account (ORA-01922).
    EXECUTE IMMEDIATE 'DROP TABLE ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name')) || '.IGGYT_ADMIN_CREATED PURGE';
    BEGIN
      EXECUTE IMMEDIATE 'DROP USER ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name'));
    EXCEPTION
      WHEN OTHERS THEN
        -- The marker comes back so that a second run still knows that the setup created the account.
        EXECUTE IMMEDIATE 'CREATE TABLE ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name')) || '.IGGYT_ADMIN_CREATED (created_by_setup NUMBER)';
        IF SQLCODE != -1922 THEN
          RAISE;
        END IF;
        DBMS_OUTPUT.PUT_LINE('The account &admin_name got another object during the run, so it stays with its marker table.');
    END;
  END IF;
END;
/
EXIT
