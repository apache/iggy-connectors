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

-- Removes what the Oracle source tests and the setup left behind: the test outbound servers and schemas that the tests
-- recorded in the table IGGYT_OWNED of the XStream administrator, and then the administrator when the setup created it.
-- Objects that the tests did not record stay, also when their names look like test names. Run as SYSDBA in the CDB root, and name the PDBs that hold
-- test schemas, one or two:
--   sqlplus / as sysdba @xstream_teardown.sql c##xstrmadmin ORCLPDB1 [ORCLPDB2]
-- It needs a CDB. On a non-CDB, drop the test servers, the test users and the administrator by hand.
-- Outbound servers that you made for real use are not touched, but the administrator cannot be dropped while they exist.
-- The administrator is dropped only when xstream_setup_19c.sql created it, which the table IGGYT_ADMIN_CREATED in the
-- account proves. An account that existed before the setup, or that a version of the setup without that table made, stays.
-- An account that holds any object besides the two tables of the harness stays untouched, and the script says so. The
-- account is dropped without CASCADE as a second guard.
-- Test objects from a version of the tests that did not record them are not removed. Drop them by hand.
-- The script stops when a recorded object is younger than 6 hours (STALE_AFTER_SECONDS in tests/oracle/fixture.rs),
-- because a suite may still be running. If the run that made it is dead, set created_at of its rows to 0 and run the
-- script again: UPDATE <administrator>.IGGYT_OWNED SET created_at = 0 WHERE name = '<name>'. Do not delete the rows,
-- because the script finds the servers and schemas only through them. The script drops only rows older than the cutoff
-- that it takes once at the start, so a suite that starts during the run loses nothing, and the script then stops before
-- it drops the administrator. It also stops when a recorded schema is in a PDB that you did not name.
-- Do not start a suite while the script runs.
-- The script stops at the first other error and drops no schema before every test server is gone. Fix the error and run
-- it again.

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
COLUMN cutoff NEW_VALUE cutoff NOPRINT
SELECT ROUND((CAST(SYS_EXTRACT_UTC(SYSTIMESTAMP) AS DATE) - DATE '1970-01-01') * 86400) - 21600 AS cutoff FROM dual;

DECLARE
  registry VARCHAR2(300) := DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name')) || '.IGGYT_OWNED';
  names SYS.ODCIVARCHAR2LIST;
  found NUMBER;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&admin_name') AND table_name = 'IGGYT_OWNED';
  IF found = 0 THEN
    RETURN;
  END IF;
  EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM ' || registry || ' WHERE created_at >= &cutoff' INTO found;
  IF found > 0 THEN
    RAISE_APPLICATION_ERROR(-20001, found || ' recorded test objects are younger than 6 hours, a suite may be running');
  END IF;
  EXECUTE IMMEDIATE 'SELECT name FROM ' || registry || ' WHERE kind = ''SERVER'' AND created_at < &cutoff' BULK COLLECT INTO names;
  FOR i IN 1 .. names.COUNT LOOP
    SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = names(i);
    IF found > 0 THEN
      DBMS_XSTREAM_ADM.DROP_OUTBOUND(names(i));
    END IF;
  END LOOP;
  EXECUTE IMMEDIATE 'DELETE FROM ' || registry || ' WHERE kind = ''SERVER'' AND created_at < &cutoff';
  COMMIT;
END;
/

@@xstream_teardown_pdb.sql &admin_name &2 &cutoff
@@xstream_teardown_pdb.sql &admin_name &second_pdb &cutoff

DECLARE
  found NUMBER;
  remaining NUMBER := 0;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&admin_name') AND table_name = 'IGGYT_OWNED';
  IF found > 0 THEN
    EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name')) || '.IGGYT_OWNED' INTO remaining;
  END IF;
  IF remaining > 0 THEN
    RAISE_APPLICATION_ERROR(-20002, remaining || ' recorded test objects remain: a schema is in a PDB that was not named (name it and run the script again), or a suite started during the run (wait for it, then run the script again)');
  END IF;
END;
/

DECLARE
  found NUMBER;
  others NUMBER;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_users WHERE username = UPPER('&admin_name');
  IF found = 0 THEN
    RETURN;
  END IF;
  SELECT (SELECT COUNT(*) FROM dba_objects WHERE owner = UPPER('&admin_name') AND object_type NOT IN ('INDEX', 'LOB') AND object_name NOT IN ('IGGYT_OWNED', 'IGGYT_ADMIN_CREATED'))
       + (SELECT COUNT(*) FROM dba_indexes WHERE owner = UPPER('&admin_name') AND table_name NOT IN ('IGGYT_OWNED', 'IGGYT_ADMIN_CREATED'))
    INTO others FROM dual;
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&admin_name') AND table_name = 'IGGYT_ADMIN_CREATED';
  IF found = 0 THEN
    DBMS_OUTPUT.PUT_LINE('The account &admin_name was not created by xstream_setup_19c.sql, so it stays. Drop it by hand if it is yours.');
  ELSIF others > 0 THEN
    DBMS_OUTPUT.PUT_LINE('The account &admin_name holds ' || others || ' objects besides the harness tables, so it stays and nothing in it is dropped.');
  ELSE
    -- The account is dropped without CASCADE as a second guard, so an object that appears after the check above still
    -- keeps the account (ORA-01922).
    FOR harness IN (SELECT table_name FROM dba_tables WHERE owner = UPPER('&admin_name') AND table_name IN ('IGGYT_OWNED', 'IGGYT_ADMIN_CREATED')) LOOP
      EXECUTE IMMEDIATE 'DROP TABLE ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name')) || '.' || harness.table_name || ' PURGE';
    END LOOP;
    BEGIN
      EXECUTE IMMEDIATE 'DROP USER ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&admin_name'));
    EXCEPTION
      WHEN OTHERS THEN
        IF SQLCODE != -1922 THEN
          RAISE;
        END IF;
        DBMS_OUTPUT.PUT_LINE('The account &admin_name got another object during the run, so it stays. The harness tables are gone.');
    END;
  END IF;
END;
/
EXIT
