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

-- Helper of xstream_teardown.sql. Drops the test schemas that IGGYT_OWNED records for one PDB and deletes their rows.
-- A PL/SQL block can switch the session into one PDB, and a second switch fails with ORA-01031, so each PDB has a block,
-- and a plain statement returns to the root.
--   @xstream_teardown_pdb.sql <administrator> <pdb> <cutoff>
-- Only rows with created_at below the cutoff (seconds since the epoch) are dropped and deleted.

WHENEVER SQLERROR EXIT FAILURE
SET VERIFY OFF
DECLARE
  registry VARCHAR2(300) := DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&1')) || '.IGGYT_OWNED';
  names SYS.ODCIVARCHAR2LIST;
  found NUMBER;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&1') AND table_name = 'IGGYT_OWNED';
  IF found = 0 THEN
    RETURN;
  END IF;
  EXECUTE IMMEDIATE 'SELECT name FROM ' || registry || ' WHERE kind = ''SCHEMA'' AND pdb = :1 AND created_at < &3' BULK COLLECT INTO names USING UPPER('&2');
  IF names.COUNT > 0 THEN
    EXECUTE IMMEDIATE 'ALTER SESSION SET CONTAINER = ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&2'));
    FOR i IN 1 .. names.COUNT LOOP
      SELECT COUNT(*) INTO found FROM dba_users WHERE username = names(i);
      IF found > 0 THEN
        EXECUTE IMMEDIATE 'DROP USER ' || DBMS_ASSERT.SIMPLE_SQL_NAME(names(i)) || ' CASCADE';
      END IF;
    END LOOP;
  END IF;
END;
/
ALTER SESSION SET CONTAINER = CDB$ROOT;
DECLARE
  found NUMBER;
BEGIN
  SELECT COUNT(*) INTO found FROM dba_tables WHERE owner = UPPER('&1') AND table_name = 'IGGYT_OWNED';
  IF found > 0 THEN
    EXECUTE IMMEDIATE 'DELETE FROM ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&1')) || '.IGGYT_OWNED WHERE kind = ''SCHEMA'' AND pdb = :1 AND created_at < &3' USING UPPER('&2');
    COMMIT;
  END IF;
END;
/
