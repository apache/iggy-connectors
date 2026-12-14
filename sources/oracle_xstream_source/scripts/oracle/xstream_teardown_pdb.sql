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

-- Helper of xstream_teardown.sql. Drops the test schemas of one PDB. A PL/SQL block can switch the session into one PDB,
-- and a second switch fails with ORA-01031, so the PDB has a block, and a plain statement returns to the root.
--   @xstream_teardown_pdb.sql <pdb>

WHENEVER SQLERROR EXIT FAILURE
SET VERIFY OFF
DECLARE
  names SYS.ODCIVARCHAR2LIST;
BEGIN
  SELECT u.username BULK COLLECT INTO names FROM cdb_users u JOIN cdb_pdbs p ON p.con_id = u.con_id WHERE p.pdb_name = UPPER('&1') AND REGEXP_LIKE(u.username, '^IGGYT_[0-9A-F]{8}_[0-9A-F]{4}_[0-9]+$');
  IF names.COUNT > 0 THEN
    EXECUTE IMMEDIATE 'ALTER SESSION SET CONTAINER = ' || DBMS_ASSERT.SIMPLE_SQL_NAME(UPPER('&1'));
    FOR i IN 1 .. names.COUNT LOOP
      EXECUTE IMMEDIATE 'DROP USER ' || DBMS_ASSERT.SIMPLE_SQL_NAME(names(i)) || ' CASCADE';
    END LOOP;
  END IF;
END;
/
ALTER SESSION SET CONTAINER = CDB$ROOT;
