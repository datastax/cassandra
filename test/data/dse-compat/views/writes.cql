-- Copyright IBM Corp.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Writes to v.t1, replayed as they are on v.lt and, by the tests, on v.rt1 and v.rlt. A line "-- flush" flushes
-- keyspace v, "-- sleep <seconds>" waits. Every write has its timestamp.
-- A (k = 1): the view key column moved back with lower timestamps (CASSANDRA-11500)
INSERT INTO v.t1 (k, c, v, a, b) VALUES (1, 1, 1, 1, 1) USING TIMESTAMP 0;
UPDATE v.t1 USING TIMESTAMP 10 SET b = 2 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 2 SET v = 2 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 3 SET v = 1 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 4 SET v = 2 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 5 SET v = 1 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 6 SET a = 2 WHERE k = 1 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 7 SET a = 1 WHERE k = 1 AND c = 1;
-- B (k = 2, 3): out-of-order deletion of an unselected column
UPDATE v.t1 USING TIMESTAMP 10 SET b = 1 WHERE k = 2 AND c = 1;
DELETE b FROM v.t1 USING TIMESTAMP 11 WHERE k = 2 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 1 SET a = 1 WHERE k = 2 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 18 SET a = 1 WHERE k = 3 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 20 SET a = null WHERE k = 3 AND c = 1;
INSERT INTO v.t1 (k, c) VALUES (3, 1) USING TIMESTAMP 15;
-- B2 (k = 4): unselected columns rewritten older after deletions
UPDATE v.t1 USING TIMESTAMP 10 SET b = 1 WHERE k = 4 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 5 SET b = 2 WHERE k = 4 AND c = 2;
DELETE b FROM v.t1 USING TIMESTAMP 11 WHERE k = 4 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 3 SET b = 3 WHERE k = 4 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 12 SET b = 3 WHERE k = 4 AND c = 2;
DELETE b FROM v.t1 USING TIMESTAMP 13 WHERE k = 4 AND c = 2;
UPDATE v.t1 USING TIMESTAMP 6 SET a = 6 WHERE k = 4 AND c = 2;
-- E (k = 7): the filtered column switched off and on, and deleted
INSERT INTO v.t1 (k, c, v, a, b) VALUES (7, 1, 1, 1, 1) USING TIMESTAMP 0;
UPDATE v.t1 USING TIMESTAMP 10 SET a = 1 WHERE k = 7 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 11 SET a = 2 WHERE k = 7 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 12 SET a = 1 WHERE k = 7 AND c = 1;
INSERT INTO v.t1 (k, c, v, a) VALUES (7, 2, 2, 1) USING TIMESTAMP 0;
DELETE a FROM v.t1 USING TIMESTAMP 5 WHERE k = 7 AND c = 2;
-- F (k = 8): two regular base columns in the view key
INSERT INTO v.t1 (k, c, v, a) VALUES (8, 1, 1, 1) USING TIMESTAMP 1;
UPDATE v.t1 USING TIMESTAMP 5 SET v = 2 WHERE k = 8 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 3 SET a = 2 WHERE k = 8 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 6 SET v = 1 WHERE k = 8 AND c = 1;
DELETE a FROM v.t1 USING TIMESTAMP 4 WHERE k = 8 AND c = 1;
-- H (k = 9, 19): an unselected static column
UPDATE v.t1 USING TIMESTAMP 1 SET a = 1 WHERE k = 9 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 2 SET s = 1 WHERE k = 9;
DELETE a FROM v.t1 USING TIMESTAMP 3 WHERE k = 9 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 1 SET s = 5 WHERE k = 19;
-- K1 (k = 10, 11): equal timestamps, two values for the key column, in both orders
UPDATE v.t1 USING TIMESTAMP 5 SET v = 1 WHERE k = 10 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 5 SET v = 2 WHERE k = 10 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 5 SET v = 2 WHERE k = 11 AND c = 1;
-- K2 (k = 12): the key column deleted, then set back older than another column
INSERT INTO v.t1 (k, c, v, b) VALUES (12, 1, 1, 1) USING TIMESTAMP 1;
UPDATE v.t1 USING TIMESTAMP 20 SET b = 2 WHERE k = 12 AND c = 1;
DELETE v FROM v.t1 USING TIMESTAMP 10 WHERE k = 12 AND c = 1;
-- D (k = 6): a deleted cell doesn't come back after a row deletion and a new insert (CASSANDRA-13409)
INSERT INTO v.t1 (k, c, v, b) VALUES (6, 1, 1, 3) USING TIMESTAMP 1;
-- K4 (k = 14): row deleted, written again older for one column and newer for the key
INSERT INTO v.t1 (k, c, v, b) VALUES (14, 1, 5, 5) USING TIMESTAMP 10;
DELETE FROM v.t1 USING TIMESTAMP 20 WHERE k = 14 AND c = 1;
-- range and partition deletions (k = 16, 17), cells deleted under a live row marker (k = 18)
INSERT INTO v.t1 (k, c, v, a, b) VALUES (16, 1, 1, 1, 1) USING TIMESTAMP 1;
INSERT INTO v.t1 (k, c, v, a, b) VALUES (16, 2, 2, 1, 1) USING TIMESTAMP 1;
INSERT INTO v.t1 (k, c, v, a, b) VALUES (16, 3, 3, 1, 1) USING TIMESTAMP 1;
DELETE FROM v.t1 USING TIMESTAMP 5 WHERE k = 16 AND c >= 2;
INSERT INTO v.t1 (k, c, v, a, b) VALUES (16, 3, 3, 2, 2) USING TIMESTAMP 4;
INSERT INTO v.t1 (k, c, v, a, b) VALUES (17, 1, 1, 1, 1) USING TIMESTAMP 1;
DELETE FROM v.t1 USING TIMESTAMP 2 WHERE k = 17;
INSERT INTO v.t1 (k, c, v, a) VALUES (17, 2, 2, 1) USING TIMESTAMP 3;
INSERT INTO v.t1 (k, c, v, a, b) VALUES (18, 1, 1, 1, 1) USING TIMESTAMP 1;
DELETE v, a, b FROM v.t1 USING TIMESTAMP 2 WHERE k = 18 AND c = 1;
-- flush
UPDATE v.t1 USING TIMESTAMP 5 SET v = 1 WHERE k = 11 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 11 SET v = 1 WHERE k = 12 AND c = 1;
DELETE FROM v.t1 USING TIMESTAMP 2 WHERE k = 6 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 15 SET b = 6 WHERE k = 14 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 30 SET v = 5 WHERE k = 14 AND c = 1;
-- K3 (k = 13): a TTL on the key column only
INSERT INTO v.t1 (k, c, v, b) VALUES (13, 1, 4, 4) USING TIMESTAMP 1;
UPDATE v.t1 USING TIMESTAMP 2 AND TTL 3 SET v = 4 WHERE k = 13 AND c = 1;
-- K5 (k = 15): the key column moves away and back while a column with a TTL expires
INSERT INTO v.t1 (k, c, v) VALUES (15, 1, 6) USING TIMESTAMP 1;
UPDATE v.t1 USING TIMESTAMP 50 AND TTL 3 SET b = 6 WHERE k = 15 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 2 SET v = 7 WHERE k = 15 AND c = 1;
UPDATE v.t1 USING TIMESTAMP 3 SET v = 6 WHERE k = 15 AND c = 1;
-- flush
INSERT INTO v.t1 (k, c, v) VALUES (6, 1, 1) USING TIMESTAMP 3;
-- C (k = 5): an unselected column that expires after the row marker (CASSANDRA-13127)
INSERT INTO v.t1 (k, c) VALUES (5, 1) USING TIMESTAMP 1 AND TTL 10;
-- sleep 6
UPDATE v.t1 USING TIMESTAMP 2 AND TTL 8 SET b = 0 WHERE k = 5 AND c = 1;
-- flush
