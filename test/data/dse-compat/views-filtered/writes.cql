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

-- Writes to v.f, replayed as they are on v.rf by the tests. A line "-- flush" flushes keyspace v, "-- sleep <seconds>"
-- waits. Every write has its timestamp.
INSERT INTO v.f (k, c, a, b, v) VALUES (1, 1, 1, 1, 1) USING TIMESTAMP 10;
INSERT INTO v.f (k, c, a, b, v) VALUES (2, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET a = 2 WHERE k = 2 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (3, 1, 2, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET a = 1 WHERE k = 3 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (4, 1, 1, 1, 1) USING TIMESTAMP 10;
DELETE a FROM v.f USING TIMESTAMP 20 WHERE k = 4 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (5, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET a = 2 WHERE k = 5 AND c = 1;
UPDATE v.f USING TIMESTAMP 30 SET a = 1 WHERE k = 5 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (6, 1, 1, 1, 1) USING TIMESTAMP 20;
UPDATE v.f USING TIMESTAMP 10 SET a = 2 WHERE k = 6 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (7, 1, 2, 1, 1) USING TIMESTAMP 20;
UPDATE v.f USING TIMESTAMP 10 SET a = 1 WHERE k = 7 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (8, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET v = 2 WHERE k = 8 AND c = 1;
UPDATE v.f USING TIMESTAMP 10 SET a = 1, b = 1, v = 1 WHERE k = 9 AND c = 1;
UPDATE v.f USING TIMESTAMP 20 SET a = 2 WHERE k = 9 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (10, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET b = 5 WHERE k = 10 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (11, 1, 2, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET b = 5 WHERE k = 11 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (12, 1, 1, 1, 1) USING TIMESTAMP 10 AND TTL 10;
INSERT INTO v.f (k, c, a, b, v) VALUES (13, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 AND TTL 10 SET a = 1 WHERE k = 13 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (14, 1, 1, 1, 1) USING TIMESTAMP 10;
DELETE FROM v.f USING TIMESTAMP 20 WHERE k = 14 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (15, 1, 1, 1, 1) USING TIMESTAMP 10;
DELETE FROM v.f USING TIMESTAMP 20 WHERE k = 15 AND c > 0;
INSERT INTO v.f (k, c, a, b, v) VALUES (16, 1, 1, 1, 1) USING TIMESTAMP 30;
DELETE FROM v.f USING TIMESTAMP 20 WHERE k = 16 AND c = 1;
UPDATE v.f USING TIMESTAMP 10 SET a = 1, v = 1 WHERE k = 17 AND c = 1;
DELETE a FROM v.f USING TIMESTAMP 20 WHERE k = 17 AND c = 1;
-- flush
UPDATE v.f USING TIMESTAMP 30 SET a = 1 WHERE k = 17 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (18, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET a = 2 WHERE k = 18 AND c = 1;
UPDATE v.f USING TIMESTAMP 30 SET b = 2 WHERE k = 18 AND c = 1;
UPDATE v.f USING TIMESTAMP 15 SET a = 1 WHERE k = 18 AND c = 1;
INSERT INTO v.f (k, c, a) VALUES (19, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET v = 3 WHERE k = 19 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (20, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET a = 2 WHERE k = 20 AND c = 1;
UPDATE v.f USING TIMESTAMP 30 SET v = 2 WHERE k = 20 AND c = 1;
UPDATE v.f USING TIMESTAMP 40 SET a = 1 WHERE k = 20 AND c = 1;
INSERT INTO v.f (k, c, a, b, v) VALUES (21, 1, 1, 1, 1) USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 AND TTL 10 SET b = 7 WHERE k = 21 AND c = 1;
UPDATE v.f USING TIMESTAMP 10 AND TTL 10 SET a = 1, b = 1 WHERE k = 22 AND c = 1;
UPDATE v.f USING TIMESTAMP 20 SET v = 4 WHERE k = 22 AND c = 1;
INSERT INTO v.f (k, c, a, b, v, s) VALUES (23, 1, 1, 7, 1, 'x') USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET s = 'y', b = 3 WHERE k = 23 AND c = 1;
UPDATE v.f USING TIMESTAMP 30 SET s = 'x', b = 8 WHERE k = 23 AND c = 1;
INSERT INTO v.f (k, c, a, b, v, s) VALUES (24, 1, 2, 2, 1, 'y') USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 SET v = 2, s = 'x', b = 9 WHERE k = 24 AND c = 1;
UPDATE v.f USING TIMESTAMP 30 SET v = 1 WHERE k = 24 AND c = 1;
DELETE s FROM v.f USING TIMESTAMP 40 WHERE k = 24 AND c = 1;
UPDATE v.f USING TIMESTAMP 10 AND TTL 10 SET s = 'x', v = 1, b = 6 WHERE k = 25 AND c = 1;
INSERT INTO v.f (k, c, a, b, v, s) VALUES (26, 1, 1, 5, 1, 'x') USING TIMESTAMP 10;
UPDATE v.f USING TIMESTAMP 20 AND TTL 10 SET b = 4 WHERE k = 26 AND c = 1;
-- flush
-- sleep 11
UPDATE v.f USING TIMESTAMP 50 SET b = 9 WHERE k = 13 AND c = 1;
UPDATE v.f USING TIMESTAMP 50 SET b = 9 WHERE k = 21 AND c = 1;
UPDATE v.f USING TIMESTAMP 50 SET a = 1 WHERE k = 22 AND c = 1;
UPDATE v.f USING TIMESTAMP 50 SET a = 1, b = 6 WHERE k = 12 AND c = 1;
UPDATE v.f USING TIMESTAMP 50 SET v = 1 WHERE k = 25 AND c = 1;
UPDATE v.f USING TIMESTAMP 50 SET a = 1 WHERE k = 26 AND c = 1;
