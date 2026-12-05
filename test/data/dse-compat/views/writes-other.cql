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

INSERT INTO v.t2 (k, c, ti, si, d, tm, du, l, ld, st, m, u, fu, fl, s) VALUES (1, 1, 1, 2, '2020-01-01', '10:00:00', 1h, [1, 2], ['2020-01-02'], {'a'}, {1: 1}, {street: 'a', since: '2020-01-03'}, {street: 'b', since: '2020-01-04'}, [3], 7) USING TIMESTAMP 1;
INSERT INTO v.t2 (k, c, ti, u) VALUES (2, 1, 2, {street: 'c'}) USING TIMESTAMP 1;
DELETE l[0] FROM v.t2 USING TIMESTAMP 2 WHERE k = 1 AND c = 1;
UPDATE v.t2 USING TIMESTAMP 3 SET m = m + {2: 2}, st = st - {'a'} WHERE k = 1 AND c = 1;
UPDATE v.t2 USING TIMESTAMP 4 SET u.street = 'd' WHERE k = 2 AND c = 1;
INSERT INTO v.tg (k, c, a, b, x) VALUES (1, 1, 1, 1, 1) USING TIMESTAMP 1;
INSERT INTO v.tg (k, c, a) VALUES (2, 1, 2) USING TIMESTAMP 1;
UPDATE v.tg USING TIMESTAMP 2 SET b = 2 WHERE k = 3 AND c = 1;
UPDATE v.tg USING TIMESTAMP 2 SET x = 3 WHERE k = 4 AND c = 1;
INSERT INTO v.tadd (k, c, a) VALUES (1, 1, 1) USING TIMESTAMP 1;
UPDATE v.tadd USING TIMESTAMP 1 SET a = 2 WHERE k = 2 AND c = 1;
