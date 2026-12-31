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

CREATE TABLE v.t1 (k int, c int, v int, a int, b int, s int static, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.t1_v AS SELECT k, c, v, a, b FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.t1_keyonly AS SELECT k, c FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.t1_sub AS SELECT k, c, a FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (k, c);
CREATE MATERIALIZED VIEW v.t1_filt AS SELECT k, c, v FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c);
CREATE MATERIALIZED VIEW v.t1_filt_sel AS SELECT k, c, a, b FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.t1_two AS SELECT k, c, v, a FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL PRIMARY KEY (k, c, v, a);
CREATE MATERIALIZED VIEW v.t1_vf AS SELECT k, c, v, b FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a = 1 PRIMARY KEY (v, k, c);
CREATE TABLE v.rt1 (k int, c int, v int, a int, b int, s int static, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.rt1_v AS SELECT k, c, v, a, b FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.rt1_keyonly AS SELECT k, c FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rt1_sub AS SELECT k, c, a FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (k, c);
CREATE MATERIALIZED VIEW v.rt1_filt AS SELECT k, c, v FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c);
CREATE MATERIALIZED VIEW v.rt1_filt_sel AS SELECT k, c, a, b FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rt1_two AS SELECT k, c, v, a FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL PRIMARY KEY (k, c, v, a);
CREATE MATERIALIZED VIEW v.rt1_vf AS SELECT k, c, v, b FROM v.rt1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a = 1 PRIMARY KEY (v, k, c);
CREATE TYPE v.addr (street text, since date);
CREATE TABLE v.t2 (k int, c int, ti tinyint, si smallint, d date, tm time, du duration, l list<int>, ld list<date>, st set<text>, m map<int, int>, u addr, fu frozen<addr>, fl frozen<list<int>>, s int static, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.t2_keyonly AS SELECT k, c FROM v.t2 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.t2_ti AS SELECT k, c, ti, l, u FROM v.t2 WHERE k IS NOT NULL AND c IS NOT NULL AND ti IS NOT NULL PRIMARY KEY (ti, k, c);
CREATE TABLE v.tg (k int, c int, a int, b int, x int, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.tg_sub AS SELECT k, c, a FROM v.tg WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.tg_sel AS SELECT k, c, a, x FROM v.tg WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE TABLE v.tadd (k int, c int, a int, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.tadd_all AS SELECT * FROM v.tadd WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.tadd_sub AS SELECT k, c FROM v.tadd WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.tadd_a AS SELECT k, c, a FROM v.tadd WHERE k IS NOT NULL AND c IS NOT NULL AND a IS NOT NULL PRIMARY KEY (a, k, c);
