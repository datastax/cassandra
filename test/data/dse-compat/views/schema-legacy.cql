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

CREATE KEYSPACE v WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE v.lt (k int, c int, v int, a int, b int, s int static, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.lt_v AS SELECT k, c, v, a, b FROM v.lt WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.lt_sub AS SELECT k, c, a FROM v.lt WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.lt_keyonly AS SELECT k, c FROM v.lt WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE TABLE v.rlt (k int, c int, v int, a int, b int, s int static, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.rlt_v AS SELECT k, c, v, a, b FROM v.rlt WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.rlt_sub AS SELECT k, c, a FROM v.rlt WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rlt_keyonly AS SELECT k, c FROM v.rlt WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
