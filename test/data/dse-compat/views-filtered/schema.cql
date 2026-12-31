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
CREATE TABLE v.f (k int, c int, a int, b int, v int, s text, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.f_a AS SELECT * FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.f_av AS SELECT * FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a = 1 PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.f_sel AS SELECT k, c, b FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.f_v1 AS SELECT * FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND v = 1 PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.f_b AS SELECT * FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND b > 4 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.f_s AS SELECT k, c, v, a, s FROM v.f WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND s = 'x' PRIMARY KEY (v, k, c);
CREATE TABLE v.rf (k int, c int, a int, b int, v int, s text, PRIMARY KEY (k, c));
CREATE MATERIALIZED VIEW v.rf_a AS SELECT * FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rf_av AS SELECT * FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a = 1 PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.rf_sel AS SELECT k, c, b FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rf_v1 AS SELECT * FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND v = 1 PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.rf_b AS SELECT * FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND b > 4 PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.rf_s AS SELECT k, c, v, a, s FROM v.rf WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND s = 'x' PRIMARY KEY (v, k, c);
