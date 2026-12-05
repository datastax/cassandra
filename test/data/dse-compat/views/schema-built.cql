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

CREATE MATERIALIZED VIEW v.t1_bv AS SELECT k, c, v, a, b FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c);
CREATE MATERIALIZED VIEW v.t1_bkeyonly AS SELECT k, c FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k);
CREATE MATERIALIZED VIEW v.t1_bfilt AS SELECT k, c, v FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND a = 1 PRIMARY KEY (k, c);
CREATE MATERIALIZED VIEW v.t1_btwo AS SELECT k, c, v, a FROM v.t1 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL PRIMARY KEY (k, c, v, a);
