<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Security: DSE access controls this software does not enforce, and internode encryption

**Read this before upgrading a DSE cluster.** Sections 1 to 4 are written for the upgrade from DSE 6.8 and 6.9; section
5 says what differs for the upgrade from DSE 5.1.51, whose procedure is `RUNBOOK-DSE51.md`. The runbook (`RUNBOOK.md`,
version 2.10, with its reference `RUNBOOK-REFERENCE.md`) reproduces these rules in its section "Security first"; the
preflight tool (`dsepreflight`, runbook section 1 item 0) blocks on every control of section 1 below and warns on the
controls of section 2 that carry a code in brackets (except LDAP, Kerberos and LDAP role management, which block,
`AUTH_SCHEME`), and an upgraded node refuses to start on the controls it can see in its own replica and schema (section
1).

Sections 1 to 3 are about DSE's access controls; section 4 is about internode encryption during the upgrade; section 5
is the upgrade from DSE 5.1.

DataStax Enterprise stores access controls that this software does not understand. Anything that *restricts* access in
DSE and is silently ignored here would **grant access after the upgrade**. The project therefore **fails fast**: a node
refuses to start in a DSE mode (`storage_compatibility_mode: DSE_6_8`, `DSE_6_9` or `DSE_5_1`) while it finds such
controls, the same rule as for the reads only DSE can serve. The operator removes or replaces them on DSE before
upgrading the first node.

## 1. Controls that would open access if ignored: the upgrade is refused

| DSE control | Where DSE stores it | What would happen if ignored | Status |
|---|---|---|---|
| `RESTRICT` (per-role deny list, e.g. `RESTRICT SELECT ON ks.t TO analyst`) | `system_auth.role_permissions.restricted` (the only store; a restriction on any role or parent resource wins) | The role regains every permission the restriction removed, typically through a grant inherited from another role. Nothing is logged. | The preflight blocks (`RESTRICT`) and an upgraded node refuses to start. Remedy on DSE before the upgrade: `UNRESTRICT`. Override: `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true`. |
| Row-level access control (RLAC: `RESTRICT ROWS ON <ks>.<table> USING <column>`, then `GRANT … ON ROWS` to targets) | `DSE_RLACA` key in the table `extensions` (value: the tenant column name), `rows/<target>/data/<ks>/<table>` resources in `system_auth.role_permissions`; enabled by `authorization_options.allow_row_level_security` in `dse.yaml` | A role limited to some rows of a table reads every row of it. | The preflight blocks (`ROW_LEVEL_ACCESS`) and an upgraded node refuses both the `rows/` grants and any table with `DSE_RLACA`, whether or not RLAC is enabled in `dse.yaml` (fail closed). Remedy on DSE before the upgrade: `UNRESTRICT ROWS ON <ks>.<table>` and `REVOKE` the row grants, then set `allow_row_level_security: false` (the preflight blocks while it is true). Override: `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true`. |
| Scheme permissions (`authentication_options.scheme_permissions: true` in `dse.yaml`, with `authentication_options.enabled: true`: a role logs in only with the schemes it has `EXECUTE` on) | `dse.yaml`, and `EXECUTE` grants on `authentication_schemes/<scheme>` resources in `system_auth.role_permissions` | A role DSE keeps out could log in. | The preflight blocks (`SCHEME_PERMISSIONS`). An upgraded node does not read `dse.yaml`, so only the preflight catches it. Remedy on DSE before the upgrade: give the roles that must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`), then set `scheme_permissions: false`. |

**The check at startup.** An upgraded node in a DSE mode checks once, at startup, after the schema is loaded and the
commit log replayed and before it joins the ring: its own replica of `system_auth.role_permissions` (a non-empty
`restricted` set, a `rows/…` resource with permissions) and the schema (a table carrying the extension key
`DSE_RLACA`, the only one DSE writes, by `RESTRICT ROWS`; other keys are not looked at). The key is refused whether or
not row-level access control is enabled in `dse.yaml`, which the node does not read, and the check runs whatever
authorizer is configured: an authorizer that enforces nothing enforces these controls no better (fail closed). The
refusal lists what was found, at most 100 entries and then `and <n> more`, for example:
```
storage_compatibility_mode DSE_6_9 refuses starting with DSE access controls: this software does not enforce them; found: [RESTRICT role 'analyst' on data/ks/t: [SELECT], table ks.t restricted to rows]
```
What to do: roll the node back to DSE, remove the controls there (section 1's table), and upgrade it again. The
override `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true` drops them knowingly, with the WARN
`Dropping DSE access controls this software does not enforce
(cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): [<what>]`. A schema without
`system_auth.role_permissions` is not refused: the WARN `No system_auth.role_permissions in the schema: no DSE grant
to check` says that nothing was checked.

**Why no grant changes after the preflight.** A node holds only the partitions of `system_auth` it replicates, so its
startup check sees a part of the grants; the preflight tool reads each DSE node's replica, so the reports of every node
together cover the whole table (`RESTRICT`, `ROW_LEVEL_ACCESS`). That holds only while the grants stay as the
preflight read them: from the preflight to the end of the upgrade no `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`,
`RESTRICT ROWS`, `UNRESTRICT ROWS` or role statement is run, on any node. The upgraded nodes refuse them with the
schema changes (`storage_compatibility_mode <mode> refuses role or permission change: it is not available while the
upgrade from DSE is in progress`; `-Dcassandra.storage_compatibility_mode.allow_ddl=true` lifts the refusal with the
schema freeze, for the operator who knows why), and the DSE nodes cannot refuse them. A `RESTRICT ROWS` run on DSE
after a node was upgraded is not seen either: the upgraded nodes' schema does not take DSE's schema changes.

## 2. Controls that are dropped and remove access (fail closed)

These do not open access, but users can lose access they had. The node starts and logs a warning; the preflight
warns with the code in brackets (it blocks on LDAP, Kerberos and LDAP role management, `AUTH_SCHEME`, last row).

| DSE control | Effect after the upgrade | What to do |
|---|---|---|
| `AUTHORIZE FOR` delegations (`system_auth.role_permissions.grantables`) [`DELEGATION`] | The delegate can no longer grant the permission (WARN at startup, `Dropping DSE AUTHORIZE FOR delegations this software does not have: [role '<role>' on <resource>: [<permissions>]]`). | Re-grant `AUTHORIZE` where needed, once the upgrade is complete. |
| The pair `UPDATE` + `TRUNCATE` on one **data** resource (table, keyspace, all keyspaces): how DSE 6.8 and 6.9 store the permissions of a table's creator and a `GRANT ALL` on a table or a keyspace (DSE 6.8.65 also stores the creator's permissions on a keyspace as the pair), and what a `GRANT UPDATE` followed by a `GRANT TRUNCATE` leaves. DSE's `GRANT MODIFY` stores `MODIFY` itself (with a deprecation warning), read as is. *(From a test on DSE 6.8.65 and 6.9.26.)* | Read as this software's `MODIFY`, which covers exactly inserts, updates, deletes and truncate: no access change (INFO once, `Reading UPDATE and TRUNCATE granted together to role '<role>' on '<resource>' in system_auth.role_permissions as MODIFY (logged once)`). Grants are refused during the upgrade (section 1); with `allow_ddl`, a `GRANT MODIFY` or `GRANT ALL` through an upgraded node in a DSE mode writes `MODIFY` only when the row holds neither `MODIFY` nor the pair, and its `REVOKE MODIFY` removes `MODIFY`, `UPDATE` and `TRUNCATE`. DSE's `REVOKE MODIFY` removes only a literal `MODIFY` and leaves the pair, so after it the role can still write and truncate. On non-data resources (e.g. MBeans) the two names stay unknown. | Nothing during the upgrade, when no `GRANT` or `REVOKE` is run. Before the upgrade, on DSE, `REVOKE UPDATE` or `REVOKE TRUNCATE` does not touch a literal `MODIFY`: to narrow it, `REVOKE MODIFY`, then grant the one to keep (this software then drops it, next row). |
| `UPDATE` alone, or `TRUNCATE` alone, on a data resource [`LONE_WRITE_GRANT`] | Dropped: mapping either to `MODIFY` would also grant the other and widen access. The role loses what it gave (writes, or truncate). One WARN per role and resource when the grant is read: `Ignoring the permission '<name>' granted alone to role '<role>' on '<resource>' in system_auth.role_permissions: MODIFY would also grant <other>; GRANT MODIFY if both are needed (logged once per role and resource)`. With `allow_ddl`, an upgraded node's `REVOKE MODIFY` also removes such a name, with the client warning `Revoked <name> (a DSE permission), granted alone to role '<role>' on <resource> and not honoured here`. | Before upgrading, `GRANT MODIFY` on DSE where both are wanted, or accept the loss. |
| Permissions DSE does not have, such as `UNMASK` and `SELECT_MASKED`, granted on a keyspace or table in a DSE mode (with `allow_ddl`: `GRANT ALL`, an explicit `GRANT`, a creator's permissions) | Not written, because DSE, which reads the same table, does not have them; the statement succeeds and the client is warned: `<permissions> not granted to role '<role>' on <resource>: storage_compatibility_mode <mode> writes only the permissions DSE has`. | Grant them once every node runs `storage_compatibility_mode: UPGRADING` (or a later mode). |
| Other DSE-only permissions (for example `PROXY.LOGIN`, `PROXY.EXECUTE`, the `SEARCH` permissions) [`PROXY_GRANT`, `DSE_ONLY_PERMISSION`] | Ignored, with one WARN per permission name (`Ignoring the unknown permission '<name>' granted to role '<role>' on '<resource>' in system_auth.role_permissions; grant an equivalent if one exists (logged once per permission name)`): the role loses what they gave. DSE grants the proxy permissions to the creator of every role, so most clusters have them (hence a warning). This software has no proxy login or proxy execution. | Make every application that uses proxy login or execution log in as the role it needs before the upgrade; grant the nearest equivalent of the others. |
| DSE-only resources (for example `search/…`, `rpc/…`, `authentication_schemes/…`) [`DSE_ONLY_RESOURCE`] | Ignored, with one WARN per resource type (`Ignoring the grants to role '<role>' on '<resource>' in system_auth.role_permissions: resources of type '<type>' do not exist here (logged once per resource type)`). | Check that no application relies on them. |
| DSE authentication and role management: `DseAuthenticator`, `DseRoleManager`, `DseAuthorizer` [`AUTH_CONFIG_CHANGE`, `AUTH_SCHEME`, `TRANSITIONAL_MODE`] | Not in this software. With the internal scheme only, the roles and grants in `system_auth` are kept and the classes change: `PasswordAuthenticator`, `CassandraRoleManager`, `CassandraAuthorizer` (runbook section 3b step 3, "DSE settings in HCD 2.0"). LDAP or Kerberos schemes, or `role_management_options.mode: ldap`, block the upgrade. `authentication_options.transitional_mode` other than `disabled` warns (`TRANSITIONAL_MODE`): HCD 2.0 lets no client in without a valid login. | Move every role to internal authentication on DSE before the upgrade; set those classes in HCD 2.0's `cassandra.yaml`. |

The rule: the `UPDATE` + `TRUNCATE` pair becomes `MODIFY`; a single one is never widened to `MODIFY`
(security first: no access is granted that DSE did not grant).

## 3. During the mixed phase

While DSE and upgraded nodes coexist, each node enforces its own rules: the same request can be allowed by one
coordinator and refused by another. The fail-fast check of section 1 removes the dangerous case (a DSE restriction
ignored by an upgraded coordinator); the fail-closed cases of section 2 can still make requests coordinated by
upgraded nodes fail where DSE nodes accept them (an application that logs in by proxy, for example).

## 4. Internode encryption: no plain-text retry towards DSE nodes

Upstream, with optional internode encryption, a node retries a failed TLS connection with each fallback in turn, the
last one in plain text, for its message connections and its streams. `internode_encryption: dc` and `rack` make the
encryption optional whatever `optional` in `server_encryption_options` says, so under `dc` or `rack` a failed TLS
connection to a node of another data center or rack could be retried unencrypted. In a DSE mode an upgraded node
never retries in plain text a connection its configuration encrypts (`all`, or `dc` and `rack` towards another data
center or rack) to a peer it does not know at messaging version 4.0 or later: a DSE node, or a node whose version it has
not learned yet. It retries messages with TLS, and stops a stream after its encrypted attempts. Nodes known at 4.0 or
later (the other upgraded nodes), the connections the configuration does not encrypt, and a node outside the modes keep
the upstream behaviour.

- TLS must work between the upgraded nodes and every DSE node they encrypt to: with `all` every DSE node, with `dc`
  those of the other data centers, with `rack` those of the other racks (runbook section 1, "Internode TLS: no
  plain-text retry towards DSE nodes").
- With `dc` or `rack`, setting `optional: false` changes nothing: the encryption stays optional.
- A peer that accepts only plain text where the upgraded node encrypts stays unreachable from the upgraded nodes until
  it accepts TLS. The case to look for: a cluster set to `all` without `optional: false` (unset counts as `true` when a
  keystore is set) in which a DSE node has no internode TLS yet; upstream an upgraded node would reach it in plain text,
  in a DSE mode it does not. Turning internode TLS on is finished on DSE before the upgrade starts.
- The upgraded node logs, at most once a minute per peer: `DSE compatibility mode: not retrying the encrypted
  internode connections to <peer> in plain text; check that it accepts TLS on port <port>`. What to do: check the
  peer's `internode_encryption` and `ssl_storage_port`, and the certificates and truststores of both nodes.

*(Not validated: unit tests only.)*

## 5. The upgrade from DSE 5.1

In the DSE 5.1 mode (`storage_compatibility_mode: DSE_5_1`) the same rule holds: a node refuses to start while DSE 5.1
access controls it does not enforce exist, and drops, with a warning, those whose loss only removes access. What differs
from DSE 6:

| DSE 5.1 control | What this software does | Remedy on DSE 5.1, before the first node |
|---|---|---|
| Row-level access control on a **table** (`RESTRICT ROWS`: the `DSE_RLACA` extension) and `rows/<target>/data/<ks>/<table>` grants | Refused at start, whether or not `allow_row_level_security` is on in `dse.yaml`, and the `rows/` grants whether or not their table is still restricted; the preflight blocks (`ROW_LEVEL_ACCESS`) | `UNRESTRICT ROWS ON <ks>.<table>`, then `REVOKE` each `rows/` grant, which `UNRESTRICT ROWS` leaves; then `allow_row_level_security: false` |
| Row-level access control on a **materialized view** | Refused at start like every view (`MATERIALIZED_VIEW` in the preflight) | Drop the view, as every view is dropped before the upgrade (the drop also removes its `rows/` grants). Never `UNRESTRICT ROWS` on a view: on DSE 5.1.51 it fails and leaves on that node a row of `system_schema.tables` named after the view, with which DSE 5.1.51 does not start the node (`RUNBOOK-DSE51.md` section 6 repairs it, then drops the view) |
| A read coordinated by a DSE 5.1 node that carries DSE's row-level access control expression | Refused on an upgraded replica, never served without the filter: `storage_compatibility_mode DSE_5_1 refuses reads with row-level access control from DSE 5.1 peers: this software does not enforce them`, counted in `nodetool compatstatus` | None: the controls are removed before the first node. If a read is refused (a `RESTRICT ROWS` run during the upgrade, or a restriction an upgraded node dropped knowingly), upgrade no further node and report it: the restriction is removed on DSE 5.1, as the two rows above say, only once every upgraded node is rolled back |
| Proxy login and proxy execution (`PROXY.LOGIN`, `PROXY.EXECUTE`) | Read as no grant, with the WARN `Ignoring the unknown permission '<name>' granted to role '<role>' on '<resource>' in system_auth.role_permissions; grant an equivalent if one exists (logged once per permission name)` (removes access) | Applications log in as the role they need (`PROXY_GRANT`) |
| `MODIFY` | DSE 5.1 stores `MODIFY` as one name (it has no `UPDATE` or `TRUNCATE` permission), read as is | Nothing |
| `GRANT ALL`, `UNMASK`, `SELECT_MASKED` | As section 2 says for DSE 6: grants are refused during the upgrade, and with `allow_ddl` these two are not written, with a client warning, until the switch to `UPGRADING` | Grant them after the switch to `UPGRADING` |
| `RESTRICT`, `AUTHORIZE FOR` | DSE 5.1 has neither | Nothing |
| Scheme permissions, LDAP, Kerberos, LDAP role management, the DSE security classes | As sections 1 and 2 say (`SCHEME_PERMISSIONS`, `AUTH_SCHEME`, `AUTH_CONFIG_CHANGE`, `TRANSITIONAL_MODE`) | As sections 1 and 2 say |

**The check at startup** is the one of section 1, on DSE 5.1's `system_auth.role_permissions` and schema, with the
same refusal, override and rule: no grant or role change from the preflight to the end of the upgrade.

**Settings that need tables DSE lacks** are refused at start in every DSE mode: `network_authorizer`
`CassandraNetworkAuthorizer`, `cidr_authorizer` `CassandraCIDRAuthorizer` and the mutual TLS authenticators, with
`storage_compatibility_mode <mode> refuses network_authorizer, cidr_authorizer, authenticator: it is not available
while the upgrade from DSE is in progress` (only the settings set are named). Not enforcing a network or CIDR
restriction would open access, so until the switch to `UPGRADING`, which creates their tables, use
`AllowAllNetworkAuthorizer`, `AllowAllCIDRAuthorizer` and `PasswordAuthenticator`.

**The reverse index of the permissions** (`system_auth.resource_role_permissons_index`), which a DSE 5.1.51 install
does not have, is not maintained in the mode while DSE's `system_auth` lacks it, so the grants made on DSE 5.1 are in
no index. A node in the DSE 5.1 mode writes `<metadata_directory>/dse51-resource-index-fill-owed` at its start, and
refuses to start if it cannot (`Unable to write <path>, which makes the node fill resource_role_permissons_index with
the grants of DSE 5.1`); the file stays after the fill. At its first start in `UPGRADING` the node adds the index,
empty, and fills it by itself once the live nodes agree on the schema, then logs `Filled
system_auth.resource_role_permissons_index with an entry for each of the <n> rows of role_permissions`. Until a node
has logged that line, the index misses the grants of DSE 5.1, and a new node would trust it: **add or replace nodes
only after the fill is logged on a node of the upgrade**. No `DROP` runs before every node has filled it and the full
repair has run (`RUNBOOK-DSE51.md` section 5, F4). With `AllowAllAuthorizer` (authorization off on DSE 5.1) no node
fills or reads the index and none logs that line: nodes are added or replaced, and `DROP`s run, once every node runs
`UPGRADING`; the fill comes at the rolling restart that sets `CassandraAuthorizer` (the file is still there), and from
that restart the two rules above apply again to the nodes that ran in the DSE 5.1 mode (a node added later has no such
file and fills nothing). A `DROP` under `AllowAllAuthorizer` revokes nothing: the grants on a dropped resource, or of a
dropped role, apply again to a resource or role created later with the same name once `CassandraAuthorizer` runs, until
they are revoked (`RUNBOOK-DSE51.md` section 5, F4).

**Internode encryption.** Section 4 holds in the DSE 5.1 mode, with the same WARN: an upgraded node never retries in
plain text a connection it encrypts to a DSE 5.1 node, or to a node whose version it does not know yet. It dials every
DSE 5.1 node it encrypts to on `ssl_storage_port`, the only port on which DSE 5.1 accepts TLS, once it knows that node
speaks the pre-4.0 dialect, and listens there for the DSE 5.1 nodes too; keep `legacy_ssl_storage_port_enabled: false`.
DSE 5.1 runs on Java 8, HCD 2.0 on JDK 17, which no longer enables some older protocols and cipher suites: the preflight
does not check the TLS settings; check that the two negotiate before the first node. *(Validated with
`internode_encryption: all` in one data center of three nodes, the shipped protocol and cipher suite settings on both
sides: DSE 5.1.51 on Java 8 and HCD 2.0 on JDK 17 negotiated TLSv1.3, every internode connection was encrypted, none
fell back to plain text. Not validated: `dc`, `rack`, client TLS.)*

**The truststore for DSE 5.1.** DSE 5.1 opens the truststore without its password, HCD 2.0 opens the same file with
it, so the certificates in it must be unencrypted; otherwise DSE 5.1 fails with `No trusted certificate found`. A PKCS12
truststore from a recent `keytool` encrypts them by default; write it this way (or use JKS stores, `store_type: JKS`
for both):
```
keytool -importcert -noprompt -alias <alias> -file <CA certificate> -keystore truststore.p12 -storetype PKCS12 \
  -storepass <password> -J-Dkeystore.pkcs12.certProtectionAlgorithm=NONE -J-Dkeystore.pkcs12.macAlgorithm=NONE
```
Check it: `openssl pkcs12 -in truststore.p12 -info -nokeys -noout -passin pass:` prints `PKCS7 Data` and `Certificate
bag`, and no `PKCS7 Encrypted data` line.

## Open items

- Known: `RESTRICT` lives only in `role_permissions.restricted`; RLAC is the `DSE_RLACA` table extension plus
  `rows/…` grants. Still open, without effect on the refusal: how DSE treats a role with table-level `SELECT` on a
  table restricted to rows while RLAC is on.
- Known: DSE 6.8.65 and 6.9.26 store `GRANT MODIFY` as `MODIFY`, with a deprecation warning naming `UPDATE` and
  `TRUNCATE`; they store the permissions of a table's creator and a `GRANT ALL` on a table or a keyspace as the pair
  `UPDATE` + `TRUNCATE`, never `MODIFY`; `GRANT UPDATE` and `GRANT TRUNCATE` exist on both and store the name alone (a
  lone `UPDATE` allows writes, that is inserts, updates and deletes, but not truncation; a lone `TRUNCATE` truncation
  but not writes); a stored `MODIFY`, also one written directly into `role_permissions`, allows writes and truncate;
  DSE's `REVOKE MODIFY` removes only a literal `MODIFY`, and its `REVOKE UPDATE` and `REVOKE TRUNCATE` never touch one;
  its `REVOKE ALL` removes every stored name, `MODIFY` included, and its `DROP ROLE` deletes a row holding only
  `MODIFY`.
