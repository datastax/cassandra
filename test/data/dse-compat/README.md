# Artefacts written by real DataStax Enterprise nodes

These files are the test fixtures of the DSE 6 and DSE 5.1 compatibility modes
(`storage_compatibility_mode: DSE_6_8`, `DSE_6_9` and `DSE_5_1`, see `docs/dse-to-cc5/`). The DSE 6 fixtures were
produced by running DSE and are unchanged unless their section names an edit (`conf/dse-6.8.65/` is the configuration
of a DSE node, as installed and edited for the run). All are read through `org.apache.cassandra.dsecompat.DseFixtures`.
Three DSE versions, two of them DSE 6 (the DSE 5.1.51 fixtures of the DSE 5.1 series, `dse-5.1.51*`, come from local
clusters and have their own section, with the edits it declares, at the end):

| Directory suffix | DSE build | `RELEASE_VERSION` | relative messaging version | origin |
|---|---|---|---|---|
| `dse-6.8.65` | 6.8.65, the public release | `4.0.0.6865` | 4 | a three-node test cluster (DC `dc1`) |
| `dse-6.9.26` | 6.9.26, the public release | `4.0.0.6926` | 6 | five different clusters, see below |
| `dse-5.1.51` | 5.1.51 | `3.11.3.5151` | none (messaging version 11) | three local clusters, see the DSE 5.1.51 section |

The 6.9.26 fixtures come from five clusters: `nodes/dse-6.9.26/` from a two-node cluster on the loopback
interface (127.0.0.1 and 127.0.0.2, DC `Cassandra`, cluster `Test Cluster`),
`schema/dse-6.9.26/describe-schema.txt` from a single-node cluster on the loopback interface (127.0.0.1,
DC `Cassandra`), `schema/dse-6.9.26/sstables/` from a single-node cluster of the Docker image
`datastax/dse-server:6.9.26`, while `handshake/`, `sstables/`, `commitlog/` and `hints/` were taken on a
three-node test cluster running 6.9.26, and `nodes/dse-6.9.26-2dc/` and `nodes/dse-6.9.26-2dc-mixed/` on a
six-node test cluster of two data centers. The test clusters ran on virtual machines on a private network; the
sections below give the schema, statements and steps of each capture, not how the clusters were provisioned. Values
the tests assert stay in the fixture files as captured: the private addresses and the cluster name of the test
clusters, and the DSE build in `conf/dse-6.8.65/ds_version.txt`.

## `nodes/<version>/`

DSE keeps node identity in msgpack files under `<metadata_directory>/nodes/`.

* `local`: a map with 29 keys (host id, tokens, DC, rack, release and DSE versions, addresses and
  ports, cluster name, bootstrap state, truncation records, …). 6.8.65: `dc1`/`rack1`, 8 tokens.
  6.9.26: `Cassandra`/`rack1`, cluster `Test Cluster`, 8 tokens.
* `peers`: an array of 20-key maps, one per peer (6.8.65: two peers; 6.9.26: one peer, from the
  two-node cluster). Host ids are msgpack arrays `[int64 msb, int64 lsb]`.
* `dse-6.9.26/peers-empty`: what a single node writes before it has any peer: an empty map (`80`).
  It does not depend on the version; the tests use it for 6.8.65 as well.
* `dse-6.9.26/local-after-truncate`: `local` after `TRUNCATE test_ks.c`; the `truncated_at` map holds
  one record keyed by the table id string `467ee541-b828-11f1-9f9f-754297a7ef99`, value
  `[timestamp ms, commit log segment id, position]` = `[1790262194516, 1790256233261, 253237]`
  (the plain `local` has an empty `truncated_at` map).

Copied unchanged from `<metadata_directory>/nodes/` of the nodes.

`dse-6.8.65` are the files of the first node of the 6.8.65 cluster (host id
`0c646ff5-7983-460a-9aad-b0cdd24df296`), taken while all three nodes ran DSE.

## `nodes/dse-6.8.65-mixed/`

`local` and `peers` of the second node of the 6.8.65 cluster (`dc1`/`rack2`, host id
`9833dda0-6508-4036-aec2-2813215da12f`), taken on 2026-10-02 at the same time as `schema/dse-6.8.65/sstables/`
and `conf/dse-6.8.65/`, while nodes 1 and 2 ran DSE 6.8.65 and node 3 already ran this software: the
entry of node 1 is a DSE 6.8.65 peer, the entry of node 3 records the release
`5.0.7.0-SNAPSHOT` and the DSE version `6.8.1` that upgraded nodes gossip to DSE nodes. Copied with
`sudo cat` from `/var/lib/cassandra/metadata/nodes/` on the running node.

## `nodes/dse-6.9.26-2dc/node<N>/` and `nodes/dse-6.9.26-2dc-mixed/node<N>/`

`local` and `peers` of the nodes of a DSE 6.9.26 cluster of two data centers (2026-10-09): six nodes, eight
tokens per node, in each data center a rack of two nodes and a rack of one:

| node | data center | rack | host id |
|---|---|---|---|
| 1 | `dc1` | `rack1` | `519bda59-070b-4e10-b6f5-c5ea3f53208a` |
| 2 | `dc1` | `rack1` | `cf32b1f0-a357-4dbd-98b3-2ac5f1130827` |
| 3 | `dc1` | `rack2` | `2e6cba03-2570-4c06-983e-cac8637531d6` |
| 4 | `dc2` | `rack1` | `4edea6c5-e95e-49ea-8d05-ddf09fddc10f` |
| 5 | `dc2` | `rack1` | `dc59d445-10df-4270-acf0-00b534b86a24` |
| 6 | `dc2` | `rack2` | `80f593ae-296a-4114-8aab-61487b6e03a3` |

The files were read, read-only, from `/var/lib/cassandra/metadata/nodes/` of each node and copied unchanged.

* `dse-6.9.26-2dc/node1` to `node6`: the files of every node, taken while all six ran DSE 6.9.26
  (before any upgrade; `local` 728 bytes, `peers` 2381 bytes, an array of five 20-key
  entries, all with the release `4.0.0.6926` and the DSE version `6.9.26`).
* `dse-6.9.26-2dc-mixed/node1` and `node4`: the files of nodes 1 and 4 in the mixed phase, once the
  nodes of `dc2` were upgraded to this software in the order 5, 6, 4. Node 1 ran
  DSE: its `peers` (2396 bytes, written by DSE at 10:29 by the node's clock) lists nodes 4 to 6 with
  the release `5.0.7.0-SNAPSHOT` and the DSE version `6.8.1` that upgraded nodes gossip to DSE nodes.
  Node 4 ran this software: its `peers` (2391 bytes) is the one DSE wrote at 10:25, before node 4 was
  drained (10:28) and switched, and lists nodes 5 and 6 already upgraded; the import of the nodes files read
  it at node 4's first start (its marker `.imported-by-cc5-<host id>`, the name at the time of the capture, not
  copied, was next to it).
  Both `local` files are byte for byte those of the first set.

In every file, each node's data center, rack, host id and tokens are those of `system.local` and
`system.peers` on the same node.

## `sstables/<version>-t/`

One flush of the collection table, written by the first node of each cluster. Schema and data, as
run with `cqlsh` (keyspace `test_ks`, `SimpleStrategy` with replication factor = number of nodes):

```
CREATE KEYSPACE IF NOT EXISTS test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
CREATE TYPE IF NOT EXISTS test_ks.addr (street text, zip int);
CREATE TABLE IF NOT EXISTS test_ks.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, n bigint,
    s int static, tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) WITH CLUSTERING ORDER BY (ck ASC);
CREATE CUSTOM INDEX IF NOT EXISTS t_v_sai ON test_ks.t (v) USING 'StorageAttachedIndex';
-- for i in 1..100, for (j, ck) in (1, 'ck1'), (2, 'ck2'), with k = 2 * (i - 1) + j:
INSERT INTO test_ks.t (id, ck, fu, l, m, n, s, tp, u, v) VALUES (<i>, '<ck>', {street: 'Street<i>', zip: <100000 + i>},
    [<i>, <i + 1>, <i + 2>], {'m': <i>}, <100 * k>, <10 * i>, (<i>, 'tuple<i>'),
    {street: 'Avenue<i>', zip: <200000 + i>}, 'val<k>');
DELETE FROM test_ks.t WHERE id = 1;
DELETE v FROM test_ks.t WHERE id = 2 AND ck = 'ck1';
DELETE FROM test_ks.t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2';
```

followed by `nodetool flush test_ks`. The 200 inserted rows lose the two of partition 1 (partition
deletion) and the two of partition 3 (range deletion, inclusive at both ends); the cell deletion
removes no row. That leaves 196 live regular rows (`DseFixtures.COLLECTION_TABLE_LIVE_REGULAR_ROWS`).
The static row of partition 3 (`s = 30`) survives the range deletion, so `SELECT count(*) FROM t`
answers 197 (`COLLECTION_TABLE_COUNT_STAR`: one extra row for the one static-only partition,
`COLLECTION_TABLE_STATIC_ONLY_PARTITIONS`). Trie format `bb`, numeric generation 1, with the SAI
components in the `aa` naming (6.8.65, `SAI_…`) and the `ca` naming (6.9.26, `SAI+ca+…`). The 6.8.65
set was produced with the statements above, and `WHERE v = 'val50'` returns (25, ck2) there. The
6.9.26 set was produced with the same deletions and the same live rows, but other values: in
partitions 4 to 100, `v` is `'val<2 * i + j>'` and `n` is 100 times that number (so
`WHERE v = 'val50'` returns (24, ck2) there), and the lists and static values differ from the
statements above too (the static row of partition 3 holds `s = 30` in both sets); partition 2 has
`v = 'val4'` for `ck2`, and the cell `v` of `ck1` (`'val3'`) deleted, as listed.
`DseSaiFormatCompatibilityTest` reads both sets with the index served in place.

## `sstables/dse-6.8.66-t100/`

One flush of a table with an SAI index on long text values, written on 2026-12-06 by a single node of the
`docker.io/datastax/dse-server:6.8.66` image (`RELEASE_VERSION` `4.0.0.6866`), as run with `cqlsh`:

```
CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE ks.t100 (k int PRIMARY KEY, v text);
CREATE CUSTOM INDEX t100_v_idx ON ks.t100 (v) USING 'StorageAttachedIndex';
-- for k in 0..99, v = the first 200 hex digits of SHA-256('<k>-0'), SHA-256('<k>-1'), ... concatenated:
INSERT INTO ks.t100 (k, v) VALUES (<k>, '<v>');
```

followed by `nodetool flush ks`. Trie format `bb`, numeric generation 1, SAI in the `aa` naming. The footer checksum
of `SAI_t100_v_idx_TermsData.db` (`84dabb94`) isn't the CRC32 of the bytes before it (`fbc37e2b`); those of the other
SAI files are. `DseSaiFormatCompatibilityTest` verifies the sstable.

## `sstables/dse-6.9.26-t100/`

The same table, index and statements as `sstables/dse-6.8.66-t100/`, written on 2026-12-08 by a single DSE 6.9.26 node
(`RELEASE_VERSION` `4.0.0.6926`), followed by `nodetool flush ks`. Trie format `bb`, numeric generation 1, SAI in the
`ca` naming. The footer checksum of every SAI file, `SAI+ca+t100_v_idx+TermsData.db` included, is the CRC32 of the bytes
before it. `DseSaiFormatCompatibilityTest` verifies the sstable.

## `sstables/dse-6.8.65-mv/`

The sstables of a DSE 6.8.65 materialized view (`wide_by_v/`) and of its base table (`wide/`); the
first stopped the start of this software on an upgraded node with
`Unknown column .v during deserialization`. Schema and data (keyspace `lab`, `NetworkTopologyStrategy` with
`dc1: 3`), loaded with `cqlsh` in this order (the other tables of the data set left out):

```
CREATE TABLE IF NOT EXISTS lab.wide (pk int, ck int, v text, PRIMARY KEY (pk, ck));
CREATE MATERIALIZED VIEW IF NOT EXISTS lab.wide_by_v AS
  SELECT pk, ck, v FROM lab.wide WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL
  PRIMARY KEY (v, pk, ck);
-- for p in 0..9, for r in 0..499:
INSERT INTO lab.wide (pk, ck, v) VALUES (<p>, <r>, 'v<r % 7>');
```

Both sstables were flushed by DSE on the third node (the node drained before the upgrade) and copied
unchanged from `/var/lib/cassandra/data/lab/wide_by_v-aa20e6b0b80b11f1acb39d12a1a4d70a/` and
`…/lab/wide-a6472ef0b80b11f1acb39d12a1a4d70a/`; trie format `bb`, generation 1, LZ4 compression. The
base sstable holds the 5000 rows in 10 partitions. The view sstable holds the 5000 view rows in 7
partitions (`v0` to `v2` with 720 rows, `v3` to `v6` with 710). DSE's schema lists `v` (partition key),
`pk` and `ck` (clustering) in `system_schema.columns` and one more column in
`system_schema.hidden_columns`: `.v`, kind `regular`, type `text`, `required_for_liveness = true`
(`system-schema-wide_by_v.txt`: cqlsh output, on the same node, of `SELECT *` from
`system_schema.views`, `system_schema.hidden_columns`, the view's rows of `system_schema.columns`
and `system_schema.dropped_columns`). The
serialization header of the view sstable lists `.v` as the only regular column; DSE's `sstabledump`
(`sstabledump-wide_by_v.json.gz`, gzipped) shows every row with the primary key liveness of its base
row and one `.v` cell with an empty value and the same timestamp, no TTL and no tombstone, and DSE's
`sstablemetadata` (`sstablemetadata-wide_by_v.txt`) counts `totalColumnsSet: 5000` and
`RegularColumns: .v:org.apache.cassandra.db.marshal.UTF8Type`; both ran on the DSE node against the
sstable as copied. DSE keeps such a hidden column for
a regular base column in the view primary key and decides the liveness of a view row by its cell alone.

`select-star.txt` is what DSE answered, unchanged cqlsh output, for

```
CONSISTENCY ALL;
PAGING OFF;
SELECT * FROM lab.wide_by_v;
```

run on the same node while the whole cluster ran DSE 6.8.65: 5000 rows, in the order of the sstable.

Every row of this view sstable was written by an `INSERT`, so its hidden cell has the timestamp of its
primary key liveness; rows whose hidden cell differs (base rows written by `UPDATE`, a changed, deleted
or expiring `v`) are not in it. The upgrade from DSE does not support materialized views (they are
dropped on DSE before it): these files record what DSE writes for one.

## `system/dse-6.9.26/local-7ad54392bcdd35a684174e047860b377/`

`bb-17-bti-Statistics.db`: the statistics component, alone, of the `system.local` sstable a DSE 6.9.26 node wrote by
compacting, after a rollback in place, the `system.local` sstables HCD 2.0 had written in the DSE 6 mode with DSE's
own: its serialization header names HCD 2.0's columns and the twelve DSE 6 adds to the table (`dse_version`,
`graph`, `jmx_port`, `last_nodesync_checkpoint_time`, `native_transport_address`, `native_transport_port`,
`native_transport_port_ssl`, `server_id`, `storage_port`, `storage_port_ssl`, `workload`, `workloads`). Taken on a
three-node cluster on the loopback interface; the other components are not kept.

## `batches/dse-6.9.26/`

`select-batches.txt`: `SELECT id, version, mutations FROM system.batches` on node 2 of a three-node DSE 6.9.26 cluster
(keyspace `rl`, replication 3; `rl.bt`: `k int PRIMARY KEY, v text`, id `d37f3ed0-f659-11f1-9890-e15409b3256b`;
`rl.kv`: `k int PRIMARY KEY, v text, src text`, id `d1b9c110-f659-11f1-9890-e15409b3256b`), after node 3 was
killed and `CONSISTENCY ALL; BEGIN BATCH INSERT INTO rl.bt (k, v) VALUES (500, 'dse-batch'); INSERT INTO rl.kv (k, v,
src) VALUES (501, 'b', 'dse-batch'); APPLY BATCH;` ran through node 1 and timed out: the batch DSE stored, version
1536, with its two mutations.

## `handshake/<version>.txt`

The first bytes of storage-port connections between two DSE nodes of the same version (three-node
cluster), taken with `tcpdump` while the third node restarted. On every node the capture ran as

```
tcpdump -Z root -i <interface of the private IP> -s 256 'tcp port 7000 or tcp port 7001' -w <tag>-<node>.pcap
```

then the third node was drained and restarted, the capture stopped once it was `UN`
everywhere, and each file was trimmed to its first 6000 storage-port packets with
`tcpdump -r <in> -w <out> -c 6000 'tcp port 7000 or tcp port 7001'`. The fixtures were extracted from the
capture of the third node, one connection in each direction, with the parts below written in hex;
the `#` comment lines at the top of each file were added by hand. The addresses on the `connection` lines
are those of the nodes, as `msg3` carries them.

Per connection: `msg1` (8 bytes, `CA 55 2D FA <relative> 00 FF 00`), `msg2` (the 4-byte answer,
`relative << 8`), `msg3` (the 4-byte version, the 1-byte-length IPv4 address of the connecting
node, then the DSE parameter block `02 000e "BASE_TIMESTAMP" 10 <8-byte timestamp in ms>`, 35
bytes in all) and `frame1`, the first frame after the handshake in DSE's own framing (4-byte
big-endian length, then that many bytes; a gossip SYN). `frame1` is not a whole TCP segment: the
segment after `msg3` can carry more than one frame and, with the 256-byte snaplen, was captured only
up to 190 bytes of payload (66 bytes of Ethernet, IP and TCP headers + 190 = 256). Provenance of
`frame1`: TCP segment payload, snaplen 256, cut to the first frame (4 + its declared length). A packet
cut by the snaplen is noted, and a retransmitted segment is counted once. Two connections per
file: a peer connecting to the restarted node, and the restarted node connecting to a peer.

## `commitlog/<version>/`

One `CommitLog-680-<id>.log.gz`: the active commit log segment (DSE version 680) of the first node,
gzipped, taken right after it inserted the collection table into keyspace `test_ks_fixture`
(`SimpleStrategy`, RF 3; type `addr`; table `t`, the statements above with `test_ks_fixture` for
`test_ks`, run at `CONSISTENCY ONE`) while the last node was down. The segment also holds earlier
mutations of the cluster's other keyspaces; a replay test creates only `test_ks_fixture.t` with the id
of the table on the DSE node and expects the 196 live regular rows (`count(*)` 197) and the three
deletions.

* 6.8.65: table id `269b3740-b8d4-11f1-acb3-9d12a1a4d70a`; the segment holds the 200 inserts and the
  three deletions once.
* 6.9.26: table id `bd1016f0-bb1d-11f1-afdb-fb0517c9d423` (with the type `addr (street text, zip int)`). The
  statements ran twice on that cluster while the segment was active (the keyspace, type and table created by the first
  run, `IF NOT EXISTS`), so the segment holds the 203 mutations of the collection table twice, the second time with
  later timestamps; replayed, they leave the same data set.

## `hints/<version>/`

The hints file the same node wrote for the node that was down during those inserts
(`<host id>-<timestamp>-v1.hints`, DSE's hints format), taken in the same run.

* 6.8.65: 141 KB, fetched before the peer came back and the hints were delivered; the host id
  `ed39c7b2-7f97-4a0a-91fc-71398afe1d12` is the one of node 3 in `nodes/dse-6.8.65/peers`.
* 6.9.26: host id `ac3923c3-6b54-4752-af03-ff2831b62388`, the cluster's third node (not in
  `nodes/dse-6.9.26/peers`, which comes from another cluster). The cluster was mixed when the
  statements ran, twice: nodes 1 and 2 on DSE 6.9.26, node 3 already upgraded to this software
  and drained and stopped before each run; node 1, which wrote both fixtures, kept
  the hints of the first run for node 3. The file was 55 037 bytes after the first run and 109 526
  bytes when fetched after the second: it holds the hints of both runs (twice the 203 hints of the
  fixture table), and the tests do not pin how many there are.

The header starts with the int `0xFFFFFFFF` (not a Cassandra hints descriptor version), then the
timestamp (8 bytes) and the host id (16 bytes) of the file name, then the parameters as
`len = 2`, a crc, `{}`, a crc. The two crcs are those of Cassandra's `HintsDescriptor`: a CRC32
over the version, the timestamp, the host id and the length, each long fed as its low then its high
32 bits (not over the bytes as they lie in the file), then continued over the parameters. The
records that follow are framed as Cassandra frames its own: the size of the hint, the CRC32 of the
size, the hint (creation time, gc grace seconds, then the mutation), the CRC32 of the size and the
hint. Both files hold hints of `test_ks_fixture.t` and of `system_auth.role_permissions` (the
permissions DSE grants on the new keyspace and table); the 6.8.65 file also holds hints of DSE's
`system_distributed.nodesync_status`. In `DSE_6` the hints catalog loads a DSE hints file as it is
and dispatches it in place, skipping the hints of tables or columns unknown here (`DseHintsFileTest`,
`DseHintsInPlaceTest`); with `NONE` it never opens one. `DseHintsContentTest`
shows what one holds: every hint of a table this software knows decodes with the mutation layout of
the DSE 6.8 messaging version (and not with its own), and those of the fixture table, applied, give
back the data set.

## `gossip/<version>/gossipinfo.txt`

`nodetool gossipinfo` of the first node of the single-node 6.9.26 cluster: the application states DSE
publishes, with the values a peer of this software receives at messaging version 11 (`DSE_GOSSIP_STATE` JSON,
`NET_VERSION` 1536, `RELEASE_VERSION` 4.0.0.6926, the DSE-only port states). The names map to DSE's
`ApplicationState` ordinals; `TOKENS` is printed hidden.

## `paxos/dse-6.8.65/system-paxos.tsv`

Paxos state DSE 6.8.65 left in `system.paxos`: the 118 rows tagged with DSE's messaging version 1024
in `proposal_version` or `most_recent_commit_version` on the first node of the 6.8.65 cluster, read on
2026-10-03 with `cqlsh` after the node was upgraded to this software and the mode
dropped, before any fix touched them. One line per row, tab separated, blobs in hex without `0x`,
`null` for a column DSE left null; `in_progress_read_ballot`, which DSE does not have, is null in every
row and left out. The second node holds the same rows, except that the 9 empty commits carry their
commit time as maximum timestamp where the first node has `Long.MIN_VALUE`; the third node holds only
the 100 rows of `lab.lwt`.

* 100 rows of `lab.lwt` (`id int PRIMARY KEY, v int`, id `a77c0571-b80b-11f1-acb3-9d12a1a4d70a`): each id
  was loaded on 2026-09-24 with `INSERT … VALUES (<id>, 1) IF NOT EXISTS` then
  `UPDATE … SET v = 2 WHERE id = <id> IF v = 1`; each row holds the commit of the
  second, `v = 2`, and no proposal (DSE nulls the proposal at commit but leaves `proposal_version`).
* 18 rows of `bbtest.t` (the collection table above, id `9f201230-b811-11f1-acb3-9d12a1a4d70a`)
  written by lightweight transactions on 2026-10-02, when the third node already
  ran this software, and stored by the two DSE nodes with DSE's
  version: 9 committed conditional batches (`UPDATE … IF` of row `u1` and `INSERT` of row `u3`, both
  with `v = 'cas-<coordinator>'`), 6 coordinated by the DSE nodes, whose ballots end in 0 (in tenths of a
  microsecond), 3 by the third node, whose ballots end in 2, this software's digit for a round at
  `SERIAL`; and 9 rounds that changed nothing: an empty commit of a DSE coordinator, then the empty
  proposal a serial read of the third node leaves (CASSANDRA-12126).

DSE wrote every column with the TTL of the table's `gc_grace_seconds` (864000; when the rows were
read, 88719 to 88720 seconds were left on the commits of `lab.lwt`, 779601 to 781322 on those of
`bbtest.t`) and with the timestamp of its ballot; the file keeps neither, the tests write the rows
back that way.

The update bytes carry the maximum timestamp of the update after the table id: the layout of DSE's
WRITES version DSE_68, which this software reads as `MessagingService.VERSION_DSE_68`, as in DSE's
commit log. That DSE uses the WRITES version of its current messaging version for every DSE 6 release
(OSS_30, without the timestamp, for 6.0 and 6.0.3; DSE_68 from 6.8.0 on, so also for the 1280 and
1536 of 6.9) follows from DSE's version matrix; the 6.8.65 rows here
show it for 1024, the sstable of `paxos/dse-6.9.26/` for 1536.

Extracted from the output of `cqlsh` on each of the three nodes, `PAGING OFF; SELECT row_key, cf_id,
in_progress_ballot, in_progress_read_ballot, proposal_ballot, proposal, proposal_version, most_recent_commit_at,
most_recent_commit, most_recent_commit_version, writetime(most_recent_commit_at),
ttl(most_recent_commit_at) FROM system.paxos;`, the first node's rows tagged 1024 kept.

## `paxos/dse-6.9.26/`

A `system.paxos` sstable as DSE 6.9.26 left it on disk (`bb-4-bti-*`, the eight components of one trie
`bb` sstable, generation 4, copied unchanged) on the first node of the three-node 6.9.26 cluster:
`Statistics.db` names the originating host id `1e7863b1-6b66-4b70-949a-dd3dd4c8ebba`, the first node. It was
copied after `nodetool flush system paxos`, later than the last commit it holds (2026-10-03 11:32:03 UTC),
while every node ran DSE. Its metadata covers commit log segments of 2026-09-28 07:31 and 2026-10-03
11:26 UTC (replay positions), so it may be a compaction of earlier flushes, which would explain why it
holds no tombstone for the proposals DSE nulled at commit (`system` tables have a `gc_grace_seconds` of
0). 103 rows, all of `lab.lwt` (`id int PRIMARY KEY, v int`, id `1fab9c81-bb0f-11f1-91d0-b3b5fc586fca`
on that cluster, not the 6.8.65 cluster's):

* ids 0 to 99: the commits of `UPDATE lab.lwt SET v = 2 WHERE id = <id> IF v = 1`, 2026-09-28 07:35:22–23 UTC;
* ids 9001, 9002 and 9003: the commits of `CONSISTENCY QUORUM; INSERT INTO lab.lwt (id, v)
  VALUES (...) IF NOT EXISTS` through the same node, 2026-10-03 11:32:03 UTC, with `v` = 1, 2 and 3 (read
  from the commits). The keys were deleted afterwards with `DELETE ... IF EXISTS`, after this flush.

Every row has `proposal_version` and `most_recent_commit_version` 1536, the messaging version of DSE
6.9.7 and later; no `proposal` and no `proposal_ballot` (DSE nulls the proposal at commit and leaves its
version); `in_progress_ballot` equal to `most_recent_commit_at`, a ballot whose last digit in tenths of a
microsecond is 0, as for every DSE coordinator. The commits are in the layout of DSE's WRITES version
DSE_68 (the maximum timestamp after the table id), as the 6.8.65 rows above. Every cell has the
timestamp of its ballot and a TTL of 864000 seconds counted from DSE's clock at the write (the ballot's
second or the next), so the cells expire between 2026-10-08 07:35:22 UTC and 2026-10-13 11:32:03 UTC
(`DseFixtures.PAXOS_DSE_6_9_26_FIRST_EXPIRY` and `LAST_EXPIRY`, the local deletion times in
`Statistics.db`): the decoding tests read the sstable at fixed times, before and just after that; the
rollback tool reads it at the real clock, and its test expects every row before the first expiry and
none after the last. The
`Statistics.db` component holds DSE's incremental NodeSync metadata, which this software skips with
the WARN `Ignoring incremental node sync metadata`; `Rows.db` is empty (no partition is large enough
for a row index); `Digest.crc32` (1808493471) is the CRC32 of `Data.db` (`DseFixturesTest`).

## `paxos/dse-6.8.65-m5/node3-paxos-sstables-during-hold.txt`

The `system.paxos` sstables of the third node of the DSE 6.8.65 cluster during a rollback to DSE (2026-10-03), as
`tools/bin/sstabledump -d` of this software printed them, rows of `m5.px` only (`id int PRIMARY KEY, v int, note text`,
id `0f59f853-bf41-11f1-9b7d-b57cc343566d`, keyspace `m5`, named after the experiment, with `SimpleStrategy` and
replication factor 3): HCD 2.0 was stopped after its drain, `system` was restored from the `pre-cc5-20261003T155007Z`
snapshot and DSE was not started yet (the snapshot and quarantine names in the file are those at the time of the
capture). `bb-7` (this software's compaction of DSE's `bb-3` with its own flushes) and `bb-8` (its flush at the drain)
were in the data directory before the restore moved them to a quarantine; `bb-3` is DSE's own sstable, restored from the
snapshot. Each cell with its write time, and its TTL and local deletion time when it has them (the cells written by hand
for the experiment have none); a commit of this software deletes the proposal (`<tombstone>`). The rows: open proposals
of DSE (version 1024, ids 10 and 11, in `bb-3` and again in `bb-7`), open proposals of this software (version 12, ids 20
to 22), the empty proposals the serial reads of this software left (ids 100 to 109), a committed row of DSE with
`proposal_version` and no proposal (id 12), and in `bb-8` the commits of ids 10, 11 and 20. The `-- rows:` line after
each sstable counts all its rows, of every table (122, 3 and 103); only the rows of `m5.px` are printed (16, 3 and 3).
The tests write the rows back cell by cell into sstables (`PaxosRollbackTest`).

## `schema/<version>/describe-schema.txt`

The whole schema of the single-node 6.9.26 cluster as `DESCRIBE SCHEMA` in cqlsh prints it, copied unchanged: the
system keyspaces,
every keyspace DSE creates (`dse_system_local` and `dse_insights_local` with `LocalStrategy`,
`dse_system`, `dse_insights`, `solr_admin` and `system_backups` with `EverywhereStrategy`, `dse_leases`,
`dse_perf`, `dse_security`, `system_auth`, `system_distributed` and `system_traces` with
`SimpleStrategy`), their types and tables with DSE's table options (`nodesync`, `read_repair = 'BLOCKING'`,
`speculative_retry = '99PERCENTILE'`), the user keyspace `test_ks`, then the virtual keyspaces as
comments. `DseSchemaLoadTest` turns it back into the `system_schema` rows DSE stores and loads them as
a node does at startup. The row format it follows is the one DSE stores in `system_schema`, as read with
`cqlsh` from the two-node 6.9.26 cluster for its tables `test_ks.c` and `test_ks.t`. Only 6.9.26 so far: the
6.8.65 schema is kept as DSE's own sstables instead, see the next section.

## `schema/dse-6.8.65/sstables/`

A data directory of the second node of the 6.8.65 cluster holding only DSE's `system_schema` (every
table directory, including DSE's own `hidden_columns`, `vertices` and `edges`) and
`system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`, as DSE 6.8.65 left them: trie `bb`
sstables with numeric generations (DSE compacts `system_schema` often, hence generations above 20000),
no snapshot or backup. Taken on 2026-10-02 from the running node, read-only, with
`sudo tar -C /var/lib/cassandra/data -cf - --exclude=snapshots --exclude=backups system_schema
system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`, at the same time as
`nodes/dse-6.8.65-mixed/`. The schema holds the keyspaces `lab`, `bbtest`, `hintlab`,
`rfcheck`, `test_ks`, `test_ks_fixture`, the materialized view `lab.wide_by_v` with its hidden column
`.v`, SAI indexes, plus DSE core's own keyspaces (`dse_system`, `dse_system_local`, `dse_security`,
`dse_perf`, `dse_leases`, `dse_insights`, `dse_insights_local`, `solr_admin`, `system_backups`); the
grants are those DSE made and those made by `GRANT` statements, among them the `PROXY.LOGIN` and
`PROXY.EXECUTE` DSE grants the creator of a role gets (`cassandra` on `roles/dseadmin`). The preflight inspection
(`org.apache.cassandra.tools.dsepreflight`) reads it as it reads a node.

## `schema/dse-6.9.26/sstables/`

The same directories (`system_schema`, including `vertices`, `edges` and `views` but not `hidden_columns`, which no
test reads, and `system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`) of a single-node DSE 6.9.26
cluster, taken on 2026-11-30 from the Docker image `datastax/dse-server:6.9.26`. The node ran with
`CLUSTER_NAME="Test Cluster"`, `DC=Cassandra`, `RACK=rack1`, `NUM_TOKENS=8` and a `dse.yaml` that
enables `authentication_options`, `authorization_options` and `role_management_options` (mode `internal`);
then, as `cassandra` in `cqlsh`:

```
CREATE KEYSPACE lab WITH replication = {'class': 'NetworkTopologyStrategy', 'Cassandra': 1};
CREATE TABLE lab.plain (id int PRIMARY KEY, v text);
CREATE KEYSPACE vec WITH replication = {'class': 'NetworkTopologyStrategy', 'Cassandra': 1};
CREATE TABLE vec.items (id int PRIMARY KEY, embedding vector<float, 3>, note text);
CREATE CUSTOM INDEX items_ann ON vec.items (embedding) USING 'StorageAttachedIndex'
    WITH OPTIONS = {'similarity_function': 'dot_product'};
CREATE ROLE app WITH PASSWORD = 'app' AND LOGIN = true;
GRANT SELECT ON KEYSPACE lab TO app;
GRANT MODIFY ON KEYSPACE vec TO app;
```

followed by `nodetool flush system_schema` and `nodetool flush system_auth`, and copied with
`tar -C /var/lib/cassandra/data -cf - --exclude=snapshots --exclude=backups system_schema
system_auth/role_permissions-3afbe79f219431a7add7f5ab90d8ec9c`, then `system_schema/hidden_columns-*` removed.
DSE stored the column type as `vector<float, 3>` and the index options as `{'class_name': 'StorageAttachedIndex',
'similarity_function': 'dot_product', 'target': 'embedding'}`; `role_permissions` holds the grants of `cassandra` on
what it created (among them `PROXY.EXECUTE` and `PROXY.LOGIN` on `roles/app`) and those of `app`, `MODIFY` stored under
that name (DSE warns that it is deprecated). `system_auth` keeps DSE's default replication, `SimpleStrategy` with one
replica. The cluster name and data center are those of `nodes/dse-6.9.26/`, so the two make one node.

## `conf/dse-6.8.65/`

The configuration of the same node: `cassandra.yaml`, `dse.yaml` and `cassandra-rackdc.properties`
as the provisioning of the test cluster rendered them under `/opt/dse/resources/{cassandra,dse}/conf/` (no
comment line; DSE core with internal authentication through `DseAuthenticator`, `DseAuthorizer` and
`DseRoleManager`, `GossipingPropertyFileSnitch`, NodeSync off in the YAML, `internode_compression: all`),
and the `ds_version.txt` of its DSE installation (`/opt/dse`). The directories in `cassandra.yaml` are the
node's (`/var/lib/cassandra/...`); the tests move them. The addresses in `cassandra.yaml` are those of the
private network of the test cluster, as the nodes files and the handshakes carry them.

## DSE 5.1.51 (`*/dse-5.1.51*`)

The fixtures of the DSE 5.1 series (`storage_compatibility_mode: DSE_5_1`), read through
`DseFixtures.dse51()` (`org.apache.cassandra.dsecompat.Dse51Fixtures`), not through `DseVersion`, whose values
the DSE 6 tests iterate. Every file was written by real DSE 5.1.51 nodes, or is the unchanged output of DSE's own
`nodetool`, `cqlsh` or `sstablemetadata`, except where a paragraph below names an edit. `RELEASE_VERSION`
`3.11.3.5151`, `dse_version` `5.1.51`, messaging version 11 (no relative version: the handshake is Apache 3.11's),
commit log version 6, hints version 1, sstables big `me` with numeric generations.

### How the nodes ran

Three local clusters on the loopback interface (127.0.51.x), on Java 8 (Temurin `1.8.0_512`), not the test cluster of
the DSE 6 fixtures: the steps the README sections `sstables/<version>-t/`, `commitlog/<version>/` and
`handshake/<version>.txt` describe for that cluster were run by hand, as the paragraphs below describe (the relay
below in place of `tcpdump`).
Each node had its own copy of `resources/cassandra/conf` and `resources/dse/conf` (passed with `CASSANDRA_CONF` and
`DSE_CONF`), its own data, commit log, hints, saved caches, CDC and log directories, a heap of 1 GB (`MAX_HEAP_SIZE`;
2 GB for the Search and Graph node) and its own JMX port (the `JMX_PORT` line of its `cassandra-env.sh`, which is not a
fixture); it was started with `bin/dse cassandra -p <pid file>`, stopped with `nodetool drain` and a SIGTERM (but for
the first stop of node 1, a SIGTERM without a drain), and killed with SIGKILL where a paragraph says so. Every other
setting is as DSE installs it (`conf/dse-5.1.51/`). DSE's own `cqlsh` and `nodetool` ran the statements and the
captures; `cqlsh` ran on Python 3.10 at its default consistency `ONE`, unless a statement sets one.

Three clusters, each named `Test Cluster`, DSE's default, with the default `DseSimpleSnitch`:

| cluster | nodes | data center / rack | fixtures |
|---|---|---|---|
| three nodes, Cassandra workload only | listen and native addresses 127.0.51.1–3, broadcast addresses 127.0.51.11–13 | `Cassandra` / `rack1` | every directory named `dse-5.1.51` but those below |
| one node started with `dse cassandra -s -g` (Search and Graph) | 127.0.51.21 | `SearchGraph` / `rack1` | `gossip/dse-5.1.51-search-graph/`, `system/dse-5.1.51-search-graph/` |
| one node, Cassandra workload only | 127.0.51.31 | `Cassandra` / `rack1` | `txn/dse-5.1.51/` |

DSE requires one workload per data center, so the Search and Graph node is a cluster of its own rather than a
second data center. No node set `num_tokens` (DSE's `cassandra.yaml` comments it out), so each holds one random token:

| node | host id | token |
|---|---|---|
| 1 (127.0.51.11) | `c8896567-fb1e-4ce9-bb92-c8a31586e679` | `1021152624147296821` |
| 2 (127.0.51.12) | `a7314433-9ca0-4bbc-9d7a-6163c4ce7ce9` | `-1824726619835567993` |
| 3 (127.0.51.13) | `1971c79a-2f22-4458-8f99-61dab1d68f7f` | `-2751153962405162262` |
| Search and Graph (127.0.51.21) | `5f5e669a-efde-460d-bba4-5a89e25f26c3` | `-231011715724534521` |

Node 1 was the seed. `server_id`, which DSE derives from a network interface, is the same on every node.

### The relay, in place of `tcpdump`

No packet capture was possible, so the internode bytes were taken by a user-space TCP relay. Each
node of the three-node cluster had `broadcast_address` 127.0.51.1N while it listened on 127.0.51.N (N = 1 to 3).
The relay listened on 127.0.51.1N, port 7000 (and DSE's port 8609, forwarded without a record), and forwarded each
accepted connection to 127.0.51.N, port 7000, appending every byte of each direction, unchanged and in order, to a
file per connection and direction. The nodes therefore reached each other only through it, and every storage-port
connection of the cluster, from its first byte, was recorded. DSE opened its connections from 127.0.0.1 (it binds
no source address), so a connection is told by the address the connecting node puts in its handshake. The nodes
name each other by their broadcast addresses: `system.peers`, gossip and the bytes carry 127.0.51.11–13. The
relay was a small program of the capture, not kept in the tree: a thread per direction of each connection,
reading from one socket, appending what it read to the direction's file, then writing it unchanged to the other
socket, and closing the other side's output at the end of its input. The
fixtures below were cut from those files at message boundaries, with the messages' own framing (the Apache 3.11
framing: magic `CA 55 2D FA`, a 4-byte id, a 4-byte timestamp, the sender's address with a 1-byte length, the
4-byte verb ordinal, the parameters, the 4-byte payload size, the payload).

### Order of the run on the three-node cluster

1. The three nodes started, node 1 first (node 1 twice: stopped after its first start to move its JMX port).
2. Identity and `system.local` / `system.peers` (sections `gossip/` and `system/`).
3. The user data set (section `sstables/dse-5.1.51-user/`).
4. With node 3 down, the fixture keyspace; then node 3 restarted, node 1 killed and restarted (`commitlog/`,
   `hints/`, `handshake/`).
5. Three repairs (`messages/`), a batch left in `system.batches` and three lightweight transactions on two keys
   (`batches/`, `paxos/`).
6. Authentication and authorization on, then grants, restrictions and reads (`schema/`, `messages/`).
7. The configuration copied (`conf/`); node 1 restarted once more, which failed (section `schema/`); every node
   stopped.

### `gossip/dse-5.1.51/` and `gossip/dse-5.1.51-search-graph/`

`gossipinfo-node<N>.txt`: `nodetool gossipinfo` of node N right after the three nodes had joined (step 2);
`gossipinfo.txt`: the same on the Search and Graph node after its start. `nodetool version` printed
`ReleaseVersion: 3.11.3.5151` on every node (recorded here, not kept as a fixture). The nodetool of DSE 5.1.51
prints DSE's state under the Apache 3.11 name of its ordinal (9), `X_11_PADDING`: a JSON object with `dse_version`
`"5.1.51"`, `workloads` and `workload` (`"Cassandra"` and `"Cassandra"`; on the Search and Graph node
`"SearchGraphCassandra"` and `"Search"`), `active` the string `"true"`, `server_id`, `graph` the JSON boolean
(`false`; `true` on the Search and Graph node) and, on the three-node cluster, `health`. `NET_VERSION` is `11`. The
same states appear in the bytes of `messages/dse-5.1.51/gossip-digest-ack.txt`.

### `system/dse-5.1.51/` and `system/dse-5.1.51-search-graph/`

`select-local-peers-node<N>.txt` (and `select-local-peers.txt`): `cqlsh` with `EXPAND ON` of `SELECT * FROM
system.local` and `SELECT * FROM system.peers` on that node (step 2). The table directories, named as in the data
directory, hold the `system.local` and `system.peers` sstables of node 1 (of the Search and Graph node):

* `flushed/`: every sstable the two directories held right after `nodetool flush system`: `local` generations 27
  (written at the node's start, a header naming all 22 regular columns, 21 cells set) and 28 (the flush: a header
  naming only `data_center`, `dse_version`, `graph`, `server_id`, `workload` and `workloads`), `peers` generations
  1 (written at the node's second start from the commit log of its first run, which ended without a drain: no row,
  a partition deletion of the node's own address, 127.0.51.11) and 2 (the flush, both peers); on the Search and
  Graph node `local` 13 and 14 and `peers` 1, a partition deletion of its own address, 127.0.51.21.
* `compacted/`: the same directories after `nodetool compact system local` and `nodetool compact system peers`:
  `local` 29 and `peers` 3, whose headers name every column, the five DSE ones (`dse_version`, `graph`,
  `server_id`, `workload`, `workloads`) included; `local` 15 on the Search and Graph node, whose `peers` held no
  sstable after the compaction.

`sstablemetadata-flushed.txt`, `sstablemetadata-compacted.txt` (and `sstablemetadata.txt`): DSE's
`sstablemetadata` of each sstable, run on the copies, each output after a line `=== <table dir>/<Data file>`; the
path it prints on the `SSTable:` line was cut to `system/<table dir>/<sstable>`. In the Search and Graph
node's single file the header lines are `=== compacted/<table dir>/<Data file>` and
`=== flushed/<table dir>/<Data file>`. `workloads` is a
`frozen<set<text>>` in both tables.

### `sstables/dse-5.1.51-user/`

The user sstables of node 1, one flush each (`nodetool flush test_ks` after the statements), in
`test_ks/<table>-<id>/` as in the data directory:

```
CREATE KEYSPACE IF NOT EXISTS test_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
-- the collection table of `sstables/<version>-t/` above, without its SAI index (DSE 5.1 has none):
CREATE TYPE IF NOT EXISTS test_ks.addr (street text, zip int);
CREATE TABLE IF NOT EXISTS test_ks.t (...);   -- the 200 inserts and three deletions of that section
CREATE TABLE IF NOT EXISTS test_ks.wide (pk int, ck int, v text, PRIMARY KEY (pk, ck));
CREATE MATERIALIZED VIEW IF NOT EXISTS test_ks.wide_by_v AS SELECT pk, ck, v FROM test_ks.wide
    WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL PRIMARY KEY (v, pk, ck);
CREATE TABLE IF NOT EXISTS test_ks.sasi_t (id int PRIMARY KEY, v text);
CREATE CUSTOM INDEX IF NOT EXISTS sasi_t_v ON test_ks.sasi_t (v) USING 'org.apache.cassandra.index.sasi.SASIIndex';
CREATE TABLE IF NOT EXISTS test_ks.compact_dense (id int, ck int, v text, PRIMARY KEY (id, ck)) WITH COMPACT STORAGE;
CREATE TABLE IF NOT EXISTS test_ks.compact_static (id int PRIMARY KEY, a int, b text) WITH COMPACT STORAGE;
-- for p in 0..9, for r in 0..49:
INSERT INTO test_ks.wide (pk, ck, v) VALUES (<p>, <r>, 'v<r % 7>');
-- for i in 1..20:
INSERT INTO test_ks.sasi_t (id, v) VALUES (<i>, 'sasi<i>');
-- for i in 1..5: for c in 1..2:
INSERT INTO test_ks.compact_dense (id, ck, v) VALUES (<i>, <c>, 'd<i>_<c>');
INSERT INTO test_ks.compact_static (id, a, b) VALUES (<i>, <10 * i>, 's<i>');
```

Table ids: `t` `6facf040-d9c7-11f1-9bf3-35f92a6d7d8d`, `wide` `70c51702-d9c7-11f1-9bf3-35f92a6d7d8d`,
`wide_by_v` `712d4eb0-d9c7-11f1-9bf3-35f92a6d7d8d`, `sasi_t` `71b56a71-d9c7-11f1-9bf3-35f92a6d7d8d`,
`compact_dense` `72b5ea81-d9c7-11f1-9bf3-35f92a6d7d8d`, `compact_static` `72ffc4c0-d9c7-11f1-9bf3-35f92a6d7d8d`.
Each directory holds one sstable, generation 1, LZ4 compression; `sasi_t`'s has the SASI index file
`me-1-big-SI_sasi_t_v.db` beside the eight components, which its TOC does not list. `select.txt` is what `cqlsh`
answered at `CONSISTENCY ALL` for `count(*)` of `t` (197) and of `wide_by_v` (500), `sasi_t` `WHERE v LIKE
'sasi1%'` (11 rows) and `SELECT *` of the two compact tables. `sstablemetadata.txt`: as above, paths cut to
`test_ks/<table dir>/<sstable>`.

### `commitlog/dse-5.1.51/`, `commitlog/dse-5.1.51-killed/` and `hints/dse-5.1.51/`

As for DSE 6 (section `commitlog/<version>/`): node 3 drained and stopped; once node 1 saw it down, the
collection table of `sstables/<version>-t/` written through node 1 at `CONSISTENCY ONE` into keyspace
`test_ks_fixture` (`SimpleStrategy`, RF 3; table id `b6aa4f10-d9c7-11f1-9bf3-35f92a6d7d8d`); 20 seconds later
(commit log sync period and hints flush period: 10 seconds each) node 1's active segment was copied gzipped
(`commitlog/dse-5.1.51/CommitLog-6-1793958236846.log.gz`) and its hints file
(`hints/dse-5.1.51/1971c79a-2f22-4458-8f99-61dab1d68f7f-1793958749068-1.hints`: version 1, the host id of node 3,
parameters `{}`, 203 hints, all of the fixture table, framed as in the DSE 6 files). Node 1 still had the file
open when it was copied; the hints directory held no other file then (no `.crc32`).

Then node 3 was started again; node 1 delivered and deleted the hints file, and its endpoint state persister wrote
node 3's states, its DSE columns among them, to `system.peers`. At least 12 seconds after node 3 was up again,
node 1 was killed with SIGKILL, without a drain, and both segments of its commit log directory were copied gzipped
(`commitlog/dse-5.1.51-killed/`): `CommitLog-6-1793958236846.log.gz`, the segment above, whose first 237 184 bytes
are those of the earlier copy and whose next 2 103 bytes hold the later writes, among them the persister's
mutations of `system.peers` for 127.0.51.13, then for 127.0.51.12 (`dse_version` `5.1.51` among their cells);
and `CommitLog-6-1793958236847.log.gz`, the next segment, holding its 20-byte header only. Node 1 was then
started again and replayed the segments.

### `handshake/dse-5.1.51.txt`

Two storage-port connections opened at the restart of node 3 above, as the relay recorded them: the one node 1
opened to node 3, then the one node 3 opened to node 1 (the first of the restart). Per connection: `msg1`
(`CA 55 2D FA 00 00 0B 00`: the magic, then the version 11 in bits 8-15, no compression, no streaming), `msg2`
(the 4-byte version 11), `msg3` (the 4-byte version 11 and the connecting node's address, with a 1-byte length,
nothing else: no DSE parameters) and `message1`, the whole first message, a `GOSSIP_DIGEST_SYN`. The lines starting
with `#` were written by the extraction.

### `messages/dse-5.1.51/`

Whole messages, one per line (`<name> <verb> <from> <to> <hex>`), in send order; the lines starting with `#`
were written by the extraction. `REPAIR_MESSAGE` is verb 32; the first payload byte is the type (0
`VALIDATION_REQUEST` to 6 `SNAPSHOT`; 7 `CLEANUP` was never sent). Each repair ran on node 1 on the table
`test_ks.rep` (`id int PRIMARY KEY, v text`, id `5ab1bbc0-d9c8-11f1-9d05-ff904c15f3ab`), after making node 3
inconsistent: hinted handoff disabled on nodes 1 and 2 (`nodetool disablehandoff`), node 3 drained and stopped, ten
rows written through node 1 at `CONSISTENCY ONE`, node 3 started, hinted handoff enabled again.

* A first `nodetool repair test_ks rep` reported `incremental: false` and `parallelism: parallel`: DSE 5.1.51's
  default is a full repair. Its messages are not kept: the same types as below, but `SNAPSHOT`.
* `repair-incremental.txt`: `nodetool repair -inc test_ks rep` (`incremental: true`, parallel): 12 messages,
  `PREPARE_MESSAGE`, `VALIDATION_REQUEST`, `VALIDATION_COMPLETE`, `SYNC_REQUEST`, `SYNC_COMPLETE` and
  `ANTICOMPACTION_REQUEST` between node 1 and each of nodes 2 and 3.
* `repair-full-sequential.txt`: `nodetool repair -full -seq test_ks rep`: 14 messages, the same with `SNAPSHOT`
  after `PREPARE_MESSAGE`. DSE 5.1.51 sends `ANTICOMPACTION_REQUEST` for a full repair too. In both files
  `PREPARE_MESSAGE`, `SNAPSHOT` and `ANTICOMPACTION_REQUEST` carry the parameter `CAL_BAC`, the other types none.
* `rlac-read.txt`: the reads node 1 sent to node 2 for the reads of the role `reader` (section `schema/`) at
  `CONSISTENCY ALL`: `SELECT * FROM test_ks.rlac WHERE region = 'EU'` (a `READ`, verb 3) and `SELECT * FROM
  test_ks.rlac` (a `RANGE_SLICE`, verb 9). The `READ` is a digest request (flags `01`, digest version 11), the
  `RANGE_SLICE` a data request. Each carries the parameter `CAL_BAC` and, as the only expression of its row filter,
  DSE's row-level access control expression: the kind byte `04` (a user expression), the 4-byte id under which the
  receiver registers the expression class (`00000000`: DSE registers it first), the 2-byte length `0012`, then the
  role and its authentication scheme (`0006 "reader" 0008 "INTERNAL"`). Which of DSE's expression versions these
  bytes are was not told apart by the capture. Node 3 received the same bytes but the message id. Both answered the
  two `EU` rows; the read of `region = 'US'` was refused (`Unauthorized`).
* `gossip-digest-ack.txt`: the `GOSSIP_DIGEST_ACK` (verb 15) node 1 sent to node 3 in the restart above, carrying
  the full states of the three nodes, each with `RELEASE_VERSION` `3.11.3.5151` and the DSE state (ordinal 9).

### `batches/dse-5.1.51/` and `paxos/dse-5.1.51/`

`system.batches` of node 2: the node 3 JVM was stopped with SIGSTOP and, right after, `CONSISTENCY ALL; BEGIN BATCH
INSERT INTO test_ks.bt (id, v) VALUES (1, 'b1'); INSERT INTO test_ks.bt (id, v) VALUES (2, 'b2'); APPLY BATCH;`
ran through node 1 (`test_ks.bt`: `id int PRIMARY KEY, v text`, id `feac0910-d9c8-11f1-9d05-ff904c15f3ab`); the
batch log write timed out (`write_type BATCH_LOG`, consistency `TWO`) and `cqlsh` retried once, so node 2 held two
batches; `nodetool flush system batches` on node 2 wrote the sstable `batches-<id>/me-1-big-*` and
`select-batches.txt` is `SELECT id, mutations, version, writetime(version) FROM system.batches` there (version 11).
Node 3 was resumed with SIGCONT.

`system.paxos` of node 1, after `INSERT INTO test_ks.lwt (id, v) VALUES (1, 1) IF NOT EXISTS;
UPDATE test_ks.lwt SET v = 2 WHERE id = 1 IF v = 1; INSERT INTO test_ks.lwt (id, v) VALUES (2, 1) IF NOT EXISTS;`
through node 1 (`test_ks.lwt`: `id int PRIMARY KEY, v int`, id `ff56c801-d9c8-11f1-9d05-ff904c15f3ab`):
`select-paxos.txt` is `SELECT row_key, cf_id, in_progress_ballot, proposal_ballot, proposal, proposal_version,
most_recent_commit_at, most_recent_commit, most_recent_commit_version, writetime(most_recent_commit_at),
ttl(most_recent_commit_at) FROM system.paxos` (two rows, both versions 11, no proposal, TTL 864000), then
`nodetool flush system paxos` wrote `paxos-<id>/me-1-big-*`.

### `schema/dse-5.1.51/`

Authentication and authorization were then turned on in `dse.yaml` on every node (`authentication_options`
enabled with `default_scheme: internal`, `role_management_options` `mode: internal`, `authorization_options`
enabled with `allow_row_level_security: true`; `cassandra.yaml` already names `DseAuthenticator`, `DseAuthorizer`
and `DseRoleManager`), applied by a drain and restart of each node in turn. As the superuser, through node 1:

```
CREATE TABLE IF NOT EXISTS test_ks.rlac (region text, id int, v text, PRIMARY KEY (region, id));
INSERT INTO test_ks.rlac (region, id, v) VALUES ('EU', 1, 'eu1');
INSERT INTO test_ks.rlac (region, id, v) VALUES ('EU', 2, 'eu2');
INSERT INTO test_ks.rlac (region, id, v) VALUES ('US', 1, 'us1');
CREATE MATERIALIZED VIEW IF NOT EXISTS test_ks.rlac_by_v AS SELECT region, id, v FROM test_ks.rlac
    WHERE region IS NOT NULL AND id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, region, id);
CREATE ROLE IF NOT EXISTS reader WITH PASSWORD = '<random, not recorded>' AND LOGIN = true;
CREATE ROLE IF NOT EXISTS writer WITH LOGIN = false;
GRANT MODIFY ON TABLE test_ks.t TO writer;
GRANT SELECT ON KEYSPACE test_ks TO writer;
RESTRICT ROWS ON test_ks.rlac USING region;
GRANT SELECT ON 'EU' ROWS IN test_ks.rlac TO reader;
RESTRICT ROWS ON test_ks.rlac_by_v USING region;
GRANT SELECT ON 'EU' ROWS IN test_ks.rlac_by_v TO reader;
-- extensions-restricted.txt taken here
UNRESTRICT ROWS ON test_ks.rlac_by_v;
```

Table ids: `rlac` `a592c7f0-d9c9-11f1-9381-4ff58d61cdfc`, `rlac_by_v` `a6158c80-d9c9-11f1-9381-4ff58d61cdfc`.
`extensions-restricted.txt`: `SELECT keyspace_name, table_name, extensions FROM system_schema.tables` and the same
of `system_schema.views` for `test_ks` on node 1: `{'DSE_RLACA': 0x726567696f6e}` (the bytes of `region`) on
`rlac` and on `rlac_by_v`. The `UNRESTRICT ROWS` on the view failed on node 1, twice, with a server error
(`java.lang.AssertionError` in `Schema.addTable`, called from DSE's `UnRestrictRowsStatement.announceMigration`).
`extensions-after-unrestrict.txt`, the same selects afterwards: node 1 then held a row of `system_schema.tables`
named `rlac_by_v` (the view's id, no extension) beside the view, which kept its extension.
`extensions-per-node.txt`: the rows of `rlac` and `rlac_by_v` in both tables on each node, each node's output
after a line `--- node <N>` added by the capture: the restriction of the table reached every node, the one of the
view and the table row stayed on node 1. At the end of the run node 1, restarted after a drain, did not start:
`java.lang.RuntimeException: Attempting to load already loaded view test_ks.rlac_by_v` (`Schema.load`).

`sstables/`: after `nodetool flush system_schema` and `nodetool flush system_auth` on node 1, every
`system_schema` table directory and `system_auth/role_permissions-<id>` of node 1, as in its data directory
(`system_auth.roles`, which holds password hashes, is left out; `role_members` had no sstable; DSE 5.1.51 has no
`resource_role_permissons_index`). `select-system-auth.txt`: `cqlsh` of `SELECT *` of `role_permissions`, of
`resource_role_permissons_index` (refused: `unconfigured table`; the path of the input file `cqlsh` printed before
the error was cut to its name), of `role, member` of `role_members` (no row) and of
`role, is_superuser, can_login, member_of` of `roles`. The grants include the `PROXY.EXECUTE` and `PROXY.LOGIN`
that DSE gives the creator of a role, and the `rows/EU/data/test_ks/rlac` and `rows/EU/data/test_ks/rlac_by_v`
resources of the row grants.

The reads of `messages/dse-5.1.51/rlac-read.txt` came next, by the role `reader` through node 1.

### `txn/dse-5.1.51/`

The transaction log of a compaction on the third cluster's node. DSE writes the absolute path of each sstable into
the records, so that node's data directory was `/dev/shm/cassandra/data`. Keyspace `txn_ks` (`SimpleStrategy`, RF
1), table `txn (pk int, ck int, v text, PRIMARY KEY (pk, ck))` (id `0a90f7d0-d9ca-11f1-9764-4fa0c9d7f524`),
automatic compaction disabled, four flushes of 2 000 rows each (`v` 1 000 random hexadecimal characters), then
`nodetool setcompactionthroughput 1` and `nodetool compact txn_ks txn`, while a loop copied every `*_txn_*.log` of
the table directory each time its content changed. `in-progress/` holds the log as it was while the compaction ran
(its `ADD` record of `me-5-big`), `committed/` as it was just before DSE deleted it: the `ADD`, a `REMOVE` of each
of `me-1-big` to `me-4-big` and the `COMMIT`. Each record ends with Apache 3.11's checksum, a CRC32 over the path,
the type, the update time (low then high half) and the number of files. A test that hands these logs to this
software's transaction log code must first move the record paths to its own directory and compute the checksums
again by that rule, so that nothing acts on `/dev/shm/cassandra/data`.

### `conf/dse-5.1.51/`

`installed/`: `cassandra.yaml`, `jvm.options`, `cassandra-rackdc.properties` and `dse.yaml` as DSE installs them,
unchanged (`start_rpc: true`). `running/`: the same four files of node 1 at the end of the run, where the
paths of the node's directories (`data_file_directories`, `commitlog_directory`, `saved_caches_directory`,
`hints_directory`, `cdc_raw_directory`) were cut to `<node directory>/<name>` (the files are the node's own
configuration as the capture edited it before the node's first start: its item of `data_file_directories` is
indented by four spaces where the installed file has five); they differ from the installed ones
in those lines, `listen_address`, `broadcast_address`, `rpc_address` and the seeds of `cassandra.yaml`, and the
authentication, role management and authorization lines of `dse.yaml` above.

Not fixtures, recorded here: `java -version` printed `openjdk version "1.8.0_512"` (Temurin, build
`1.8.0_512-b09`); no installed file of DSE is a netty-tcnative library: the server's netty is
`netty-all-4.0.54.1.dse.jar`, whose only native library is the epoll transport
(`META-INF/native/libnetty_transport_native_epoll_x86_64.so`).

## `views/`

Single DSE nodes with materialized views in keyspace `v`, for the tests of views in `DSE_6_8` and `DSE_6_9`. Each node
was the `docker.io/datastax/dse-server` image of its release, started with `CLUSTER_NAME=dse_fixture`, `NUM_TOKENS=1`,
`DC=dc1` and `RACK=rack1` on 2026-12-05, given the CQL files of this directory with `cqlsh -f` (`writes.cql`: a
`-- flush` line was `nodetool flush v`, a `-- sleep <seconds>` line a pause) and drained. Copied: the data directories
of `system_schema` and `v` (snapshots left out, empty table directories not kept, and the `system_schema` tables
`vertices`, `edges`, `triggers`, `functions`, `aggregates` and `indexes` left out, which held only partition
deletions), those of `system.built_views` and `system.view_builds_in_progress`, and `nodes/local` of the metadata
directory.

| Directory | `RELEASE_VERSION` | Schema version | Host id | Token |
|---|---|---|---|---|
| `dse-6.8.66` | `4.0.0.6866` | `b2461fb3-d724-3d98-a7c8-15c87e4d7687` | `9ae52889-3d55-4f58-a712-aeae8a33d43e` | `1340326297122284446` |
| `dse-6.9.26` | `4.0.0.6926` | `72d6cd33-3d0a-3de8-987c-bd8abaf8ec84` | `db38eda1-150c-4dd9-a50d-c857a115c72a` | `1054942250772450058` |

Each node was started with `-Dcassandra.mv.create_legacy_schema=true` and given `schema-legacy.cql`, whose views have
DSE's legacy format (`system_schema.views.version` 0), no hidden columns, and `required_for_liveness` false on every
column; then restarted without the property and given `schema.cql` (and
`schema-69.cql` on 6.9.26), `writes.cql`, the same with `v.lt`, `writes-other.cql` (and `writes-69.cql` on 6.9.26),
`ddl-after.cql`, `writes-after.cql` and `schema-built.cql`, whose views DSE built from the written base tables. The
views of `schema.cql` and `schema-built.cql` have DSE 6.7's format (version 1) with their hidden columns in
`system_schema.hidden_columns`; `rt1`, `rlt` and their views, the twins of `t1`, `lt` and theirs, were left empty. DSE
failed, with a `NullPointerException` in its view update generator, the five writes of `writes.cql` to `v.t1` that move
or delete a row of `t1_two`, whose primary key has the regular base columns `v` and `a`, while `a` is null (`v.lt`, whose
views are legacy, has them): `SET v = 2 WHERE k = 10`, `DELETE v ... WHERE k = 12`, `DELETE ... WHERE k = 14`,
`DELETE ... WHERE k = 6` and `SET v = 7 WHERE k = 15`. It also refused `ALTER TABLE v.tadd ADD st int static` with an
`AssertionError` ("Expect view v.tadd_all to be new but got legacy schema"), so `tadd` has no `st` and the update of
`st` in `writes-after.cql` failed. Last, a keyspace `vb` got a view whose build was stopped with `nodetool stop
VIEW_BUILD` (it had rows in `system.view_builds_in_progress` and none in `system.built_views`), and was dropped.

`dse-6.8.66-rows.txt`, `dse-6.9.26-rows.txt`: what `cqlsh` printed for `SELECT * FROM v.<view>` of the views the tests
read, on the `dse-*` node after the last of these CQL files and before the drain.

## `views-filtered/`

Single DSE nodes with legacy materialized views that filter on columns outside their primary key, in keyspace `v`, for
the tests of such views in the DSE modes. Each DSE 6 node was the `docker.io/datastax/dse-server` image of its release,
started with `-Dcassandra.mv.create_legacy_schema=true`, `CLUSTER_NAME=dse_fixture`, `NUM_TOKENS=1`, `DC=dc1` and
`RACK=rack1` on 2026-12-07, given `schema.cql` and then `writes.cql` with `cqlsh -f` (a `-- flush` line was `nodetool
flush v`, a `-- sleep <seconds>` line a pause), and drained. Every view of the DSE 6 nodes has DSE's legacy format
(`system_schema.views.version` 0), the only one DSE 5.1 has. `rf` and its views, the twins of `f` and its views, were
left empty. Copied as for `views/`.

| Directory | `RELEASE_VERSION` | Schema version | Host id | Token |
|---|---|---|---|---|
| `dse-6.8.66` | `4.0.0.6866` | `c391bbdd-978a-3356-a3c4-e69d672d0f73` | `9f1a750a-2937-4854-a25d-c25c388b6703` | `1198511599491486965` |
| `dse-6.9.26` | `4.0.0.6926` | `c167a0ab-4341-3d86-abf2-e69c4f9fde12` | `7dc38e3d-ea86-4fb4-b639-d65c968ac721` | `1521647563984483274` |
| `dse-5.1.51` | `3.11.3.5151` | `332864a9-3ea8-3653-ae52-c8251b0b2f1b` | `f3741f0d-1c78-479b-8b4c-f9f76ae4eb4b` | `-9000000000000000000` |

`dse-5.1.51` was the `docker.io/datastax/dse-server:5.1.51` image, a node started in the container with `bin/dse
cassandra` on 127.0.0.1, cluster `dse_fixture`, `GossipingPropertyFileSnitch` (`dc1`, `rack1`), one token, Thrift off,
on 2026-12-07, with `-Dcassandra.mv.allow_filtering_nonkey_columns_unsafe=true`, which DSE 5.1 needs to create such
views, and given the same files. Copied as for `views/`, with `system.local` and `system.peers` instead of `nodes`, and
`system.views_builds_in_progress`, DSE 5.1's name of that table.

`dse-6.8.66-rows.txt`, `dse-6.9.26-rows.txt`, `dse-5.1.51-rows.txt`: what `cqlsh` printed for `SELECT * FROM v.<view>`
of the views of `f`, on the `dse-*` node after `writes.cql` and before the drain. DSE 5.1.51 gave the rows DSE 6.8.66 gave.
