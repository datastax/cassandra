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

# Group C — commit log, hints, batchlog and Paxos state written by DSE

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P08 — DSE's commit log segments and hints files at the first start (#2744)

**Tier:** 1 — deletes DSE's commit log segments after the startup replay, and loads, dispatches and deletes DSE's hints
files through the stock hints path. **Without DSE:** minor — the DSE branches are keyed on the mode or on descriptor
version -1; two always-on fixes change only how a malformed UDT or tuple value is rendered.
**Size:** production +167 / −6 lines (`src/java`, `tools/dsepreflight/src`), tests +1831 / −3; 14 files.
**Base:** feature branch.

**What it does**
* `CommitLog.recoverSegmentsOnDiskNoArchive`: in the DSE 6 mode, a segment of version 680 read by the startup replay
  without failed mutations goes to the segment handler as fully replayed, its skipped-mutations flag ignored, so the
  default handler deletes it after the flush; one INFO line when the file is gone.
* `HintsDescriptor`: in the mode, DSE's `<host id>-<ts>-v1.hints` files are loaded as they are; descriptor version -1
  maps to `VERSION_DSE_68`, and `v1` stays in the names of the file, its `.crc32` and `-Statistics.hints`.
* The stock dispatcher re-encodes each hint at the peer's version; a fully delivered DSE file is deleted with its
  companions. This software never writes into a DSE file.
* `HintsDispatcher` skips hints of unknown tables and columns in a DSE file and logs one WARN per file and dispatch
  (at most once a minute); a read error marks the DSE file corrupt and leaves it in place, never through the disk
  failure policy (`HintsDispatchExecutor`).
* A DSE file whose header fails its checksum, is cut, compressed, encrypted or has another version under a `-v1` name
  is left in place at load with one WARN; a file for a host not in the ring stays (`truncatehints` removes it).
* A WARN, at most every ten minutes per node, for a page a pre-4.0 peer leaves unacknowledged (inactive until P11).
* `AbstractCell.toString` renders one field of a non-frozen UDT cell; `TupleType.getString` refuses a field length past
  the end of the value instead of slicing it (an allocation of about 1 GB from a malformed length).

**Look at first**
* `db/commitlog/CommitLog.java` — `isReplayedDseSegmentToDelete`: true for a 680 segment in the mode whatever mutations
  of unknown tables it skipped (gives up the keep-the-segment rule of CNDB-15916 for DSE segments); only
  `FlushReason.STARTUP`. Does any custom `CommitLogSegmentHandler` rely on the invalid flag? (P44c shortens the INFO.)
* `hints/HintsDescriptor.java` — `readFromFileQuietly`, `isDispatchable`, `skipDse6File`: every failure on a `-v1` name
  is a WARN and `Optional.empty()`; an empty `-v1` file still goes through `handleDescriptorIOE`. Outside the mode a
  version -1 header under this software's name is loaded (`DseHintsFileTest` asserts it) and then takes the DSE
  branches of the dispatcher.
* `hints/HintsDispatcher.java` — `sendHints`: the `RuntimeException | IOError` catch for DSE files only;
  `isUnknownColumn` matches `RuntimeException` by class and the message prefix `Unknown column ` of
  `Columns.Serializer`, a string match that a later change of that text breaks silently.
* `hints/HintsDispatchExecutor.java` — the `FSReadError` branch for version -1 (`cleanUp`, `markCorrupted`, `continue`)
  and `dropOrConvert` returning early for DSE files of a host not in the ring, also during a hints transfer.
* `db/rows/AbstractCell.toString`, `db/marshal/TupleType.getString` — always on; output of log and debug strings only.

**Removed in the simplification**
* `DseHintsConverter` (conversion into this software's files at dispatch start, about 870 lines), its
  `JVMStabilityInspector` helper, the `HintsCatalog` accessor and the test seams — delivery in place; the rollback now
  finds DSE's file whole (duplicates at most): RUNBOOK-REFERENCE.md section 4.
* The conversion INFO and WARN lines — the stock `Finished hinted handoff of file ...` and `Deleted hint file ...`, and
  the three DSE WARNs above; RUNBOOK-REFERENCE.md appendix A.10.
* Deletion of DSE files for hosts not in the ring, and the all-or-nothing rule for a cut file — the file stays; a file
  cut in its last record is delivered up to the cut; check P7 of RUNBOOK-REFERENCE.md section 3a.
* The remedy in the WARN of unacknowledged hints — RUNBOOK-REFERENCE.md section 3b, "Hints to DSE nodes".
* `DseHintsConversionTest` (1,682 lines) — `DseHintsInPlaceTest`.

**Tests**
* `DseCommitLogReplayTest`: replays the captured DSE 6.8.65 and 6.9.26 segments (real files) in both modes and asserts
  their deletion. `DseReplayedSegmentTest`: the selection by file name only.
* `DseHintsInPlaceTest`: DSE hints content from the captured fixtures, under a header rebuilt by
  `DseFixtures.writeDseHintsFile`, delivered to a mocked peer of this software (version 4.0); unknown tables and
  columns, a damaged record, a hint that does not decode, a host not in the ring, `NONE`. `DseHintsFileTest`: loading
  and the WARNs of every refused header. `DseHintsContentTest`: decoding of the captured files.
* Added only: `CommitLogSegmentManagerCDCTest` (one test), `CellTest` (two tests). No existing assertion changed.
* Not covered here: delivery to a DSE 6 node (needs the pre-4.0 codec of P10 and P11); the unacknowledged-hints WARN;
  a custom segment handler.

**Questions**
* A `-v1` file still pending when the node leaves the mode is no longer loaded, without any WARN; the runbook checks
  for it by hand before the switch. Should the first start outside the mode warn or refuse?
* Should the version -1 branches also require the mode, so that no version -1 file is dispatched outside it?

## P19 — batchlog and Paxos state stored by DSE (#2753)

**Tier:** 1 — changes how `system.batches` and `system.paxos` rows are decoded, in every mode. **Without DSE:** yes —
a `system.paxos` row with no ballot yields no key state; rows stored by this software decode as before.
**Size:** production +22 / −8 lines (`src/java`, `tools/dsepreflight/src`), tests +1686 / −1; 12 files.
**Base:** P13 (parallel to P14).

**What it does**
* `BatchlogManager.ReplayingBatch.addMutations` decodes the mutations at `DseCompat.storedDecodingVersion(version)`,
  in every mode: 256 and 512 at `VERSION_40`, 768 to 1536 at `VERSION_DSE_68`, below 256 unchanged.
* `PaxosRows.getUpdate` (accepted proposal and commit) and `proposalIsEmpty` decode at the same mapped version.
* `PartitionUpdate.isEmpty(..., int version)` skips DSE's maximum timestamp at `VERSION_DSE_68`; the three-argument
  form stays, at the current version.
* `PaxosRows.getCommitState` returns null for a row without any ballot (three lines identical to the fix
  `PaxosRows: no key state for a system.paxos row without any ballot` on main, with its `PaxosRowsTest` case).
* A stored version of 256 or more that is none of DSE 6's throws `IllegalArgumentException: Not a DSE 6 messaging
  version: <n>`; the unused `DseCompat.DSE_STORED_VERSIONS_TEXT` (P02) is removed.

**Look at first**
* `service/paxos/uncommitted/PaxosRows.java` — `proposalIsEmpty` and `getUpdate`: the exception for an unknown DSE
  version fails every read of the row: the LWTs of its partition, the flush of `system.paxos`, the startup rebuild and
  Paxos repair. Is a failing flush of a system table acceptable for a row no supported DSE release writes?
* `PaxosRows.getCommitState` — the new `return null`; both callers (`PaxosMemtableToKeyStateIterator.computeNext`,
  `PaxosStateTracker`) already skip null. Confirm no other consumer needs a key state for such a row.
* `db/partitions/PartitionUpdate.java` — `isEmpty` with a version: the extra 8 bytes must match the skip in the
  `VERSION_DSE_68` deserializer.
* `batchlog/BatchlogManager.java` — `addMutations`: an `IOException` (a table unknown here) still drops the batch with
  the base WARN; any other failure, the unknown-version exception included, aborts the replay cycle at every replay.

**Removed in the simplification**
* Keeping an undecodable batch (`undecodableBatches`, the ERROR per batch, its cap, the periodic WARN,
  `UndecodableBatchException`, the handling of a batch awaiting its interceptor) — the fix `BatchlogManager: keep a
  batch that cannot be decoded and replay the others` on main; until then RUNBOOK-REFERENCE.md section 6, "A batch of
  `system.batches` that cannot be decoded".
* Special handling of batches without mutations or without a version — gone: base behaviour.
* The WARN naming the tables of a skipped DSE batch — the base `Skipped batch replay of <id> due to <reason>`;
  RUNBOOK-REFERENCE.md appendix A.10.
* The Paxos unknown-version case (an error naming the key and the remedy, the `getAccepted` overload and its use in
  `SystemKeyspace`, such a proposal counted as in progress) — `Not a DSE 6 messaging version: <n>`;
  RUNBOOK-REFERENCE.md section 6, "`Not a DSE 6 messaging version: <n>`".
* The test accessors of `BatchlogManager`; `BatchlogManagerInterceptorTest` is no longer touched.

**Tests**
* `DsePaxosRowsTest` and in-JVM `DsePaxosStateTest`: the real DSE 6.8.65 `system.paxos` rows and the real DSE 6.9.26
  `system.paxos` sstable, both modes, LWTs over them, the refusal of an unknown version and the state after the row is
  deleted. `MixedModePaxosV1Test`: LWTs between HCD 1.2 nodes and nodes of this software (`jvm-dtest-dse`).
* `DseBatchlogReplayTest`, in-JVM `DseBatchlogStateTest`, `MixedModeDseBatchlogTest`: `system.batches` rows built by
  hand from the mutations of the hints fixtures, tagged with versions chosen by the test (256/512, 1024, 1536); no row
  written by DSE was captured.
* Changed: `DseCompatTest` (the assert of the removed constant). Added: `PaxosRowsTest.testRowWithoutBallot`.

**Questions**
* Is the mapping of `system.batches.version` right without a captured DSE batch row?

## Group notes
* P08 and P19 share the DSE hints fixtures: P19's batches carry the mutations P08 delivers, decoded at the same
  `VERSION_DSE_68` layout.
* P08 acts only in the DSE 6 mode; P19 decodes DSE rows in every mode, because the rows outlive the mode. A node that
  leaves the mode with a DSE hints file left ignores it; it still replays DSE batches and reads DSE Paxos rows.
* Both patches now leave undecodable DSE data to the base code or to the operator: DSE hints files stay in place, a
  batch that cannot be decoded aborts the replay cycle until the batchlog fix is on main.
* P19 depends on `DseCompat.storedDecodingVersion` (P02) and the in-JVM harness (P13); P08 on
  `CommitLogDescriptor.VERSION_DSE_68` and the startup check that lets version-680 segments through.
* The pre-4.0 delivery of DSE hints files is tested with the message codec (P10) and the handshake (P11), not here.
