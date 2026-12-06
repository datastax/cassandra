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

# Group E — the storage compatibility mode and the SAI on-disk format

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P09 — the DSE 6 mode from `storage_compatibility_mode`, and the SAI on-disk version it selects (#2743)

**Merged** on the feature branch. `storage_compatibility_mode` gained `DSE_6_8` and `DSE_6_9`, which alone turn the
DSE 6 mode on and select the SAI on-disk version (`Version.Selector.DEFAULT`: `aa`, `ca`); the setting
`internode_compatibility_mode` of P02 was removed. Its code is now simplified by P44a (one mode API, the DSE block of
`DatabaseDescriptor` moved to `DseCompatibilityConfig`) and P44b (yaml paragraph, `compatstatus` attributes): see
group D.

## P40 — SAI on-disk format of DSE 6.8 and 6.9, read and written (tests) (#2817)

**Tier:** 3 — one new unit test class, a javadoc and a fixture README correction; no production file.
**Without DSE:** no — no production change.
**Size:** production +0 / −0 lines (`src/java`, `tools/dsepreflight/src`), tests +1351 / −6; 3 files.
**Base:** preview branch.

**What it does**
* `DseSaiFormatCompatibilityTest` reads the DSE-written `dse-6.8.65-t` and `dse-6.9.26-t` fixtures (table `test_ks.t`,
  index `t_v_sai` on `v text`): the sstable is put in a table directory, cleaned and opened as at node start, the
  index registered as the `ColumnFamilyStore` constructor does, then its initialization and pre-join tasks run.
* Asserts DSE's index files are served without an index build, at the version of the release and at the default
  version (`ec`), with every file unchanged; queries through the index match a full scan.
* A corrupt per-sstable component (one byte of the tokens) fails its checksum at start and is rebuilt at DSE's
  version; a rebuild of a DSE sstable's index also keeps DSE's version.
* Writes the fixture rows again at the version each release selects (`DSE_6_8`: `aa`, `DSE_6_9`: `ca`) and compares
  with DSE's files: some components byte for byte (`aa`: `GroupComplete`, `GroupMeta`, `TokenValues`,
  `ColumnComplete`; `ca`: all seven per-sstable components and `ColumnComplete`), the others by decoded header,
  footer, metadata and postings.
* Two known divergences are asserted exactly: an `aa` flush posts one row per partition, at its last row (99 row ids
  against DSE's 196); DSE's `ca` files keep a posting for a cell deleted after indexing (`val3` at (2, ck1)).
* Fixture README and `DseFixtures` javadoc corrected: the 6.9.26 set holds other values (`v = 'val50'` is (24, ck2)
  there, (25, ck2) in the 6.8.65 set).

**Look at first**
* `DseSaiFormatCompatibilityTest` — the version of each release comes from `Version.Selector.DEFAULT` with the
  storage mode set (the helper near the end of the class), then applied with `SAIUtil.setCurrentVersion`, which swaps
  the selector by reflection: confirm the production path (P09's selector) is what fixes the expected version.
* The `Injections.Counter` on `CompactionManager.submitIndexBuild`: it only counts, and is scoped to the start.
* `assertAaPostings` / `assertCaPostings` — the accepted divergences; check they are asserted as exact sets, not as
  "at least".

**Tests**
* Real evidence: DSE-written index files. The trie version `bb` comes from
  `DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION`; the node does not run in the DSE 6 mode, and flushed
  sstables keep the test configuration's identifiers (SAI file names are compared without the sstable prefix).
* Not covered: DSE reading the files this software writes (the rollback case); that needs a DSE binary. The class
  javadoc says so.

**Questions**
* Is the `aa` divergence (one posting per partition, where DSE posts every row) safe for DSE 6.8 after a rollback,
  i.e. does DSE 6.8 read an `aa` posting as a partition and filter its rows, as this software does?
* Which production code makes a rebuild of a DSE sstable's index keep DSE's version even at the default version, and
  is that intended or incidental?

## P41 — storage_compatibility_mode UPGRADING keeps the 2038 limit of deletion times (#2877)

**Tier:** 1 — it changes, for every cluster, the largest expiration time a node in `UPGRADING` gives to the cells it
creates. **Without DSE:** yes — a TTL past 2038 through an `UPGRADING` coordinator is refused or capped.
**Size:** production +11 / −11 lines (`src/java`, `tools/dsepreflight/src`), tests +278 / −12; 12 files.
**Base:** feature branch, at a point before P09 and the fixtures README change were merged.

Not DSE code: a change of the stock mode `UPGRADING`, which the end of the upgrade from DSE relies on (README,
section 7, "The end of the upgrade").

**What it does**
* `CellData.getVersionedMaxDeletiontionTime` returns 2106 only when the storage mode is `NONE` (`disabled()`), 2038 in
  every other mode. The branch on `MessagingService.instance().versions.minClusterVersion` is gone: in this code base
  every node of this version speaks a messaging version with extended times whatever its storage mode, so the
  version cannot tell whether a peer is still in a 4.x-format mode.
* Why: a node in `UPGRADING` next to one in `HCD_1` accepted a TTL past 2038; the `HCD_1` peer stored it, then failed
  its next commit log replay ("A local deletion time should not be a legacy overflowed value").
* Every created expiration time goes through this method (`Attributes` for request and table-default TTLs,
  `ExpirationDateOverflowHandling.computeLocalExpirationTime` for cells and liveness info): through an `UPGRADING`
  coordinator a TTL past 2038 is refused ("exceeds maximum supported expiration date", policy `REJECT`, the default)
  or capped (`CAP`, `CAP_NOWARN`). Data already written with a later time is read as before.
* Offline tools and clients run as `NONE` (`DatabaseDescriptor.applyCompatibilityMode`, unchanged) and are not capped.
* Texts: `NEWS.txt` (Upgrading entry, upgrade steps), `CASSANDRA-14092.txt`, both yaml files, the javadoc of
  `StorageCompatibilityMode.UPGRADING`.

**Look at first**
* `CellData.getVersionedMaxDeletiontionTime` — the whole change. At this patch's base the method has no DSE clause;
  the feature branch now caps also when the node or tool writes for DSE 6 (`|| DseCompat.writesForDse6()` after
  P44a, added by P09). A rebase must keep that clause: tools and clients writing for DSE 6 run as `NONE` and would
  otherwise get 2106.
* Other producers of deletion or expiration times: confirm none derives its limit from the mode or the messaging
  version (the other uses of `supportsExtendedDeletionTime` serialize per peer version and are unchanged).
* `MixedModeTTLOverflowUpgradeTestBase.verifyPerCoordinator` — the per-coordinator expectation of the mixed
  `NONE`/`UPGRADING` step.

**Tests**
* New `ExpirationDateOverflowHandlingTest`: the limit for every enum value; `REJECT` and `CAP_NOWARN` in `HCD_1` and
  `UPGRADING` against `NONE`.
* New in-JVM `UpgradingModeExpirationLimitTest` (nodes of this software only, real gossip and network): an `HCD_1`
  node next to an `UPGRADING` one (refused through both coordinators, capped with `CAP`, the `HCD_1` node replays its
  commit log); a `NONE` node next to an `UPGRADING` one (a `MAX_TTL` write through `NONE` survives the `UPGRADING`
  replica's replay, flush and compaction; the same write through `UPGRADING` is refused). Fails without the change.
* Changed assertions, on purpose: `MixedModeTTLOverflow{After,During}UpgradeTest` expect 2038 with both nodes in
  `UPGRADING` (was 2106) and check the mixed step per coordinator; not run (they need older-version dtest jars).
  `TTLTest.testImprovedMaxTTL` now runs only in `NONE` (was "not before 5").
* Not covered: a long TTL through a coordinator in a DSE mode next to one in `UPGRADING`.

**Questions**
* Is losing the Apache Cassandra semantics (2106 once every node is in `UPGRADING`) acceptable for every user of this
  code base that stays in `UPGRADING` for a long time? Applications with TTLs or `default_time_to_live` above about
  11.1 years see their writes refused there.
* During the rolling restart to `NONE` the answer depends on the coordinator: is the `NEWS.txt` entry enough?

## P42 — the switch to UPGRADING in the text of the read guard (#2878)

**Tier:** 3 — one refusal text and tests. **Without DSE:** no — the text is printed in the DSE 6 mode only.
**Size:** production +2 / −2 lines (`src/java`, `tools/dsepreflight/src`), tests +23 / −13; 4 files.
**Base:** P10 (P11 sits on it).

**What it does**
* `DseReadGuard`: the refusal of a read with a feature DSE 6 lacks now says "run the query once
  storage_compatibility_mode is UPGRADING (or a later mode) on every node" (was `HCD_1`).
* The text follows the end of the upgrade: DSE mode, then `UPGRADING`, then `NONE`; there is no `HCD_1` step. No logic
  change: leaving the DSE mode is gated by "not a DSE mode", never by `HCD_1`.
* It requires P41 merged first: without it an `UPGRADING` coordinator can create deletion times past 2038
  that nodes still in a DSE mode cannot store.

**Removed in the simplification**
* The rewording of the WARN of hints not acknowledged by a DSE 6 node — gone: P08's WARN names no storage mode.
* The rewording of the yaml paragraph and of the DSE 6 upgrade marker — in P09 (merged), which names `UPGRADING`.

**Tests**
* `Dse6ReadGuardTest` asserts the new text. `Dse6StartupChecksTest` runs its node outside the mode in `UPGRADING`
  (was `HCD_1`); its refusal texts print the node's mode, so three expected messages change with it.
  `InternodeCompatibilityModeToolTest` checks every non-DSE storage mode (was `HCD_1` only).

## P43 — the DSE fixtures README: materialized views are not supported (#2883)

**Merged** on the feature branch. Documentation of test fixtures only: `test/data/dse-compat/README.md` no longer
describes DSE's hidden view columns and their tests; it says the upgrade from DSE does not support materialized views
and that the view files among the fixtures record what DSE writes for one. No code; nothing in P44a or P44b touches
it.

## Group notes
* P09 and P43 are merged; P44a and P44b (group D) carry the simplification of P09's code. Read P40 against the
  selector as it stands after P44a (`DseCompatibilityConfig` holds the trie version constant P40 imports).
* P40 tests what P09 relies on (that `aa`/`ca` written here match DSE's files) through `SAIUtil.setCurrentVersion`, not
  through a node in the mode; the fixture file names (`SAI_…` for 6.8.65, `SAI+ca+…` for 6.9.26) are the independent
  anchor, so a wrong mapping in the selector fails P40.
* P41 sits on an older point of the feature branch and changes no DSE code; its rebase meets P09's clause in
  `CellData.getVersionedMaxDeletiontionTime` (see its brief).
* P42 sits on P10 and must merge after P41, since its text sends the operator to `UPGRADING`, which is safe only with
  P41. P42's test edits of `Dse6StartupChecksTest` assert refusal texts that P44b later rewrites.
* P40 sits on the preview branch; no in-JVM test runs `DSE_6_9`.
