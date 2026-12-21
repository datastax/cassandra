# AGENTS.md

Instructions for agents and contributors.

Also read `AGENTS.local.md` at the repository root, if it exists: it holds the personal instructions of the current user
(git-ignored: never commit it).

The build tool is Apache Ant (`build.xml` at the repository root).
Run every command from the root of the checkout (or of the git worktree) you are working in: build output goes to `build/`
inside that directory, so worktrees do not interfere with each other.

## Prerequisites

- JDK 11, 17, 21 or 22 (`java.supported` in `build.xml`; the default is 11). Other JDKs fail with `Unsupported JDK version`.
  Using a non-default JDK only prints `Non default JDK version used: <n>` and is fine.
- Apache Ant 1.10+. Ant is the only build tool: do not use Maven, Gradle or any other.
- Python 3.8 to 3.13 (`python3`) and `virtualenv`: required by `cqlsh` (`bin/cqlsh`, `pylib/`) and by the CQLSH tests.
- Do not add or upgrade dependencies without approval.

## Source files and commits

- New files written for this repository carry the IBM copyright header, not the Apache or DataStax one. Copy the header of a
  recent file, e.g.
  [`CostCalculator.java`](src/java/org/apache/cassandra/sensors/CostCalculator.java).
- Files ported from Apache Cassandra or another project keep their original license header. Never replace or remove the header of
  an existing file.
- Commit message title: `<PROJECT>-<number>: <meaningful description>`, e.g.
  `CNDB-20552: Fix paged reads of some static columns from trie memtables` (the project is `CNDB`, `HCD`, ...; GitHub appends
  the PR number when squash-merging). The body explains what and why.
- The commit message ends with a trailer, after a blank line:
  ```
  patch by <Authors,>; reviewed by <Reviewers,> for <PROJECT>-<number>

  Assisted-by: AGENT_NAME
  ```
  `AGENT_NAME` is the name of the agent writing the commit: report only the name, not the model version. Ask the user for the
  authors and the reviewers: do not guess them. If the branch has a GitHub pull request, propose them from its metadata
  (`gh pr list --head <branch> --state all --json author,reviews`): the PR author as author and the approvers as reviewers.
  Show the complete commit message and get the user's confirmation before committing.
- Try to infer the project and the issue id from the branch name (e.g. branch `cndb-20324` gives `CNDB-20324`). If the
  branch name does not contain them, ask the user instead of guessing.
- Do not commit unless explicitly asked.

## Compile

- Main classes only: `ant build`
- Main and test classes (use this to validate any change, including test-only changes): `ant build-test`
- Main and test classes from scratch: `ant clean build-test`

`build-test` is incremental and takes a few seconds when little has changed. A fresh checkout or worktree needs a full build
first, which also resolves dependencies.

The incremental build can succeed when an unchanged caller no longer compiles. Build from scratch after a rebase or a merge, and
before the final tests of a change that alters the signature of, renames, moves or removes a class or member that other files use.
`ant clean` deletes earlier test results.

## Code checks and style

- `ant check` (or `.build/check-code.sh`, which runs it) runs `rat-check`, `checkstyle` and `checkstyle-test`. It depends on
  `_main-jar`, `build-test` and `gen-doc`, so it builds the jar, the test classes and the documentation itself and is slower
  than a plain build: run it before finishing a change. `gen-doc` needs Go 1.23.1 or later and access to GitHub: without them, run
  `ant check -Dant.gen-doc.skip=true`. `rat-check` ignores new files until they are committed: check their header yourself.
- Match the style of the file you are editing: 4-space indentation, no tabs, braces on their own line.
- Comments are concise: do not comment what the code already says. Complex classes and methods need concise English documentation.
- Do not bypass a checkstyle violation without a `checkstyle: suppress below '<check>'` or
  `checkstyle: suppress nearby '<check>'` comment (or the `checkstyle: permit this ...` one of the check, see
  [`.build/checkstyle.xml`](.build/checkstyle.xml)) that explains why.
- If a command fails because of the host environment and Docker is available, use the `.build/docker/` equivalent of the
  `.build/*.sh` script.

## Running tests

Do not run the whole test suite. Run:
- the tests you added or changed;
- the existing tests of the behavior you changed. When a change refuses or alters something that was accepted before (an option, a
  configuration, a query), search `test/` for its uses.

Unit and in-JVM distributed tests run by default with `storage_compatibility_mode: HCD_1`, which writes the formats of HCD 1.2.
`test-oa` and `test-latest` run in `NONE`. For changes to indexes, memtables, compaction, sstable formats or anything that depends
on the mode, run the same unit tests with `test-latest` too.

### Unit tests (`test/unit`)

```
ant testsome -Dtest.name=org.apache.cassandra.sensors.CoordinatorCostSensorsTest
ant testsome -Dtest.name=org.apache.cassandra.sensors.CoordinatorCostSensorsTest -Dtest.methods=testCoordinatorAddsReadAndWriteCostSerialReadWithPaging
```

`-Dtest.name` is the fully qualified class name; `-Dtest.methods` is an optional comma separated list of methods.
Add `-Dno-build-test=true` to skip the build only when the test classes are already compiled and up to date with the sources.
Never use it after changing any source or test file (it would run stale classes and hide the change): run `ant build-test` first,
or omit the flag.

For parameterized tests, `-Dtest.methods=<method>` may not match any test (the reported names carry the parameters):
omit it and run the whole class.

### In-JVM distributed tests (`test/distributed`)

```
ant test-jvm-dtest-some -Dtest.name=org.apache.cassandra.distributed.test.sensors.SensorsTest
ant test-jvm-dtest-some -Dtest.name=org.apache.cassandra.distributed.test.sensors.SensorsTest -Dtest.methods=<method>
```

These start several nodes in one JVM, with a heap of 1 GB: Ant adds its own limit after the `-Xmx8G` of the target.
`SensorsTest` runs in about one minute.

### Other test targets

All of them are defined in `build.xml`. `test.timeout` defaults to 480000 ms (8 minutes).

| Purpose | Command |
| :--- | :--- |
| Unit test with sstable compression, with CDC, or in mode `NONE` | `ant test-compression`, `ant test-cdc`, `ant test-oa` |
| Unit test with the latest configuration (mode `NONE`, BTI sstables, trie memtables, UCS, SAI as the default index) | `ant test-latest` |
| Long and burn unit tests | `ant long-testsome -Dtest.name=<class>`, `ant burn-testsome -Dtest.name=<class>` |
| Stress tool tests | `ant stress-test-some -Dtest.name=<class>` |
| In-JVM distributed tests with the latest configuration, but in mode `HCD_1` | `ant test-jvm-dtest-latest-some -Dtest.name=<class>` |
| A list of classes (one per line, e.g. `org/apache/cassandra/db/SomeTest.java`) | `ant testclasslist -Dtest.classlistfile=<file>` |

`test-compression`, `test-cdc`, `test-oa` and `test-latest` default to `-Dtest.name=*Test`, i.e. the whole unit test suite: always
pass `-Dtest.name=<simple class name>` (e.g. `-Dtest.name=CoordinatorCostSensorsTest`), or use `testclasslist-compression`,
`testclasslist-cdc`, `testclasslist-oa` or `testclasslist-latest` with a class list. The name selects every file with that name in
`test/unit`, and for `test-compression` also in `test/distributed`. A name that matches no file, such as a fully qualified one, runs
no test and still prints `BUILD SUCCESSFUL`.

### JMH microbenchmarks (`test/microbench`)

```
ant microbench -Dbenchmark.name=<simple class name>
ant microbench -Dbenchmark.name=<simple class name> -Djmh.args="-f 1 -wi 1 -i 3"
ant microbench-test -Dbenchmark.name=<simple class name>
```

`-Dbenchmark.name` is matched as a regex against the benchmark name: always pass it, otherwise all benchmarks run.
`-Djmh.args` passes extra JMH options. `microbench-test` runs each benchmark once to check that it works (not a performance
measurement). The result is written to `build/test/jmh-result.json`. Benchmark classes are named `*Bench` and their methods
annotated with `@Benchmark`. The targets are defined in [`.build/build-bench.xml`](.build/build-bench.xml).

### CQLSH tests (`pylib/cqlshlib/test`)

Python (pytest) tests of `cqlsh`, e.g. its output formatting and completion. They need Python 3 (see Prerequisites).

```
ant jar
env -u TMPDIR pylib/cassandra-cqlsh-tests.sh
```

The script creates a virtualenv with the dependencies of [`pylib/requirements.txt`](pylib/requirements.txt), starts a
single-node CCM cluster, runs `pytest` from `pylib/cqlshlib`, then removes the cluster. It requires the project to be built
(`ant jar`). It deletes `$TMPDIR` if it is set, and the earlier results and logs in `build/test`. It can exit with 0 when tests
fail: check the `pytest` summary.

To run a single file or test against an already running node, from `pylib/cqlshlib` in that virtualenv:

```
pytest test/test_cqlsh_output.py
pytest test/test_cqlsh_output.py -k test_boolean_output
```

The connection is set by `CQL_TEST_HOST`, `CQL_TEST_PORT`, `CQL_TEST_USER` and `CQL_TEST_PWD` (defaults `127.0.0.1`, `9042`,
`cassandra`, `cassandra`). Python style is checked with `pycodestyle --ignore E501,E402,E731,W503 bin pylib`. The Python
distributed tests (dtests) live in the separate `datastax/cassandra-dtest` repository, not in this checkout; `.build/run-ci`
defaults to `apache/cassandra-dtest`.

## Writing tests

Follow [`TESTING.md`](TESTING.md). In short:

- Structure each test as setup, precondition check, action under test, postcondition check.
- Cover every branch and the boundaries of value ranges, every state transition, and the exceptions raised for illegal
  states or arguments.
- Test behavior, not implementation details.
- Do not mock the storage layer when the component under test uses it: parameterize the keyspace/table instead.
- Avoid new dependencies on global state: pass collaborators through the constructor, or wrap the access in a
  `@VisibleForTesting protected` method that tests override.
- When fixing a bug, first write a regression test that reproduces it, then implement the fix and check the test passes.
- Cover all new or modified code with tests.
  - Unit tests (`test/unit`): the default choice, for logic that runs within a single node (one JVM, no cluster).
  - In-JVM distributed tests (`test/distributed`): for behavior that involves several nodes, such as replication,
    coordinator/replica interaction, gossip, streaming, repair, schema propagation, or upgrades.
  - JMH microbenchmarks (`test/microbench`): for changes to performance-sensitive code (hot paths, data structures,
    serialization); they complement, never replace, unit or distributed tests, which check correctness.
  - CQLSH tests (`pylib/cqlshlib/test`): for changes to `cqlsh` (`bin/cqlsh*`, `pylib/`).

## Running long commands from tools and agents

- Run `ant` as a background process and poll its log: a single tool call is limited to a few minutes, and shell jobs started
  with `&` inside a tool call are killed when the call returns.
- Do not use `ant clean` or `realclean` unless needed (see [Compile](#compile)): they force a full rebuild.
- Remove no files under `build/`: it is git-ignored.

## Reading results

- The console ends with `BUILD SUCCESSFUL` or `BUILD FAILED`. The `Tests run: N, Failures: F, Errors: E, Skipped: S` line of
  the `junit-timeout` output gives the result: check that it is there and counts the tests you meant to run.
- JUnit XML reports are written to `build/test/output/TEST-<fully qualified class name>.xml`, with `-<methods>` appended to the name
  when `-Dtest.methods` is used. `test-latest`, `test-oa`, `test-cdc`, `test-compression` and `testclasslist*` write to the
  directory literally named `build/test/output/@{tag}/`.
- Cassandra logs are written under `build/test/logs/<tag>_jdk<n>/`, where `<tag>` is empty for the default configuration and
  e.g. `compression` or `cdc` for the other targets:
  - unit tests: `TEST-<fully qualified class name>.log`
  - in-JVM distributed tests: `<suite name>/<cluster id>/<node>/system.log`, one file per node
- Test names in the reports carry a JDK suffix (for example `testFoo-_jdk22`).

## Code patterns

- DO NOT use Java Streams in production code
- DO NOT use `var` in production code: always specify the full types when declaring variables

## Boundaries

- Never modify generated files in `src/gen-java/`: they are built from the `src/antlr/` grammars.
- Never modify the dependencies in `lib/`.
- Ask before modifying the CQL grammar (`src/antlr/Cql.g`): changes cascade widely.
- Never commit secrets, credentials or API keys.
