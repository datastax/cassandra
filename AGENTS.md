# AGENTS.md

Instructions for agents and contributors.

Also read (from the repository root):
- [`.bob/AGENTS.md`](.bob/AGENTS.md): it holds shared custom instructions.
- `AGENTS.local.md` (if exists): it holds the personal instructions of the current user (git-ignored: never commit it).

The build tool is Apache Ant (`build.xml` at the repository root).
Run every command from the root of the checkout (or of the git worktree) you are working in: build output goes to `build/`
inside that directory, so worktrees do not interfere with each other.

## Prerequisites

- JDK 11, 17, 21 or 22 (`java.supported` in `build.xml`; the default is 11). Other JDKs fail with `Unsupported JDK version`.
  Using a non-default JDK only prints `Non default JDK version used: <n>` and is fine.
- Apache Ant 1.10+. Ant is the only build tool: do not use Maven, Gradle or any other.
- Python 3.8+ (`python3`) and `virtualenv`: required by `cqlsh` (`bin/cqlsh`, `pylib/`) and by the CQLSH tests.
- Do not add or upgrade dependencies without approval.

## Source files and commits

- New files carry the IBM copyright header, not the Apache or DataStax one. Copy the header of a recent file, e.g.
  [`CostCalculator.java`](src/java/org/apache/cassandra/sensors/CostCalculator.java).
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

`build-test` is incremental and takes a few seconds when little has changed. A fresh checkout or worktree needs a full build
first, which also resolves dependencies.

## Code checks and style

- `ant check` (or `.build/check-code.sh`, which runs it) runs `rat-check`, `checkstyle` and `checkstyle-test`. It depends on
  `_main-jar`, `build-test` and `gen-doc`, so it builds the jar, the test classes and the documentation itself and is slower
  than a plain build: run it before finishing a change.
- Match the style of the file you are editing: 4-space indentation, no tabs, braces on their own line.
- Comments are concise: do not comment what the code already says. Complex classes and methods need concise English documentation.
- Do not bypass a checkstyle violation without a `checkstyle: suppress below '<check>'` or
  `checkstyle: suppress nearby '<check>'` comment (see [`.build/checkstyle.xml`](.build/checkstyle.xml)) that explains why.
- If a command fails because of the host environment and Docker is available, use the `.build/docker/` equivalent of the
  `.build/*.sh` script.

## Running tests

Do not run the whole test suite. Run only the tests you added or changed.

### Unit tests (`test/unit`)

```
ant testsome -Dtest.name=org.apache.cassandra.sensors.CoordinatorCostSensorsTest
ant testsome -Dtest.name=org.apache.cassandra.sensors.CoordinatorCostSensorsTest -Dtest.methods=testCoordinatorAddsReadAndWriteCostSerialReadPaging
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

These start several nodes in one JVM and need up to 8 GB of heap (`-Xmx8G` is set by the target).
`SensorsTest` runs in about one minute.

### Other test targets

All of them are defined in `build.xml`. `test.timeout` defaults to 480000 ms (8 minutes).

| Purpose | Command |
| :--- | :--- |
| Unit test with sstable compression, CDC or the `oa` sstable format | `ant test-compression`, `ant test-cdc`, `ant test-oa` |
| Long and burn unit tests | `ant long-testsome -Dtest.name=<class>`, `ant burn-testsome -Dtest.name=<class>` |
| CQL tests only (`org.apache.cassandra.cql3` package, simple class name) | `ant cql-test-some -Dtest.name=ListsTest` |
| Stress tool tests | `ant stress-test-some -Dtest.name=<class>` |
| In-JVM distributed tests with the latest configuration | `ant test-jvm-dtest-latest-some -Dtest.name=<class>` |
| A list of classes (one per line, e.g. `org/apache/cassandra/db/SomeTest.java`) | `ant testclasslist -Dtest.classlistfile=<file>` |

`test-compression`, `test-cdc` and `test-oa` default to `-Dtest.name=*Test`, i.e. the whole unit test suite: always pass
`-Dtest.name=<simple class name>` (e.g. `-Dtest.name=CoordinatorCostSensorsTest`), or use `testclasslist-compression`,
`testclasslist-cdc` or `testclasslist-oa` with a class list.

### JMH microbenchmarks (`test/microbench`)

```
ant microbench -Dbenchmark.name=<simple class name>
ant microbench -Dbenchmark.name=<simple class name> -Djmh.args="-f 1 -wi 1 -i 3"
ant microbench-test -Dbenchmark.name=<simple class name>
```

`-Dbenchmark.name` is matched as a regex against the benchmark name: always pass it, otherwise all benchmarks run.
`-Djmh.args` passes extra JMH options. `microbench-test` runs each benchmark once to check that it works (not a performance
measurement). The result is written to `build/test/jmh-result.json`. Benchmark classes are named `*Bench` and annotated with
`@Benchmark` (`ant check` enforces it). The targets are defined in [`.build/build-bench.xml`](.build/build-bench.xml).

### CQLSH tests (`pylib/cqlshlib/test`)

Python (pytest) tests of `cqlsh`, e.g. its output formatting and completion. They need Python 3 (see Prerequisites).

```
ant jar
pylib/cassandra-cqlsh-tests.sh
```

The script creates a virtualenv with the dependencies of [`pylib/requirements.txt`](pylib/requirements.txt), starts a
single-node CCM cluster, runs `pytest` from `pylib/cqlshlib`, then removes the cluster. It requires the project to be built
(`ant jar`).

To run a single file or test against an already running node, from `pylib/cqlshlib` in that virtualenv:

```
pytest test/test_cqlsh_output.py
pytest test/test_cqlsh_output.py -k test_boolean_output
```

The connection is set by `CQL_TEST_HOST`, `CQL_TEST_PORT`, `CQL_TEST_USER` and `CQL_TEST_PWD` (defaults `127.0.0.1`, `9042`,
`cassandra`, no password). Python style is checked with `pycodestyle --ignore E501,E402,E731,W503 **/*.py`. The Python
distributed tests (dtests) live in the separate `apache/cassandra-dtest` repository, not in this checkout.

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
- Do not use `ant clean` or `realclean` unless needed: it forces a full rebuild.
- Remove no files under `build/`: it is git-ignored.

## Reading results

- The console ends with `BUILD SUCCESSFUL` or `BUILD FAILED`. The `Tests run: N, Failures: F, Errors: E, Skipped: S` line of
  the `junit-timeout` output gives the result.
- JUnit XML reports are written to `build/test/output/TEST-<fully qualified class name>.xml`.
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
