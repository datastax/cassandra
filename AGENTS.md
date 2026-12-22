# AGENTS.md

Also read `AGENTS.local.md` at the repository root, if it exists: the current user's own instructions (git-ignored, never commit it).
Run commands from the root of the checkout or worktree you work in; each has its own `build/`.

## Prerequisites

- JDK 11 (default), 17, 21 or 22. The `Non default JDK version used` message is fine.
- Apache Ant 1.10+, the only build tool.
- For `cqlsh`: Python 3.8 to 3.13. Its tests also need `virtualenv`.

## Source files

- New files written for this repository carry the IBM copyright header, not the Apache or DataStax one: copy it from a recent file,
  e.g. `src/java/org/apache/cassandra/sensors/CostCalculator.java`. Files ported from another project, such as Apache Cassandra,
  keep their original header. Never replace or remove the header of an existing file.
- Match the style of the file you edit: 4-space indentation, no tabs, braces on their own line.
- No Java Streams and no `var` in production code.
- Keep comments concise and don't state the obvious. Document complex classes and methods, in English.
- Suppress a checkstyle violation only with a comment that explains why: `checkstyle: suppress below '<check>'`,
  `checkstyle: suppress nearby '<check>'` or the check's `checkstyle: permit this ...` (see `.build/checkstyle.xml`).

## Commits

- Commit only when explicitly asked. Show the complete message and get the user's confirmation first.
- Title: `<PROJECT>-<number>: <meaningful description>`. Take the project (`CNDB`, `HCD`, ...) and the number from the branch name
  (`cndb-20324` gives `CNDB-20324`). If they aren't there, ask, don't guess. GitHub appends the PR number when squash-merging. The
  body explains what and why.
- End with this trailer, after a blank line:
  ```
  patch by <Authors,>; reviewed by <Reviewers,> for <PROJECT>-<number>

  Assisted-by: AGENT_NAME
  ```
  `AGENT_NAME` is the agent's name without the model version. Ask the user for the authors and reviewers, don't guess. If the branch
  has a pull request, propose its author as author and its approvers as reviewers
  (`gh pr list --head <branch> --state all --json author,reviews`).

## Build and check

- `ant build-test` compiles main and test classes: use it to validate any change. `ant build` compiles main classes only.
- `ant build-test` is incremental and can succeed when an unchanged caller no longer compiles. Run `ant clean build-test` after a
  rebase or a merge, and before the final tests of a change that alters the signature of, renames, moves or removes a class or
  member that other files use. `ant clean` deletes earlier test results. Otherwise don't clean. Never delete files in `build/`.
- Run `ant check` before finishing a change. It builds the jar, the tests and the documentation, then runs `rat-check`, `checkstyle`
  and `checkstyle-test`. Without Go 1.23.1+ or access to GitHub, run `ant check -Dant.gen-doc.skip=true`. `rat-check` ignores new
  files until they are committed: check their header yourself.
- If a command fails because of the host and Docker is available, use the `.build/docker/` equivalent of the `.build/*.sh` script.
- Run long `ant` commands in the background and poll their log: tool calls time out, and shell jobs started with `&` can die when
  the call returns.

## Running tests

Never run the whole test suite. Run the tests you added or changed and the existing tests of the behavior you changed. When a
change refuses or alters something accepted before (an option, a configuration, a query), search `test/` for its uses.

Unit and in-JVM distributed tests run by default in `storage_compatibility_mode: HCD_1`, which writes the formats of HCD 1.2. For
changes to indexes, memtables, compaction, sstable formats or anything that depends on the mode, run the same unit tests with
`test-latest` too.

These targets take a fully qualified class name, e.g. `ant testsome -Dtest.name=org.apache.cassandra.cql3.ListsTest`:

| Target | Tests |
| :--- | :--- |
| `testsome` | unit |
| `test-jvm-dtest-some` | in-JVM distributed: several nodes in one JVM, with a heap of 1 GB |
| `test-jvm-dtest-latest-some` | the same with the latest configuration, but in `HCD_1` |
| `long-testsome`, `burn-testsome`, `stress-test-some` | long, burn, stress tool |

- `-Dtest.methods=<method>,<method>` limits the methods. It may match nothing in a parameterized test: run the whole class.
- `-Dno-build-test=true` skips the build. Use it only when the compiled classes are up to date, never right after changing a file.

These unit test targets take a simple class name, e.g. `ant test-latest -Dtest.name=ListsTest`:

| Target | Configuration |
| :--- | :--- |
| `test-latest` | mode `NONE`, BTI sstables, trie memtables, UCS, SAI as the default index |
| `test-oa` | mode `NONE` |
| `test-compression`, `test-cdc` | sstable compression, CDC |

- Always pass the name: the default is the whole suite. It selects every file with that name, for `test-compression` also in
  `test/distributed`. A name that matches no file, such as a fully qualified one, runs nothing and still prints `BUILD SUCCESSFUL`.
- For a list of classes, `ant testclasslist -Dtest.classlistfile=<file>`, with one per line, e.g.
  `org/apache/cassandra/cql3/ListsTest.java`. Append `-latest`, `-oa`, `-compression` or `-cdc` to the target for the others.
- A unit test class times out after 8 minutes by default (`test.timeout`, in ms).

### Results

- `Tests run: N, Failures: F, Errors: E, Skipped: S` gives the result: check that it is there and counts the tests you meant to run.
- Reports: `build/test/output/TEST-<fully qualified class>[-<methods>].xml`. The targets that take a simple name and
  `testclasslist*` write to the directory literally named `build/test/output/@{tag}/`. Test names end in the JDK, e.g.
  `testFoo-_jdk22`.
- Logs: `build/test/logs/<tag>_jdk<n>/`, where `<tag>` is empty by default, or e.g. `compression`. Unit tests write
  `TEST-<fully qualified class>.log`, in-JVM distributed tests `<suite name>/<cluster id>/<node>/system.log`.

### Microbenchmarks

`ant microbench -Dbenchmark.name=<regex>`, optionally with `-Djmh.args="-f 1 -wi 1 -i 3"`.
`ant microbench-test -Dbenchmark.name=<regex>` runs each benchmark once, only to check that it works. Always pass the name, or nearly
all benchmarks run. The result is in `build/test/jmh-result.json`. Classes are named `*Bench` and their methods annotated with `@Benchmark`.

### cqlsh and Python distributed tests

- `ant jar`, then `env -u TMPDIR pylib/cassandra-cqlsh-tests.sh`: it runs `pytest` against a temporary CCM node, in a virtualenv it
  creates in `build/venv`. It deletes `$TMPDIR` if it is set, and the earlier results and logs in `build/test`. It can exit with 0
  when tests fail: check the `pytest` summary.
- One file, against a running node: `pytest test/test_cqlsh_output.py`, from `pylib/cqlshlib` in that virtualenv, with
  `-k test_boolean_output` for one test. `CQL_TEST_HOST`, `CQL_TEST_PORT`, `CQL_TEST_USER` and `CQL_TEST_PWD` default to
  `127.0.0.1`, `9042`, `cassandra`, `cassandra`.
- Python style: `pycodestyle --ignore E501,E402,E731,W503 bin pylib`.
- The Python distributed tests (dtests) are in `datastax/cassandra-dtest`; `.build/run-ci` defaults to `apache/cassandra-dtest`.

## Writing tests

Follow `TESTING.md`. In short:

- Cover all new or modified code. For a bug, first write a test that reproduces it, then check that the fix makes it pass.
- Set up, check the preconditions, act, check the postconditions.
- Cover every branch, the boundaries of value ranges, every state transition, and the exceptions for illegal states or arguments.
- Test behavior, not implementation details.
- Don't mock the storage layer when the component uses it: parameterize the keyspace/table.
- Avoid new dependencies on global state: pass collaborators through the constructor, or wrap the access in a
  `@VisibleForTesting protected` method that tests override.

Default to unit tests (`test/unit`). Use in-JVM distributed tests (`test/distributed`) for behavior across nodes (replication,
coordinator and replicas, gossip, streaming, repair, schema propagation, upgrades) and `pylib/cqlshlib/test` for `cqlsh`. For
performance-sensitive code, add a microbenchmark (`test/microbench`) to those tests, never instead of them.

## Boundaries

- Don't add or upgrade dependencies without approval, and never modify the ones in `lib/`.
- Never modify `src/gen-java/`: it is generated from `src/antlr/`.
- Ask before modifying the CQL grammar (`src/antlr/Cql.g`): changes cascade widely.
- Never commit secrets, credentials or API keys.
