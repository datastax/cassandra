/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.tools.dsepreflight;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;

import org.apache.cassandra.config.CassandraRelevantEnv;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.format.big.BigSSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.logging.LoggingSupportFactory;

/**
 * {@code dsepreflight}: the preflight inspection of a DataStax Enterprise 6.8/6.9 node, or of a DSE 5.1.51 node,
 * before its in-place upgrade to HCD 2.0. Run on every DSE node, DSE running or stopped, from the unpacked HCD 2.0
 * tarball; it reads the node's files and never writes to them. It reports whether and how the node can be upgraded, and
 * exits with {@value #EXIT_BLOCKED} when it finds a feature that forbids the upgrade. The release of the node decides
 * which inspection runs ({@link #isDse51Node}): DSE 6's ({@link NodeInspector}) or DSE 5.1's
 * ({@link Dse51NodeInspector}). The aggregate mode checks the reports of every node of a cluster together. The
 * Paxos rollback mode lists the open Paxos rounds of a node to roll back to DSE ({@link PaxosRollback}), and the
 * rollback check tells whether a node of HCD 2.0 can go back to DSE 5.1 ({@link Dse51RollbackInspection}).
 * <p>
 * Exit codes: {@value #EXIT_READY} ready (warnings allowed), {@value #EXIT_BLOCKED} blocking findings (or, in the
 * aggregate mode, a cluster that is not ready), {@value #EXIT_ERROR} wrong usage or an error that stopped the
 * inspection, {@value #EXIT_INCOMPLETE} no blocking finding but the live state asked for with {@code --nodetool} not
 * read completely (result {@link NodeReport#INCOMPLETE}).
 */
public final class DsePreflight
{
    public static final int EXIT_READY = 0;
    public static final int EXIT_BLOCKED = 1;
    public static final int EXIT_ERROR = 2;
    /**
     * No blocking finding, but the live state asked for was not read completely: a code of its own, so that a script
     * never reads it as ready, nor as blocking findings or an error.
     */
    public static final int EXIT_INCOMPLETE = 3;

    static final long DEFAULT_NODETOOL_TIMEOUT_SECONDS = 120;
    static final String USAGE = "dsepreflight [options]                                 " +
                                "inspect this DSE 6 or DSE 5.1 node\n" +
                                "       dsepreflight --aggregate <directory> [--json <file>]   check the reports of a cluster\n" +
                                "       dsepreflight --paxos-rollback [options]                " +
                                "list the open Paxos rounds of a node to roll back to DSE\n" +
                                "       dsepreflight --rollback-check [options]                " +
                                "check a node to roll back to DSE 5.1";
    /** The options of the Paxos rollback mode only. */
    static final List<String> PAXOS_ROLLBACK_ONLY = List.of("snapshot", "paxos-dir", "not-restored", "dc", "serial-consistency", "cql");
    /** The options the Paxos rollback mode does not take. */
    static final List<String> PAXOS_ROLLBACK_EXCLUDED = List.of("aggregate", "nodetool", "nodetool-arg",
                                                                "nodetool-timeout", "nodetool-java-home",
                                                                "commitlog-dir", "hints-dir", "jvm-options",
                                                                "rollback-check", "saved-caches-dir");
    /** The options the aggregate mode takes; it refuses every other, so that none is silently ignored. */
    static final Set<String> AGGREGATE_OPTIONS = Set.of("aggregate", "json", "help");
    /** The options the rollback check takes; it refuses every other, so that none is silently ignored. */
    static final Set<String> ROLLBACK_CHECK_OPTIONS = Set.of("rollback-check", "dse-home", "conf-dir", "cassandra-yaml",
                                                             "data-dir", "metadata-dir", "commitlog-dir", "hints-dir",
                                                             "saved-caches-dir", "snapshot", "json", "help");

    private DsePreflight()
    {
    }

    public static void main(String[] args)
    {
        quietLibraryWarnings();
        int exitCode = run(args, System.out, System.err);
        System.exit(exitCode);
    }

    /**
     * Quiets the loggers whose messages are noise in the output of the tool, where anything that matters to the
     * inspection is a finding: the statistics of an sstable read by the tool can hold a partition size or cell
     * count histogram with values beyond the largest bucket of this software, which it logs with a warning as it clears
     * that bucket, and a transaction log the scan cannot read (finding TXN_LOG_UNREADABLE) is also logged with the whole
     * listing of its directory; a big sstable of a DSE 5.1 node, opened offline without its bloom filter, is logged
     * with a warning on the performance of reads, which the tool does not make.
     */
    private static void quietLibraryWarnings()
    {
        quiet(StatsMetadata.class.getName(), "ERROR");
        quiet("org.apache.cassandra.db.lifecycle", "OFF");
        // a big sstable opened offline has no bloom filter loaded, which its loader warns about
        quiet(BigSSTableReaderLoadingBuilder.class.getName(), "ERROR");
    }

    private static void quiet(String logger, String level)
    {
        try
        {
            LoggingSupportFactory.getLoggingSupport().setLoggingLevel(logger, level);
        }
        catch (Exception e)
        {
            // the messages stay: harmless
        }
    }

    /** Runs the tool; returns the exit code. */
    public static int run(String[] args, PrintStream out, PrintStream err)
    {
        Options options = options();
        CommandLine cmd;
        try
        {
            cmd = new DefaultParser().parse(options, args);
        }
        catch (ParseException e)
        {
            err.println(e.getMessage());
            printUsage(options, err);
            return EXIT_ERROR;
        }
        if (cmd.hasOption("help"))
        {
            printUsage(options, out);
            return EXIT_READY;
        }
        if (!cmd.getArgList().isEmpty())
        {
            err.println("unexpected arguments: " + cmd.getArgList());
            printUsage(options, err);
            return EXIT_ERROR;
        }
        try
        {
            // as a client: the configuration of the HCD 2.0 installation the tool runs from is neither read nor needed, and
            // none of its directories is created
            DatabaseDescriptor.clientInitialization(false);
        }
        catch (Throwable e)
        {
            err.println("cannot initialise the tool: " + e);
            return EXIT_ERROR;
        }
        String misuse = misuse(options, cmd);
        if (misuse != null)
        {
            err.println(misuse);
            printUsage(options, err);
            return EXIT_ERROR;
        }
        try
        {
            if (cmd.hasOption("aggregate"))
                return aggregate(cmd, out, err);
            if (cmd.hasOption("paxos-rollback"))
                return paxosRollback(cmd, out, err);
            if (cmd.hasOption("rollback-check"))
                return rollbackCheck(cmd, out, err);
            return inspect(cmd, out, err);
        }
        catch (Throwable e)
        {
            // an error too, so that the exit code is never that of blocking findings
            err.println((cmd.hasOption("paxos-rollback") ? "the listing of the open Paxos rounds failed: "
                         : cmd.hasOption("aggregate") ? "the aggregate failed: "
                         : cmd.hasOption("rollback-check") ? "the rollback check failed: "
                         : "the inspection failed: ") + e);
            return EXIT_ERROR;
        }
    }

    private static NodeLayout layout(CommandLine cmd)
    {
        NodeLayout.Options layoutOptions = new NodeLayout.Options();
        layoutOptions.dseHome = path(cmd, "dse-home");
        layoutOptions.confDir = path(cmd, "conf-dir");
        layoutOptions.cassandraYaml = path(cmd, "cassandra-yaml");
        layoutOptions.dseYaml = path(cmd, "dse-yaml");
        layoutOptions.rackdc = path(cmd, "rackdc");
        layoutOptions.jvmOptions = path(cmd, "jvm-options");
        if (cmd.hasOption("data-dir"))
            for (String dataDirectory : cmd.getOptionValues("data-dir"))
                layoutOptions.dataDirectories.add(Path.of(dataDirectory));
        layoutOptions.metadataDirectory = path(cmd, "metadata-dir");
        layoutOptions.commitLogDirectory = path(cmd, "commitlog-dir");
        layoutOptions.hintsDirectory = path(cmd, "hints-dir");
        layoutOptions.savedCachesDirectory = path(cmd, "saved-caches-dir");
        layoutOptions.dseHomeFromEnvironment = CassandraRelevantEnv.DSE_HOME.getString();
        return new NodeLayout(layoutOptions);
    }

    private static int inspect(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        boolean dse51 = isDse51Node(layout);
        if (!dse51 && cmd.hasOption("jvm-options"))
        {
            // an option is never ignored silently
            err.println("--jvm-options applies to DSE 5.1 nodes only, and this node is inspected as a DSE 6 node");
            return EXIT_ERROR;
        }

        Map<String, NodeReport.LiveCommand> live = null;
        if (cmd.hasOption("nodetool"))
        {
            long timeout = DEFAULT_NODETOOL_TIMEOUT_SECONDS;
            if (cmd.hasOption("nodetool-timeout"))
            {
                try
                {
                    timeout = Long.parseLong(cmd.getOptionValue("nodetool-timeout"));
                }
                catch (NumberFormatException e)
                {
                    timeout = 0;
                }
                if (timeout < 1)
                {
                    err.println("--nodetool-timeout must be a number of seconds, 1 or more: " + cmd.getOptionValue("nodetool-timeout"));
                    return EXIT_ERROR;
                }
            }
            String javaHome = cmd.getOptionValue("nodetool-java-home");
            if (javaHome != null)
            {
                Path java = Path.of(javaHome, "bin", "java");
                if (!Files.isRegularFile(java) || !Files.isExecutable(java))
                {
                    err.println("--nodetool-java-home must be a Java installation, with bin/java: " + javaHome);
                    return EXIT_ERROR;
                }
                javaHome = Path.of(javaHome).toAbsolutePath().toString();
            }
            String[] extra = cmd.getOptionValues("nodetool-arg");
            live = LiveState.collect(cmd.getOptionValue("nodetool"), extra == null ? List.of() : List.of(extra),
                                     timeout, javaHome, dse51 ? LiveState.DSE51_COMMANDS : LiveState.COMMANDS);
        }

        NodeReport report = dse51 ? new Dse51NodeInspector(layout, live).inspect(hostname())
                                  : new NodeInspector(layout, live).inspect(hostname());
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        printNodeReport(report, out);
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")), JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
        return exitCode(report);
    }

    /**
     * The exit code of a node report: {@link #EXIT_READY}, {@link #EXIT_INCOMPLETE}, else {@link #EXIT_BLOCKED}, so
     * that no other result exits as ready.
     */
    static int exitCode(NodeReport report)
    {
        if (NodeReport.READY.equals(report.result))
            return EXIT_READY;
        return NodeReport.INCOMPLETE.equals(report.result) ? EXIT_INCOMPLETE : EXIT_BLOCKED;
    }

    /**
     * What the result line adds to an {@link NodeReport#INCOMPLETE} result, which the counts alone do not explain;
     * nothing to the others.
     */
    static String resultNote(NodeReport report)
    {
        return NodeReport.INCOMPLETE.equals(report.result)
               ? "; the live state was not checked completely, see " + NodeReport.LIVE_UNAVAILABLE
               : "";
    }

    /**
     * Whether the node is a DSE 5.1 node, inspected by {@link Dse51NodeInspector}: DSE 6's {@code nodes} directory
     * ({@code nodes/local} or its {@code local.old}) is absent from the metadata directory, and the installation's
     * {@code ds_version.txt} names a release before DSE 6 (DSE 5.1, or an older one, which that inspection refuses),
     * or, without one, a data directory holds {@code system.local} (its directory {@code local-<id>}, or {@code local}
     * for a table created before Cassandra 2.1) in big sstables of a 3.x version ({@code m*}), which DSE 5.1 writes and
     * DSE 6 does not. Any other node is inspected as a DSE 6 node, whose report says what is missing.
     */
    @VisibleForTesting
    static boolean isDse51Node(NodeLayout layout)
    {
        Path nodes = layout.metadataDirectory.toPath().resolve("nodes");
        if (Files.exists(nodes.resolve("local")) || Files.exists(nodes.resolve("local.old")))
            return false;
        String installed;
        try
        {
            installed = layout.installedDseVersion();
        }
        catch (IOException | RuntimeException e)
        {
            installed = null;
        }
        // a DSE release before DSE 6 is inspected as DSE 5.1, whose inspection says which release it accepts
        if (installed != null)
            return majorOf(installed) < 6;
        for (File dataDirectory : layout.dataDirectories)
        {
            File system = new File(dataDirectory, SchemaConstants.SYSTEM_KEYSPACE_NAME);
            if (!system.isDirectory())
                continue;
            try
            {
                for (File table : system.listUnchecked(f -> f.isDirectory() &&
                                                            (DseTableReader.isDirectoryOf(f.name(), "local") ||
                                                             f.name().equals("local"))))
                {
                    File[] bigData = table.listUnchecked(f -> f.name().startsWith("m") &&
                                                              f.name().endsWith("-big-Data.db"));
                    if (bigData.length > 0)
                        return true;
                }
            }
            catch (RuntimeException e)
            {
                // a directory that cannot be listed tells nothing: the inspection reports it
            }
        }
        return false;
    }

    /** The major version of a DSE version such as {@code 5.1.51-db2fde3}; {@link Integer#MAX_VALUE} when none. */
    private static int majorOf(String dseVersion)
    {
        int dot = dseVersion.indexOf('.');
        try
        {
            return Integer.parseInt(dot < 0 ? dseVersion.trim() : dseVersion.substring(0, dot).trim());
        }
        catch (NumberFormatException e)
        {
            return Integer.MAX_VALUE;
        }
    }

    /** Why the options given do not go together; null when they do. */
    private static String misuse(Options options, CommandLine cmd)
    {
        if (cmd.hasOption("paxos-rollback"))
        {
            for (String option : PAXOS_ROLLBACK_EXCLUDED)
                if (cmd.hasOption(option))
                    return "--" + option + " does not apply to --paxos-rollback";
            return null;
        }
        if (cmd.hasOption("aggregate"))
            for (Option option : options.getOptions())
                if (!AGGREGATE_OPTIONS.contains(option.getLongOpt()) && cmd.hasOption(option.getLongOpt()))
                    return "--" + option.getLongOpt() + " does not apply to --aggregate";
        if (cmd.hasOption("rollback-check"))
            for (Option option : options.getOptions())
                if (!ROLLBACK_CHECK_OPTIONS.contains(option.getLongOpt()) && cmd.hasOption(option.getLongOpt()))
                    return "--" + option.getLongOpt() + " does not apply to --rollback-check";
        // read by the rollback check only
        if (cmd.hasOption("saved-caches-dir") && !cmd.hasOption("rollback-check"))
            return "--saved-caches-dir applies only to --rollback-check";
        for (String option : PAXOS_ROLLBACK_ONLY)
            if (cmd.hasOption(option) && !(cmd.hasOption("rollback-check") && ROLLBACK_CHECK_OPTIONS.contains(option)))
                return "--" + option + (option.equals("snapshot") ? " applies only to --paxos-rollback and " +
                                                                    "--rollback-check"
                                                                  : " applies only to --paxos-rollback");
        return null;
    }

    /** The Paxos rollback mode: the open Paxos rounds of a node to roll back to DSE, and the serial reads that complete them. */
    private static int paxosRollback(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        PaxosRollback.Options options = new PaxosRollback.Options();
        // a node rolled back to DSE 5.1 has neither nodes files nor trie sstables; a node rolled back to DSE 6 has its
        // nodes/local back (its rollback puts it back before this mode runs), which isDse51Node looks at first
        options.dse51 = isDse51Node(layout);
        options.dataDirectories.addAll(layout.dataDirectories);
        options.metadataDirectory = layout.metadataDirectory;
        options.defaultsAssumed.addAll(layout.defaultsAssumed);
        options.cassandraYamlUnreadable = layout.unreadable.get(NodeLayout.CASSANDRA_YAML);
        options.rackdcUnreadable = layout.unreadable.get(NodeLayout.RACKDC);
        String rackdcDataCenter = layout.rackdcProperties.getProperty("dc");
        options.rackdcDataCenter = rackdcDataCenter == null || rackdcDataCenter.trim().isEmpty() ? null : rackdcDataCenter.trim();
        options.snapshot = cmd.getOptionValue("snapshot");
        options.notRestored = cmd.hasOption("not-restored");
        if (options.notRestored && cmd.hasOption("paxos-dir"))
        {
            err.println("--not-restored and --paxos-dir contradict each other: --paxos-dir names where the restore moved HCD 2.0's sstables");
            return EXIT_ERROR;
        }
        if (cmd.hasOption("paxos-dir"))
        {
            for (String directory : cmd.getOptionValues("paxos-dir"))
            {
                if (!Files.isDirectory(Path.of(directory)))
                {
                    err.println("--paxos-dir needs a directory of system.paxos sstables: " + directory);
                    return EXIT_ERROR;
                }
                options.paxosDirectories.add(new File(directory));
            }
        }
        options.dataCenter = cmd.getOptionValue("dc");
        if (cmd.hasOption("serial-consistency"))
        {
            for (String value : cmd.getOptionValues("serial-consistency"))
            {
                int equals = value.indexOf('=');
                String keyspace = equals < 0 ? "" : value.substring(0, equals).trim();
                String level = equals < 0 ? "" : value.substring(equals + 1).trim().toUpperCase(Locale.ROOT);
                if (keyspace.isEmpty() || !(PaxosRollback.SERIAL.equals(level) || PaxosRollback.LOCAL_SERIAL.equals(level)))
                {
                    err.println("--serial-consistency needs <keyspace>=SERIAL or <keyspace>=LOCAL_SERIAL: " + value);
                    return EXIT_ERROR;
                }
                if (options.serialConsistencies.put(keyspace, level) != null)
                {
                    err.println("--serial-consistency names keyspace " + keyspace + " more than once");
                    return EXIT_ERROR;
                }
            }
        }
        options.hostname = hostname();
        options.softwareVersion = FBUtilities.getReleaseVersionString();
        options.generatedAt = FBUtilities.now().toString();

        PaxosRollbackReport report;
        try
        {
            report = new PaxosRollback(options).run();
        }
        catch (PaxosRollback.UsageException e)
        {
            err.println(e.getMessage());
            return EXIT_ERROR;
        }
        String serial = PaxosRollback.cql(report, PaxosRollback.SERIAL);
        String localSerial = PaxosRollback.cql(report, PaxosRollback.LOCAL_SERIAL);
        if (cmd.hasOption("cql"))
        {
            // both files of an earlier run are deleted first and both are written, so that one left by an earlier run is never
            // taken for this run's
            Path file = Path.of(cmd.getOptionValue("cql")).toAbsolutePath();
            Path localFile = PaxosRollback.localSerialFile(file);
            report.cqlFile = file.toString();
            report.cqlLocalSerialFile = localFile.toString();
            Files.deleteIfExists(file);
            Files.deleteIfExists(localFile);
            writeAtomically(file, serial.getBytes(StandardCharsets.UTF_8));
            writeAtomically(localFile, localSerial.getBytes(StandardCharsets.UTF_8));
        }
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")), JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
        PaxosRollback.print(report, serial, localSerial, out);
        return PaxosRollbackReport.NEEDS_ATTENTION.equals(report.result) ? EXIT_BLOCKED : EXIT_READY;
    }

    /**
     * The rollback check: whether a drained node of HCD 2.0 in {@code DSE_5_1} mode can go back to DSE 5.1.51 with
     * the files HCD 2.0 left ({@link Dse51RollbackInspection}).
     */
    private static int rollbackCheck(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        if (!isDse51Node(layout))
        {
            // a node of the DSE 6 upgrade is checked by the node inspection at its rollback
            err.println("--rollback-check applies to nodes rolled back to DSE 5.1 only, and this node is " +
                        "inspected as a DSE 6 node");
            return EXIT_ERROR;
        }
        String snapshot = cmd.getOptionValue("snapshot");
        String notATag = PaxosRollback.notASnapshotTag(snapshot);
        if (notATag != null)
        {
            err.println(notATag);
            return EXIT_ERROR;
        }
        Dse51RollbackInspection.Report report =
            new Dse51RollbackInspection(layout, snapshot).inspect(hostname(), FBUtilities.getReleaseVersionString(),
                                                                  FBUtilities.now().toString());
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        printRollbackCheck(report, out);
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")),
                            JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
        return report.blocked() ? EXIT_BLOCKED : EXIT_READY;
    }

    static void printRollbackCheck(Dse51RollbackInspection.Report report, PrintStream out)
    {
        out.println("DSE 5.1 rollback check of this node (" + NodeReport.TOOL + ' ' + report.softwareVersion + ')');
        out.println("Precondition, not verified by the tool: HCD 2.0 stopped after a successful drain (nodetool " +
                    "drain exited 0, DRAINED in system.log), system and system_schema not restored yet, DSE 5.1 not " +
                    "started.");
        out.println("Host: " + report.hostname);
        out.println();
        out.println("Result: " + report.result + " (" + report.count(Finding.Severity.BLOCKING) + " blocking, " +
                    report.count(Finding.Severity.WARNING) + " warnings, " + report.count(Finding.Severity.INFO) +
                    " notes)");
        printFindings(report.findings, out);
        out.println();
        out.println("Files the rollback removes before DSE 5.1 starts:");
        report.toRemove.forEach(file -> out.println("  - " + file));
        if (report.toRemove.isEmpty())
            out.println("  none");
        if (!report.mayRemove.isEmpty())
        {
            out.println("Files the rollback may remove (DSE 5.1 ignores them):");
            report.mayRemove.forEach(file -> out.println("  - " + file));
        }
        out.println("Kept by the rollback:");
        report.kept.forEach(file -> out.println("  - " + file));
        if (report.kept.isEmpty())
            out.println("  none");
    }

    private static int aggregate(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        Path directory = Path.of(cmd.getOptionValue("aggregate"));
        if (!Files.isDirectory(directory))
        {
            err.println("--aggregate needs a directory of JSON reports: " + directory);
            return EXIT_ERROR;
        }
        Path json = cmd.hasOption("json") ? Path.of(cmd.getOptionValue("json")) : null;
        if (json != null && Files.exists(json, LinkOption.NOFOLLOW_LINKS) && !isAggregateReport(json))
        {
            // a node report given by mistake would be lost
            err.println("--json names an existing file that is not an aggregate report of " + NodeReport.TOOL + ", which it would replace: " + json);
            return EXIT_ERROR;
        }
        ClusterAggregate.AggregateReport aggregate = ClusterAggregate.aggregate(directory);
        aggregate.softwareVersion = FBUtilities.getReleaseVersionString();
        aggregate.generatedAt = FBUtilities.now().toString();
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        printAggregate(aggregate, out);
        if (json != null)
            writeAtomically(json, JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(aggregate));
        return NodeReport.READY.equals(aggregate.result) ? EXIT_READY : EXIT_BLOCKED;
    }

    /** Whether {@code file} is a regular file (not a link) holding an aggregate report of this tool. */
    private static boolean isAggregateReport(Path file)
    {
        try
        {
            if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) || Files.size(file) > ClusterAggregate.MAX_REPORT_BYTES)
                return false;
            JsonNode tree = JsonUtils.JSON_OBJECT_MAPPER.readTree(Files.readAllBytes(file));
            return tree != null && NodeReport.TOOL.equals(tree.path("tool").textValue()) && NodeReport.AGGREGATE.equals(tree.path("kind").textValue());
        }
        catch (IOException | RuntimeException e)
        {
            return false;
        }
    }

    static void printNodeReport(NodeReport report, PrintStream out)
    {
        if (report.dse51 != null)
        {
            printDse51NodeReport(report, out);
            return;
        }
        NodeReport.Node node = report.node;
        out.println("DSE 6 preflight inspection for the upgrade to HCD 2.0 (" + NodeReport.TOOL + ' ' + report.softwareVersion + ')');
        out.println("Node: " + (node.broadcastAddress != null ? node.broadcastAddress : report.hostname) + " (host " + report.hostname + ", host id " + node.hostId +
                    ", data center " + node.dataCenter + ", rack " + node.rack + ", cluster " + node.clusterName + ')');
        out.println("DSE release: " + (report.upgradePath.dseRelease == null ? "unknown" : report.upgradePath.dseRelease));
        out.println("Peers in nodes/peers: " + peersSummary(report));
        out.println();
        out.println("Result: " + report.result + " (" + report.count(Finding.Severity.BLOCKING) + " blocking, " + report.count(Finding.Severity.WARNING) +
                    " warnings, " + report.count(Finding.Severity.INFO) + " notes" + resultNote(report) + ')');
        printFindings(report.findings, out);
        out.println();
        out.println("Upgrade path:");
        out.println("  storage_compatibility_mode to set: " + (report.upgradePath.storageCompatibilityMode == null
                                                                ? "none (release not supported)"
                                                                : report.upgradePath.storageCompatibilityMode));
        out.println("  Settings to carry into HCD 2.0:");
        report.upgradePath.settings.forEach((key, value) -> out.println("    " + key + ": " + value));
        out.println("  Upgrade steps for this node:");
        report.upgradePath.upgradeSteps.forEach(step -> out.println("    - " + step));
        if (!report.live.isEmpty())
        {
            out.println();
            out.println("Live state (nodetool):");
            report.live.forEach((command, result) -> out.println("  " + command + ": " + (result.error != null ? result.error : "exit code " + result.exitCode)));
        }
    }

    /** {@link #printNodeReport} of a DSE 5.1 node: its identity from {@code system.local}. */
    private static void printDse51NodeReport(NodeReport report, PrintStream out)
    {
        NodeReport.Node node = report.node;
        out.println("DSE 5.1 preflight inspection for the upgrade to HCD 2.0 (" + NodeReport.TOOL + ' ' +
                    report.softwareVersion + ')');
        out.println("Node: " + (node.broadcastAddress != null ? node.broadcastAddress : report.hostname) + " (host " +
                    report.hostname + ", host id " + node.hostId + ", data center " + node.dataCenter + ", rack " +
                    node.rack + ", cluster " + node.clusterName + ')');
        out.println("DSE release: " + (report.upgradePath.dseRelease == null ? "unknown"
                                                                            : report.upgradePath.dseRelease));
        out.println("Peers in system.peers: " + report.peers.size() +
                    (report.peers.stream().anyMatch(p -> p.upgraded) ? " (some already upgraded)" : ""));
        out.println();
        out.println("Result: " + report.result + " (" + report.count(Finding.Severity.BLOCKING) + " blocking, " +
                    report.count(Finding.Severity.WARNING) + " warnings, " + report.count(Finding.Severity.INFO) +
                    " notes" + resultNote(report) + ')');
        printFindings(report.findings, out);
        out.println();
        out.println("Upgrade path:");
        out.println("  Settings to carry into HCD 2.0:");
        report.upgradePath.settings.forEach((key, value) -> out.println("    " + key + ": " + value));
        out.println("  Upgrade steps for this node:");
        report.upgradePath.upgradeSteps.forEach(step -> out.println("    - " + step));
        if (!report.live.isEmpty())
        {
            out.println();
            out.println("Live state (nodetool):");
            report.live.forEach((command, result) -> {
                String outcome = result.error != null ? result.error : "exit code " + result.exitCode;
                out.println("  " + command + ": " + outcome);
            });
        }
    }

    /**
     * The peers of the summary: none when nodes/peers is missing ({@code NO_PEERS_FILE}), not used when it cannot be read
     * or trusted (its {@code UNREADABLE_INPUT}), otherwise how many it records.
     */
    private static String peersSummary(NodeReport report)
    {
        if (report.findings.stream().anyMatch(f -> "NO_PEERS_FILE".equals(f.code)))
            return "none (no nodes/peers file, see NO_PEERS_FILE)";
        if (report.findings.stream().anyMatch(f -> "UNREADABLE_INPUT".equals(f.code) && f.message.startsWith(NodeInspector.cannotRead("nodes/peers"))))
            return "not used (see UNREADABLE_INPUT)";
        return report.peers.size() + (report.peers.stream().anyMatch(p -> p.upgraded) ? " (some already upgraded)" : "");
    }

    static void printAggregate(ClusterAggregate.AggregateReport aggregate, PrintStream out)
    {
        out.println(aggregate.source + " preflight inspection, cluster aggregate (" + NodeReport.TOOL + ' ' +
                    aggregate.softwareVersion + ')');
        out.println("Reports read: " + aggregate.reportsRead + dataCenterCounts(aggregate));
        // the node lines grouped by data center, in the order of the report within each
        for (String dataCenter : aggregate.dataCenters.keySet())
        {
            out.println("  Data center " + dataCenter + ':');
            for (Map<String, Object> node : aggregate.nodes)
                if (dataCenter.equals(node.get("data_center")))
                    out.println("    " + node.get("node") + " (" + node.get("file") + "), rack " + node.get("rack") + ": " + node.get("result") + ", " +
                                node.get("blocking") + " blocking, " + node.get("warnings") + " warnings");
        }
        out.println();
        out.println("Result: " + aggregate.result);
        printFindings(aggregate.findings, out);
        if (!aggregate.warningsByCode.isEmpty())
        {
            out.println();
            out.println("Warnings of the node reports, by code:");
            aggregate.warningsByCode.forEach((code, nodes) -> out.println("  " + code + ": " + NodeInspector.list(nodes)));
        }
    }

    /**
     * {@code , in 2 data centers}, with {@code , 1 with no data center recorded} when some reports have none, or
     * {@code , none with a data center recorded}; nothing without reports. For the line of the reports read.
     */
    private static String dataCenterCounts(ClusterAggregate.AggregateReport aggregate)
    {
        StringBuilder counts = new StringBuilder();
        long known = aggregate.dataCenters.keySet().stream().filter(dc -> !ClusterAggregate.UNKNOWN.equals(dc)).count();
        if (known > 0)
            counts.append(", in ").append(known).append(known == 1 ? " data center" : " data centers");
        Map<String, List<String>> unknown = aggregate.dataCenters.get(ClusterAggregate.UNKNOWN);
        if (unknown != null && known == 0)
            counts.append(", none with a data center recorded");
        else if (unknown != null)
            counts.append(", ").append(unknown.values().stream().mapToInt(List::size).sum()).append(" with no data center recorded");
        return counts.toString();
    }

    private static void printFindings(List<Finding> findings, PrintStream out)
    {
        for (Finding.Severity severity : Finding.Severity.values())
        {
            boolean header = false;
            for (Finding finding : findings)
            {
                if (finding.severity != severity)
                    continue;
                if (!header)
                {
                    out.println();
                    out.println(severity == Finding.Severity.BLOCKING ? "Blocking findings:" : severity == Finding.Severity.WARNING ? "Warnings:" : "Notes:");
                    header = true;
                }
                out.println("  [" + finding.code + "] " + finding.message);
                if (finding.remedy != null)
                    out.println("      What to do: " + finding.remedy);
            }
        }
    }

    /**
     * Writes a report to a new temporary file next to {@code target}, then renames it, so that a report is never left half
     * written. The temporary file is created with a name of its own, readable by its owner only, so that no existing file,
     * or link, of that directory is written through.
     */
    private static void writeAtomically(Path target, byte[] content) throws IOException
    {
        Path absolute = target.toAbsolutePath();
        Path temporary = Files.createTempFile(absolute.getParent(), absolute.getFileName() + ".", ".tmp");
        try
        {
            Files.write(temporary, content);
            Files.move(temporary, absolute, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
        catch (IOException | RuntimeException e)
        {
            try
            {
                Files.deleteIfExists(temporary);
            }
            catch (IOException | RuntimeException cleanup)
            {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    private static Path path(CommandLine cmd, String option)
    {
        return cmd.hasOption(option) ? Path.of(cmd.getOptionValue(option)) : null;
    }

    /** The host name, from the kernel where Linux tells it (no name lookup), else from the local address. */
    @VisibleForTesting
    static String hostname()
    {
        try
        {
            Path kernel = Path.of("/proc/sys/kernel/hostname");
            if (Files.isReadable(kernel))
                return new String(Files.readAllBytes(kernel), StandardCharsets.UTF_8).trim();
            return InetAddress.getLocalHost().getHostName();
        }
        catch (IOException e)
        {
            return "unknown";
        }
    }

    static Options options()
    {
        Options options = new Options();
        options.addOption(Option.builder().longOpt("dse-home").hasArg().argName("dir")
                                .desc("the DSE installation directory (ds_version.txt); default DSE_HOME, else /opt/dse, else /usr/share/dse").build());
        options.addOption(Option.builder().longOpt("conf-dir").hasArg().argName("dir")
                                .desc("DSE's Cassandra configuration directory; default /etc/dse/cassandra, else <dse home>/resources/cassandra/conf").build());
        options.addOption(Option.builder().longOpt("cassandra-yaml").hasArg().argName("file").desc("DSE's cassandra.yaml; default <conf dir>/cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("dse-yaml").hasArg().argName("file")
                                .desc("DSE's dse.yaml; default /etc/dse/dse.yaml, else <dse home>/resources/dse/conf/dse.yaml").build());
        options.addOption(Option.builder().longOpt("rackdc").hasArg().argName("file")
                                .desc("DSE's cassandra-rackdc.properties; default next to cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("jvm-options").hasArg().argName("file")
                                .desc("DSE 5.1's jvm.options, read on a DSE 5.1 node only; default next to " +
                                      "cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("data-dir").hasArg().argName("dir")
                                .desc("a data directory, instead of data_file_directories of cassandra.yaml (repeat for each)").build());
        options.addOption(Option.builder().longOpt("metadata-dir").hasArg().argName("dir").desc("instead of metadata_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("commitlog-dir").hasArg().argName("dir").desc("instead of commitlog_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("hints-dir").hasArg().argName("dir").desc("instead of hints_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("saved-caches-dir").hasArg().argName("dir")
                                .desc("with --rollback-check: instead of saved_caches_directory of cassandra.yaml")
                                .build());
        options.addOption(Option.builder().longOpt("nodetool").hasArg().argName("path")
                                .desc("DSE's nodetool, to collect the live state of the running node (read-only commands)").build());
        options.addOption(Option.builder().longOpt("nodetool-arg").hasArg().argName("arg")
                                .desc("an argument passed to every nodetool command before it, written --nodetool-arg=<arg> when it starts with a dash, " +
                                      "such as --nodetool-arg=-h --nodetool-arg=10.0.0.1 (repeat for each); give a password with -pwf <file>, never " +
                                      "with -pw, which the process list shows").build());
        options.addOption(Option.builder().longOpt("nodetool-java-home").hasArg().argName("dir")
                                .desc("the Java installation DSE's nodetool runs on (its JAVA_HOME, first in its " +
                                      "PATH); default the Java of this tool (its JAVA_HOME, else java on PATH); " +
                                      "the nodetool of DSE 5.1 runs on Java 8 only")
                                .build());
        options.addOption(Option.builder().longOpt("nodetool-timeout").hasArg().argName("seconds")
                                .desc("the time limit of each nodetool command; default " + DEFAULT_NODETOOL_TIMEOUT_SECONDS).build());
        options.addOption(Option.builder().longOpt("json").hasArg().argName("file").desc("also write the report as JSON to this file").build());
        options.addOption(Option.builder().longOpt("aggregate").hasArg().argName("directory")
                                .desc("check the JSON reports (*.json) of the nodes of a cluster in this directory, instead of inspecting this node").build());
        options.addOption(Option.builder().longOpt("paxos-rollback")
                                .desc("instead of inspecting a DSE node: on a node to roll back to DSE, with HCD 2.0 stopped after its drain and DSE not started, " +
                                      "list the partitions with an open Paxos round in system.paxos of HCD 2.0 and of the pre-hcd snapshot, and write the serial " +
                                      "reads that complete them").build());
        options.addOption(Option.builder().longOpt("snapshot").hasArg().argName("tag")
                                .desc("with --paxos-rollback or --rollback-check: the snapshot the rollback " +
                                      "restores; default the only pre-hcd-* snapshot of the node").build());
        options.addOption(Option.builder().longOpt("paxos-dir").hasArg().argName("dir")
                                .desc("with --paxos-rollback: one more directory of system.paxos sstables to read, laid out as <...>/system/paxos-<id>; " +
                                      "required after the restore of system, with the directories HCD 2.0's sstables were moved to (repeat for each). " +
                                      "Only the directory given is read, not its subdirectories: one that holds no system.paxos sstable, such as " +
                                      "<quarantine> or <quarantine>/system, is a problem of the report").build());
        options.addOption(Option.builder().longOpt("not-restored")
                                .desc("with --paxos-rollback: state that system has not been restored from the snapshot yet, when the system.paxos " +
                                      "sstables of the data directories are all in the snapshot (HCD 2.0 wrote none on this node, and dropped none or only " +
                                      "fully expired ones); no effect when they hold an sstable the snapshot lacks; refused with --paxos-dir").build());
        options.addOption(Option.builder().longOpt("dc").hasArg().argName("name")
                                .desc("with --paxos-rollback: this node's data center; default from nodes/local " +
                                      "(DSE 6) or from system.local of the snapshot (DSE 5.1), else " +
                                      "cassandra-rackdc.properties").build());
        options.addOption(Option.builder().longOpt("serial-consistency").hasArg().argName("keyspace=level")
                                .desc("with --paxos-rollback: the serial consistency (SERIAL or LOCAL_SERIAL) the tables of a keyspace are written at, " +
                                      "needed where the two are different quorums (a keyspace with replicas outside this node's data center); keyspace * " +
                                      "for every keyspace not named (repeat for each keyspace)").build());
        options.addOption(Option.builder().longOpt("cql").hasArg().argName("file")
                                .desc("with --paxos-rollback: write the SERIAL reads to this file and the LOCAL_SERIAL reads to <file>-local-serial.cql " +
                                      "(<file> without its .cql), for cqlsh -f").build());
        options.addOption(Option.builder().longOpt("rollback-check")
                                .desc("instead of inspecting a DSE node: on a node to roll back to DSE 5.1, with " +
                                      "HCD 2.0 stopped after its drain, system and system_schema not restored yet " +
                                      "and DSE 5.1 not started, check that DSE 5.1 can start on the files HCD 2.0 " +
                                      "left, and list those the rollback removes and keeps; the directories are " +
                                      "taken from DSE's cassandra.yaml, so pass --commitlog-dir, --hints-dir, " +
                                      "--metadata-dir and --saved-caches-dir where HCD 2.0's cassandra.yaml sets " +
                                      "others").build());
        options.addOption(Option.builder("h").longOpt("help").desc("print this help").build());
        return options;
    }

    private static void printUsage(Options options, PrintStream stream)
    {
        PrintWriter writer = new PrintWriter(new OutputStreamWriter(stream, StandardCharsets.UTF_8));
        new HelpFormatter().printHelp(writer, 120, USAGE,
                                      "\nInspects a DSE 6.8/6.9 or DSE 5.1.51 node, read-only, before its upgrade " +
                                      "to HCD 2.0. " +
                                      "With --aggregate, checks the JSON reports of the nodes of a cluster together. " +
                                      "With --paxos-rollback, lists the open Paxos rounds of a node to roll back to " +
                                      "DSE and writes their serial reads. " +
                                      "With --rollback-check, checks a node of HCD 2.0 to roll back to DSE 5.1.\n\n",
                                      options, 2, 2,
                                      "\nExit codes: 0 ready (warnings allowed), " +
                                      "1 blocking findings or cluster not ready, " +
                                      "2 usage or inspection error, 3 incomplete (no blocking finding, " +
                                      "the live state of --nodetool not read completely). " +
                                      "With --paxos-rollback: 0 no open round, or every one covered by the reads listed (or needing none), 1 open rounds that " +
                                      "cannot be protected or need a decision, or problems (see the report), 2 usage " +
                                      "or inspection error. " +
                                      "With --rollback-check: 0 the node can go back to DSE 5.1 (warnings allowed), " +
                                      "1 blocking findings, 2 usage or inspection error.");
        writer.flush();
    }
}
