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

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.Writer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import com.google.common.annotations.VisibleForTesting;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.format.big.BigSSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.logging.LoggingSupportFactory;

/**
 * {@code dsepreflight}: the preflight inspection of a DataStax Enterprise 6.8/6.9 or 5.1.51 node before its in-place
 * upgrade to HCD 2.0. Run on every DSE node, DSE running or stopped, from the unpacked HCD 2.0 tarball; it reads the
 * node's files and never writes to them. It reports whether the node can be upgraded, and exits with
 * {@value #EXIT_BLOCKED} when it finds a feature that forbids the upgrade. Other modes: the aggregate of the reports,
 * the Paxos rollback, the rollback check of a node going back to DSE 5.1 ({@link Dse51RollbackInspection}), and the
 * copy of the truncation records of a node going back to DSE 6 ({@link TruncationRecordsRepair}), the only mode that
 * writes to a node file: DSE's {@code nodes/local}.
 * <p>
 * Exit codes: {@value #EXIT_READY} ready (warnings allowed), {@value #EXIT_BLOCKED} blocking findings or a cluster not
 * ready, {@value #EXIT_ERROR} wrong usage or an error that stopped the inspection.
 */
public final class DsePreflight
{
    public static final int EXIT_READY = 0;
    public static final int EXIT_BLOCKED = 1;
    public static final int EXIT_ERROR = 2;

    static final String USAGE = "dsepreflight [options]   inspect this DSE 6 or DSE 5.1 node\n" +
                                "       dsepreflight --aggregate <directory> [--json <file>]   " +
                                "check the reports of a cluster\n" +
                                "       dsepreflight --paxos-rollback [options]   " +
                                "list the open Paxos rounds and lost commits of a node to roll back to DSE\n" +
                                "       dsepreflight --rollback-check [options]   " +
                                "check a node to roll back to DSE 5.1 (--in-place: without the restore)\n" +
                                "       dsepreflight --truncation-records [options]   " +
                                "copy the truncation records of a node to roll back to DSE 6";
    /** The options of the Paxos rollback mode only. */
    static final List<String> PAXOS_ROLLBACK_ONLY = List.of("snapshot", "dc", "serial-consistency", "cql");
    /** The options the Paxos rollback mode does not take. */
    static final List<String> PAXOS_ROLLBACK_EXCLUDED = List.of("aggregate", "commitlog-dir", "hints-dir", "in-place",
                                                                "jvm-options", "rollback-check", "saved-caches-dir",
                                                                "truncation-records");
    /** The options the aggregate mode takes; it refuses every other, so that none is silently ignored. */
    static final Set<String> AGGREGATE_OPTIONS = Set.of("aggregate", "json");
    /** The options the rollback check takes; it refuses every other, so that none is silently ignored. */
    static final Set<String> ROLLBACK_CHECK_OPTIONS = Set.of("rollback-check", "dse-home", "conf-dir", "cassandra-yaml",
                                                             "data-dir", "metadata-dir", "commitlog-dir", "hints-dir",
                                                             "saved-caches-dir", "snapshot", "in-place", "json");
    /** The options the copy of the truncation records takes; it refuses every other. */
    static final Set<String> TRUNCATION_RECORDS_OPTIONS = Set.of("truncation-records", "dse-home", "conf-dir",
                                                                 "cassandra-yaml", "dse-yaml", "data-dir",
                                                                 "metadata-dir", "commitlog-dir");

    private DsePreflight()
    {
    }

    public static void main(String[] args)
    {
        quietLibraryWarnings();
        int exitCode = run(args, System.out, System.err);
        System.exit(exitCode);
    }

    /** Library warnings on what the findings report: transaction logs, DSE histograms, big sstables read offline. */
    private static void quietLibraryWarnings()
    {
        quiet(StatsMetadata.class.getName(), "ERROR");
        quiet("org.apache.cassandra.db.lifecycle", "OFF");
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
            // as a client: the configuration of the HCD 2.0 installation the tool runs from is neither read nor
            // needed, and none of its directories is created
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
            if (cmd.hasOption("truncation-records"))
                return truncationRecords(cmd, out, err);
            return inspect(cmd, out, err);
        }
        catch (OutOfMemoryError e)
        {
            err.println("the tool ran out of memory (" + Runtime.getRuntime().maxMemory() / (1024 * 1024) +
                        " MiB of heap): run it again with a larger MAX_HEAP_SIZE, such as MAX_HEAP_SIZE=4G");
            return EXIT_ERROR;
        }
        catch (Throwable e)
        {
            // an error too, so that the exit code is never that of blocking findings
            err.println((cmd.hasOption("paxos-rollback") ? "the listing of the open Paxos rounds failed: "
                         : cmd.hasOption("aggregate") ? "the aggregate failed: "
                         : cmd.hasOption("rollback-check") ? "the rollback check failed: "
                         : cmd.hasOption("truncation-records") ? "the truncation records were not copied: "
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
        return new NodeLayout(layoutOptions);
    }

    private static int inspect(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        boolean dse51 = isDse51Node(layout);
        if (!dse51 && cmd.hasOption("jvm-options"))
        {
            err.println("--jvm-options applies to DSE 5.1 nodes only, and this node is inspected as a DSE 6 node");
            return EXIT_ERROR;
        }
        NodeReport report = new NodeInspector(layout, dse51).inspect(hostname());
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        printNodeReport(report, out);
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")),
                            JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
        return exitCode(report);
    }

    /** The exit code of a node report: {@link #EXIT_READY} for a ready node, else {@link #EXIT_BLOCKED}. */
    static int exitCode(NodeReport report)
    {
        return NodeReport.READY.equals(report.result) ? EXIT_READY : EXIT_BLOCKED;
    }

    /**
     * No {@code nodes/local} (or {@code local.old}), and {@code ds_version.txt} before DSE 6 or, without one, a
     * {@code system.local} in big {@code m*} sstables and in no trie one; any other node is inspected as DSE 6.
     */
    static boolean isDse51Node(NodeLayout layout)
    {
        Path nodes = layout.metadataDirectory.toPath().resolve("nodes");
        if (Files.exists(nodes.resolve("local")) || Files.exists(nodes.resolve("local.old")))
            return false;
        try
        {
            String installed = layout.installedDseVersion();
            if (installed != null)
                return installed.trim().matches("[0-5]\\..*");
        }
        catch (IOException | RuntimeException e)
        {
            // decided by the sstables
        }
        boolean big = false;
        for (File dataDirectory : layout.dataDirectories)
        {
            File system = new File(dataDirectory, "system");
            File[] tables = system.tryList(f -> DseTableReader.isDirectoryOf(f.name(), "local") ||
                                                f.name().equals("local"));
            for (File table : tables == null ? new File[0] : tables)
            {
                // a trie sstable: DSE 6 wrote this system.local, beside big ones left by its own upgrade
                File[] trie = table.tryList(f -> f.name().endsWith("-bti-Data.db"));
                if (trie != null && trie.length > 0)
                    return false;
                File[] bigData = table.tryList(f -> f.name().startsWith("m") && f.name().endsWith("-big-Data.db"));
                big |= bigData != null && bigData.length > 0;
            }
        }
        return big;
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
        {
            for (Option option : options.getOptions())
                if (!ROLLBACK_CHECK_OPTIONS.contains(option.getLongOpt()) && cmd.hasOption(option.getLongOpt()))
                    return "--" + option.getLongOpt() + " does not apply to --rollback-check";
            if (cmd.hasOption("in-place") && cmd.hasOption("snapshot"))
                return "--snapshot does not apply to --rollback-check --in-place";
            return null;
        }
        if (cmd.hasOption("truncation-records"))
        {
            for (Option option : options.getOptions())
                if (!TRUNCATION_RECORDS_OPTIONS.contains(option.getLongOpt()) && cmd.hasOption(option.getLongOpt()))
                    return "--" + option.getLongOpt() + " does not apply to --truncation-records";
            return null;
        }
        for (String option : List.of("saved-caches-dir", "in-place"))
            if (cmd.hasOption(option))
                return "--" + option + " applies only to --rollback-check";
        for (String option : PAXOS_ROLLBACK_ONLY)
            if (cmd.hasOption(option))
                return "--" + option + " applies only to --paxos-rollback" +
                       (option.equals("snapshot") ? " and --rollback-check" : "");
        return null;
    }

    /** The Paxos rollback mode: the open Paxos rounds of a node to roll back to DSE, and their serial reads. */
    private static int paxosRollback(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        PaxosRollback.Options options = new PaxosRollback.Options();
        // a DSE 6 node keeps its nodes/local, which isDse51Node looks at first
        options.dse51 = isDse51Node(layout);
        options.dataDirectories.addAll(layout.dataDirectories);
        options.metadataDirectory = layout.metadataDirectory;
        options.defaultsAssumed.addAll(layout.defaultsAssumed);
        options.cassandraYamlUnreadable = layout.unreadable.get(NodeLayout.CASSANDRA_YAML);
        options.rackdcUnreadable = layout.unreadable.get(NodeLayout.RACKDC);
        String rackdcDataCenter = layout.rackdcProperties.getProperty("dc");
        options.rackdcDataCenter = rackdcDataCenter == null || rackdcDataCenter.trim().isEmpty()
                                   ? null : rackdcDataCenter.trim();
        options.snapshot = cmd.getOptionValue("snapshot");
        options.dataCenter = cmd.getOptionValue("dc");
        if (cmd.hasOption("serial-consistency"))
        {
            for (String value : cmd.getOptionValues("serial-consistency"))
            {
                int equals = value.indexOf('=');
                String keyspace = equals < 0 ? "" : value.substring(0, equals).trim();
                String level = equals < 0 ? "" : value.substring(equals + 1).trim().toUpperCase(Locale.ROOT);
                boolean serial = PaxosRollback.SERIAL.equals(level) || PaxosRollback.LOCAL_SERIAL.equals(level);
                if (keyspace.isEmpty() || !serial)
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
        if (cmd.hasOption("cql"))
        {
            // the files of an earlier run go first, so that none is taken for this run's
            Path file = Path.of(cmd.getOptionValue("cql")).toAbsolutePath();
            Path localFile = PaxosRollback.localSerialFile(file);
            Path afterStartFile = PaxosRollback.afterStartFile(file);
            report.cqlFile = file.toString();
            report.cqlLocalSerialFile = localFile.toString();
            report.cqlAfterStartFile = afterStartFile.toString();
            Files.deleteIfExists(file);
            Files.deleteIfExists(localFile);
            Files.deleteIfExists(afterStartFile);
            // written from the report a statement at a time: a large report is not copied into a string
            writeTextAtomically(file, w -> PaxosRollback.writeCql(report, PaxosRollback.SERIAL, w));
            writeTextAtomically(localFile, w -> PaxosRollback.writeCql(report, PaxosRollback.LOCAL_SERIAL, w));
            writeTextAtomically(afterStartFile, w -> PaxosRollback.writeCqlAfterStart(report, w));
        }
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")),
                            json -> JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValue(json, report));
        PaxosRollback.print(report, out);
        return PaxosRollbackReport.NEEDS_ATTENTION.equals(report.result) ? EXIT_BLOCKED : EXIT_READY;
    }

    /**
     * The rollback check: whether a drained node of HCD 2.0 in {@code DSE_5_1} mode can go back to DSE 5.1, with the
     * restore of the snapshot or, with {@code --in-place}, without it.
     */
    private static int rollbackCheck(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        if (!isDse51Node(layout))
        {
            err.println("--rollback-check applies to nodes rolled back to DSE 5.1 only, and this node is inspected " +
                        "as a DSE 6 node");
            return EXIT_ERROR;
        }
        String snapshot = cmd.getOptionValue("snapshot");
        String notATag = PaxosRollback.notASnapshotTag(snapshot);
        if (notATag != null)
        {
            err.println(notATag);
            return EXIT_ERROR;
        }
        Path savedCaches = path(cmd, "saved-caches-dir");
        boolean inPlace = cmd.hasOption("in-place");
        NodeReport report = new Dse51RollbackInspection(layout, inPlace, snapshot,
                                                        savedCaches == null ? null : new File(savedCaches))
                            .inspect(hostname());
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        out.println("DSE 5.1 rollback check of this node" + (inPlace ? ", in place" : "") + " (" + NodeReport.TOOL +
                    ' ' + report.softwareVersion + ')');
        out.println("Host: " + report.hostname);
        out.println();
        out.println("Result: " + report.result + " (" + report.count(Finding.Severity.BLOCKING) + " blocking, " +
                    report.count(Finding.Severity.WARNING) + " warnings, " + report.count(Finding.Severity.INFO) +
                    " notes)");
        printFindings(report.findings, out);
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")),
                            JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(report));
        return exitCode(report);
    }

    /** The copy of the truncation records of {@code system.local} into DSE's {@code nodes/local}, node stopped. */
    private static int truncationRecords(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        NodeLayout layout = layout(cmd);
        if (isDse51Node(layout))
        {
            err.println("--truncation-records applies to nodes rolled back to DSE 6 only, and this node is " +
                        "inspected as a DSE 5.1 node");
            return EXIT_ERROR;
        }
        // the node writes nodes/local and local.txn too: a copy made while it runs can be lost
        InetSocketAddress running = TruncationRecordsRepair.running(layout.cassandraConf);
        if (running != null)
        {
            err.println("the truncation records were not copied: " + running + " accepts connections, so HCD 2.0 or " +
                        "DSE runs on this node: stop it first");
            return EXIT_ERROR;
        }
        try
        {
            TruncationRecordsRepair.repair(layout.dataDirectories, layout.metadataDirectory, out);
        }
        catch (TruncationRecordsRepair.Refusal e)
        {
            err.println("the truncation records were not copied: " + e.getMessage());
            return EXIT_ERROR;
        }
        catch (IOException | RuntimeException | FSError e)
        {
            err.println("the truncation records were not copied: " + NodeInspector.rootCause(e));
            return EXIT_ERROR;
        }
        int segments = TruncationRecordsRepair.hcdSegments(layout.commitLogDirectory);
        if (segments > 0)
            out.println("Note: " + layout.commitLogDirectory + " holds " + segments + " commit log segment(s) of " +
                        "HCD 2.0, which this copy does not read: a TRUNCATE HCD 2.0 had not acknowledged when it " +
                        "stopped may be only there; run such a TRUNCATE again on DSE after the rollback");
        return EXIT_READY;
    }

    private static int aggregate(CommandLine cmd, PrintStream out, PrintStream err) throws IOException
    {
        Path directory = Path.of(cmd.getOptionValue("aggregate"));
        if (!Files.isDirectory(directory))
        {
            err.println("--aggregate needs a directory of JSON reports: " + directory);
            return EXIT_ERROR;
        }
        ClusterAggregate.AggregateReport aggregate = ClusterAggregate.aggregate(directory);
        aggregate.softwareVersion = FBUtilities.getReleaseVersionString();
        aggregate.generatedAt = FBUtilities.now().toString();
        // printed first, so that a report that cannot be written as JSON still leaves the findings with the operator
        printAggregate(aggregate, out);
        if (cmd.hasOption("json"))
            writeAtomically(Path.of(cmd.getOptionValue("json")),
                            JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValueAsBytes(aggregate));
        return NodeReport.READY.equals(aggregate.result) ? EXIT_READY : EXIT_BLOCKED;
    }

    static void printAggregate(ClusterAggregate.AggregateReport aggregate, PrintStream out)
    {
        out.println("DSE preflight inspection, cluster aggregate (" + NodeReport.TOOL + ' ' +
                    aggregate.softwareVersion + ')');
        out.println("Reports read: " + aggregate.reportsRead);
        for (Map<String, Object> node : aggregate.nodes)
            out.println("  " + node.get("node") + " (" + node.get("file") + "): " + node.get("result") + ", " +
                        node.get("blocking") + " blocking, " + node.get("warnings") + " warnings");
        out.println();
        out.println("Result: " + aggregate.result);
        printFindings(aggregate.findings, out);
        if (!aggregate.warningsByCode.isEmpty())
        {
            out.println();
            out.println("Warnings of the node reports, by code:");
            for (Map.Entry<String, List<String>> entry : aggregate.warningsByCode.entrySet())
                out.println("  " + entry.getKey() + ": " + NodeInspector.list(entry.getValue()));
        }
    }

    static void printNodeReport(NodeReport report, PrintStream out)
    {
        NodeReport.Node node = report.node;
        out.println(report.source + " preflight inspection for the upgrade to HCD 2.0 (" + NodeReport.TOOL + ' ' +
                    report.softwareVersion + ')');
        out.println("Node: " + (node.broadcastAddress != null ? node.broadcastAddress : report.hostname) +
                    " (host " + report.hostname + ", host id " + node.hostId + ", data center " + node.dataCenter +
                    ", rack " + node.rack + ", cluster " + node.clusterName + ')');
        String installation = node.installedDseVersion == null ? "" : ", installation " + node.installedDseVersion;
        String dse = node.dseVersion == null ? "" : "DSE " + node.dseVersion + ' ';
        String release = node.releaseVersion == null ? "unknown"
                                                     : dse + "(release " + node.releaseVersion + installation + ')';
        out.println("DSE release: " + release);
        boolean dse51 = NodeReport.DSE_51.equals(report.source);
        out.println("Peers in " + (dse51 ? "system.peers: " : "nodes/peers: ") + peersSummary(report, dse51));
        out.println();
        out.println("Result: " + report.result + " (" + report.count(Finding.Severity.BLOCKING) + " blocking, " +
                    report.count(Finding.Severity.WARNING) + " warnings, " + report.count(Finding.Severity.INFO) +
                    " notes)");
        printFindings(report.findings, out);
        out.println();
        out.println("storage_compatibility_mode to set: " + (report.storageCompatibilityMode == null
                                                              ? "none (release not supported)"
                                                              : report.storageCompatibilityMode));
    }

    /** The peers line of the summary: by NO_PEERS_FILE or the UNREADABLE_INPUT of the peers, else the count. */
    private static String peersSummary(NodeReport report, boolean dse51)
    {
        String peersUnreadable = NodeInspector.cannotRead(dse51 ? "system.peers" : "nodes/peers");
        for (Finding finding : report.findings)
        {
            if ("NO_PEERS_FILE".equals(finding.code))
                return "none (no nodes/peers file, see NO_PEERS_FILE)";
            if ("UNREADABLE_INPUT".equals(finding.code) && finding.message.startsWith(peersUnreadable))
                return "not used (see UNREADABLE_INPUT)";
        }
        boolean upgraded = false;
        for (NodeReport.Peer peer : report.peers)
            upgraded |= peer.upgraded;
        return report.peers.size() + (upgraded ? " (some already upgraded)" : "");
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
                    out.println(severity == Finding.Severity.BLOCKING ? "Blocking findings:"
                                : severity == Finding.Severity.WARNING ? "Warnings:" : "Notes:");
                    header = true;
                }
                out.println("  [" + finding.code + "] " + finding.message);
            }
        }
    }

    /** Writes to a new owner-only temporary file, then renames it: never half written, never through a link. */
    private static void writeAtomically(Path target, byte[] content) throws IOException
    {
        writeAtomically(target, out -> out.write(content));
    }

    /** Writes the text of {@code content} to a file, as {@link #writeAtomically(Path, Content)} does. */
    private static void writeTextAtomically(Path target, Consumer<Writer> content) throws IOException
    {
        writeAtomically(target, out -> {
            Writer writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8));
            content.accept(writer);
            writer.flush();
        });
    }

    /** What {@link #writeAtomically(Path, Content)} writes. */
    private interface Content
    {
        void writeTo(OutputStream out) throws IOException;
    }

    /** Writes a file whole or not at all: to a temporary file of the same directory, then moved in place. */
    private static void writeAtomically(Path target, Content content) throws IOException
    {
        Path absolute = target.toAbsolutePath();
        Path temporary = Files.createTempFile(absolute.getParent(), absolute.getFileName() + ".", ".tmp");
        try
        {
            try (OutputStream out = Files.newOutputStream(temporary))
            {
                content.writeTo(out);
            }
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
                                .desc("the DSE installation directory (ds_version.txt); default DSE_HOME, else " +
                                      "/opt/dse, else /usr/share/dse").build());
        options.addOption(Option.builder().longOpt("conf-dir").hasArg().argName("dir")
                                .desc("DSE's Cassandra configuration directory; default /etc/dse/cassandra, else " +
                                      "<dse home>/resources/cassandra/conf").build());
        options.addOption(Option.builder().longOpt("cassandra-yaml").hasArg().argName("file")
                                .desc("DSE's cassandra.yaml; default <conf dir>/cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("dse-yaml").hasArg().argName("file")
                                .desc("DSE's dse.yaml; default /etc/dse/dse.yaml, else " +
                                      "<dse home>/resources/dse/conf/dse.yaml").build());
        options.addOption(Option.builder().longOpt("rackdc").hasArg().argName("file")
                                .desc("DSE's cassandra-rackdc.properties; default next to cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("jvm-options").hasArg().argName("file")
                                .desc("DSE 5.1's jvm.options, on a DSE 5.1 node only; default next to cassandra.yaml")
                                .build());
        options.addOption(Option.builder().longOpt("data-dir").hasArg().argName("dir")
                                .desc("a data directory, instead of data_file_directories of cassandra.yaml (repeat " +
                                      "for each)").build());
        options.addOption(Option.builder().longOpt("metadata-dir").hasArg().argName("dir")
                                .desc("instead of metadata_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("commitlog-dir").hasArg().argName("dir")
                                .desc("instead of commitlog_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("hints-dir").hasArg().argName("dir")
                                .desc("instead of hints_directory of cassandra.yaml").build());
        options.addOption(Option.builder().longOpt("saved-caches-dir").hasArg().argName("dir")
                                .desc("with --rollback-check: instead of saved_caches_directory of cassandra.yaml")
                                .build());
        options.addOption(Option.builder().longOpt("json").hasArg().argName("file")
                                .desc("also write the report as JSON to this file").build());
        options.addOption(Option.builder().longOpt("aggregate").hasArg().argName("directory")
                                .desc("check the JSON reports (*.json) of the nodes of a cluster in this directory, " +
                                      "instead of inspecting this node").build());
        options.addOption(Option.builder().longOpt("paxos-rollback")
                                .desc("instead of inspecting a DSE node: on a node to roll back to DSE, after the " +
                                      "drain of HCD 2.0 and before the restore of system, list the partitions with " +
                                      "an open Paxos round, and those with a commit of HCD 2.0 the snapshot does not " +
                                      "hold, and write the serial reads that protect them").build());
        options.addOption(Option.builder().longOpt("snapshot").hasArg().argName("tag")
                                .desc("with --paxos-rollback or --rollback-check (not with --in-place): the " +
                                      "snapshot the rollback restores; default the only pre-hcd-* snapshot of the " +
                                      "node").build());
        options.addOption(Option.builder().longOpt("in-place")
                                .desc("with --rollback-check: check the rollback in place, which starts DSE 5.1 on " +
                                      "system and system_schema as HCD 2.0 left them, instead of the rollback that " +
                                      "restores them from the snapshot").build());
        options.addOption(Option.builder().longOpt("dc").hasArg().argName("name")
                                .desc("with --paxos-rollback: this node's data center; default from nodes/local " +
                                      "(DSE 6) or system.local of the snapshot (DSE 5.1), else " +
                                      "cassandra-rackdc.properties").build());
        options.addOption(Option.builder().longOpt("serial-consistency").hasArg().argName("keyspace=level")
                                .desc("with --paxos-rollback: the serial consistency (SERIAL or LOCAL_SERIAL) the " +
                                      "tables of a keyspace are written at, needed where the two are different " +
                                      "quorums; keyspace * for every keyspace not named (repeat for each)").build());
        options.addOption(Option.builder().longOpt("cql").hasArg().argName("file")
                                .desc("with --paxos-rollback: write the SERIAL reads to this file, the " +
                                      "LOCAL_SERIAL reads to <file>-local-serial.cql and the reads to run once DSE " +
                                      "runs on the node (2 replicas) to <file>-after-start.cql, <file> without its " +
                                      ".cql (--cql reads.cql: reads-local-serial.cql, reads-after-start.cql), for " +
                                      "cqlsh -f").build());
        options.addOption(Option.builder().longOpt("rollback-check")
                                .desc("instead of inspecting a DSE node: on a node to roll back to DSE 5.1, HCD 2.0 " +
                                      "stopped after its drain, system and system_schema not restored and DSE 5.1 " +
                                      "not started, check that DSE 5.1 can start on the files HCD 2.0 left, and list " +
                                      "those the rollback removes and keeps, for the rollback from the snapshot or, " +
                                      "with --in-place, in place")
                                .build());
        options.addOption(Option.builder().longOpt("truncation-records")
                                .desc("instead of inspecting a DSE node: on a node to roll back to DSE 6, HCD 2.0 " +
                                      "and DSE stopped and system not restored, copy the truncation records of " +
                                      "system.local that nodes/local lacks into nodes/local").build());
        options.addOption(Option.builder("h").longOpt("help").desc("print this help").build());
        return options;
    }

    private static void printUsage(Options options, PrintStream stream)
    {
        PrintWriter writer = new PrintWriter(new OutputStreamWriter(stream, StandardCharsets.UTF_8));
        new HelpFormatter().printHelp(writer, 120, USAGE,
                                      "\nInspects a DSE 6.8/6.9 or DSE 5.1.51 node, read-only, before its upgrade to " +
                                      "HCD 2.0. " +
                                      "With --aggregate, checks the JSON reports of the nodes of a cluster " +
                                      "together. With --paxos-rollback, lists the open Paxos rounds of a node to " +
                                      "roll back to DSE and the commits its restore drops, and writes their serial " +
                                      "reads. With --rollback-check, checks a node of HCD 2.0 to roll back to DSE " +
                                      "5.1, from the snapshot or, with --in-place, in place. With " +
                                      "--truncation-records, copies the truncation records of a node of HCD 2.0 to " +
                                      "roll back to DSE 6 into nodes/local.\n\n",
                                      options, 2, 2,
                                      "\nExit codes: 0 ready (warnings allowed), " +
                                      "1 blocking findings or cluster not ready, " +
                                      "2 usage or inspection error. With --paxos-rollback: 0 every partition " +
                                      "listed is covered by the reads listed or needs none, 1 the report needs " +
                                      "attention, 2 usage or inspection error. With --rollback-check: 0 the node can " +
                                      "go back to DSE 5.1 (warnings allowed), 1 blocking findings, 2 usage or " +
                                      "inspection error. With --truncation-records: 0 nodes/local holds every " +
                                      "record, 2 usage error or records not copied.");
        writer.flush();
    }
}
