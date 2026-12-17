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
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;

import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tools.dsepreflight.Finding.blocking;
import static org.apache.cassandra.tools.dsepreflight.Finding.info;
import static org.apache.cassandra.tools.dsepreflight.Finding.warning;
import static org.apache.cassandra.tools.dsepreflight.NodeInspector.list;

/**
 * The aggregate mode: reads the node reports ({@code *.json}) of one directory and checks the facts that span nodes.
 * The cluster is ready when every report is ready, every DSE peer a report lists has a report of its own (an upgraded
 * peer needs none), no node has two reports, and the nodes agree on DSE line (5.1, 6.8 or 6.9), schema version,
 * cluster name and {@code storage_port}; different patch releases of one line and differing internode TLS settings
 * warn. Files are read in the order of their paths.
 */
final class ClusterAggregate
{
    /** The default {@code storage_port} of DSE 6 and HCD 2.0, for a report whose {@code cassandra.yaml} sets none. */
    private static final String DEFAULT_STORAGE_PORT = "7000";
    /** The default {@code ssl_storage_port} of DSE 6 and HCD 2.0. */
    private static final String DEFAULT_SSL_STORAGE_PORT = "7001";

    private static final ObjectReader READER = JsonUtils.JSON_OBJECT_MAPPER.readerFor(NodeReport.class);
    /**
     * Reads a report as a tree, refusing anything but whitespace after the report, which would otherwise be ignored.
     */
    private static final ObjectReader TREE_READER =
        JsonUtils.JSON_OBJECT_MAPPER.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** The aggregate report, written as JSON with {@code --json}. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static final class AggregateReport
    {
        @JsonProperty("tool")
        public String tool = NodeReport.TOOL;
        @JsonProperty("format_version")
        public int formatVersion = NodeReport.FORMAT_VERSION;
        @JsonProperty("kind")
        public String kind = NodeReport.AGGREGATE;
        @JsonProperty("software_version")
        public String softwareVersion;
        @JsonProperty("generated_at")
        public String generatedAt;
        /** {@link NodeReport#READY} or {@link NodeReport#BLOCKED} */
        @JsonProperty("result")
        public String result;
        @JsonProperty("reports_read")
        public int reportsRead;
        @JsonProperty("findings")
        public List<Finding> findings = new ArrayList<>();
        /** one line per node report: file, node, data center, rack, result, counts */
        @JsonProperty("nodes")
        public List<Map<String, Object>> nodes = new ArrayList<>();
        /** the warnings of the node reports, by code, with the nodes that have them */
        @JsonProperty("warnings_by_code")
        public Map<String, List<String>> warningsByCode = new TreeMap<>();
    }

    private ClusterAggregate()
    {
    }

    static AggregateReport aggregate(Path directory) throws IOException
    {
        AggregateReport aggregate = new AggregateReport();
        Map<Path, NodeReport> reports = new TreeMap<>();
        List<String> unreadable = new ArrayList<>();
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory, "*.{json,JSON}"))
        {
            for (Path entry : entries)
                files.add(entry);
        }
        Collections.sort(files);
        for (Path file : files)
        {
            String name = file.getFileName().toString();
            try
            {
                JsonNode tree = TREE_READER.readTree(Files.readAllBytes(file));
                if (!isNodeReport(tree))
                {
                    unreadable.add(name + " (not a node report of format " + NodeReport.FORMAT_VERSION + ')');
                    continue;
                }
                NodeReport report = READER.readValue(tree);
                if (isComplete(report))
                    reports.put(file, report);
                else
                    unreadable.add(name + " (a null section or entry, or a finding without code or severity)");
            }
            catch (IOException | RuntimeException e)
            {
                unreadable.add(name + " (" + e.getClass().getSimpleName() + ": " + oneLine(e) + ')');
            }
        }
        aggregate.reportsRead = reports.size();
        List<Finding> findings = aggregate.findings;
        if (!unreadable.isEmpty())
            findings.add(blocking("UNREADABLE_REPORT", "reports that cannot be read: " + list(unreadable)));
        if (reports.isEmpty())
            findings.add(blocking("NO_REPORT", "no report in " + directory));

        Map<String, List<String>> releases = new TreeMap<>();
        Set<String> lines = new TreeSet<>();
        Set<String> patchReleases = new TreeSet<>();
        Map<String, List<String>> schemaVersions = new TreeMap<>();
        Map<String, List<String>> clusterNames = new TreeMap<>();
        Map<String, List<String>> internodeTls = new TreeMap<>();
        Map<String, List<String>> storagePorts = new TreeMap<>();
        Map<String, List<String>> byHostId = new TreeMap<>();
        Map<String, List<String>> byAddress = new TreeMap<>();
        Map<String, Set<String>> hostIdsByAddress = new TreeMap<>();
        Set<String> reportedAddresses = new TreeSet<>();
        List<String> blockedNodes = new ArrayList<>();
        for (Map.Entry<Path, NodeReport> entry : reports.entrySet())
        {
            NodeReport report = entry.getValue();
            NodeReport.Node node = report.node;
            String name = describe(entry.getKey(), report);
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("file", entry.getKey().getFileName().toString());
            line.put("node", name);
            line.put("data_center", node.dataCenter);
            line.put("rack", node.rack);
            line.put("result", report.result == null ? "(no result)" : report.result);
            line.put("blocking", report.count(Finding.Severity.BLOCKING));
            line.put("warnings", report.count(Finding.Severity.WARNING));
            aggregate.nodes.add(line);
            for (Finding finding : report.findings)
                if (finding.severity == Finding.Severity.WARNING)
                    aggregate.warningsByCode.computeIfAbsent(finding.code, c -> new ArrayList<>()).add(name);
            if (!NodeReport.READY.equals(report.result) || report.blocked())
                blockedNodes.add(name + ' ' + blockingCodes(report));
            String shownRelease = node.releaseVersion != null ? node.releaseVersion
                                : node.dseVersion != null ? "DSE " + node.dseVersion : null;
            add(releases, shownRelease, name);
            String nodeLine = line(node.releaseVersion, node.dseVersion);
            if (nodeLine != null)
                lines.add(nodeLine);
            String patchRelease = patchRelease(node.releaseVersion, node.dseVersion);
            if (patchRelease != null)
                patchReleases.add(patchRelease);
            add(schemaVersions, node.schemaVersion, name);
            add(clusterNames, node.clusterName, name);
            // without cassandra.yaml (blocked for it already) the report has no internode settings to compare
            if (!cassandraYamlUnread(report))
            {
                add(internodeTls, internodeTls(node), name);
                add(storagePorts, node.storagePort == null ? DEFAULT_STORAGE_PORT : node.storagePort.trim(), name);
            }
            String nodeAndFile = name + " (" + entry.getKey().getFileName() + ')';
            add(byHostId, node.hostId, nodeAndFile);
            add(byAddress, node.broadcastAddress, nodeAndFile);
            if (node.broadcastAddress != null)
            {
                hostIdsByAddress.computeIfAbsent(node.broadcastAddress, a -> new TreeSet<>())
                                .add(node.hostId == null ? "" : node.hostId);
                reportedAddresses.add(node.broadcastAddress);
            }
            if (node.listenAddress != null)
                reportedAddresses.add(node.listenAddress);
        }
        for (List<String> nodes : aggregate.warningsByCode.values())
            nodes.sort(null);

        if (!blockedNodes.isEmpty())
            findings.add(blocking("NODE_BLOCKED", "nodes not ready: " + list(blockedNodes)));
        if (lines.size() > 1)
            findings.add(blocking("MIXED_RELEASES", "the nodes record release_version of different DSE lines: " +
                                                    groups(releases)));
        else if (patchReleases.size() > 1)
            findings.add(warning("MIXED_RELEASES", "the nodes record different patch releases of the same DSE " +
                                                   "line: " + groups(releases)));
        if (schemaVersions.size() > 1)
            findings.add(blocking("SCHEMA_DISAGREEMENT", "the nodes record different schema versions: " +
                                                         groups(schemaVersions)));
        if (clusterNames.size() > 1)
            findings.add(blocking("CLUSTER_NAMES", "the reports come from more than one cluster: " +
                                                   groups(clusterNames)));
        if (storagePorts.size() > 1)
            findings.add(blocking("MIXED_STORAGE_PORTS", "the DSE nodes differ in their storage_port: " +
                                                         groups(storagePorts)));
        if (internodeTls.size() > 1)
            findings.add(warning("INTERNODE_TLS", "the DSE nodes differ in their internode TLS settings: " +
                                                  groups(internodeTls)));
        List<String> duplicates = new ArrayList<>();
        byHostId.forEach((hostId, nodes) -> {
            if (nodes.size() > 1)
                duplicates.add(hostId + ": " + nodes);
        });
        // reports of one address with one host id are named above already
        byAddress.forEach((address, nodes) -> {
            Set<String> ids = hostIdsByAddress.get(address);
            if (nodes.size() > 1 && !(ids.size() == 1 && !ids.contains("")))
                duplicates.add("address " + address + ": " + nodes);
        });
        if (!duplicates.isEmpty())
            findings.add(blocking("DUPLICATE_REPORT", "more than one report for the same node: " + list(duplicates)));
        checkPeers(reports, byHostId.keySet(), reportedAddresses, findings);

        findings.sort((a, b) -> a.severity.compareTo(b.severity));
        aggregate.result = NodeReport.READY;
        for (Finding finding : findings)
            if (finding.severity == Finding.Severity.BLOCKING)
                aggregate.result = NodeReport.BLOCKED;
        return aggregate;
    }

    /** Blocks on every DSE peer a report lists without a report of its own; an upgraded peer is an info. */
    private static void checkPeers(Map<Path, NodeReport> reports, Set<String> reportedHosts,
                                   Set<String> reportedAddresses, List<Finding> findings)
    {
        Map<String, Set<String>> missing = new TreeMap<>();
        Set<String> upgraded = new TreeSet<>();
        for (Map.Entry<Path, NodeReport> entry : reports.entrySet())
        {
            String node = describe(entry.getKey(), entry.getValue());
            for (NodeReport.Peer peer : entry.getValue().peers)
            {
                boolean reported = peer.hostId != null
                                   ? reportedHosts.contains(peer.hostId)
                                   : peer.address != null && reportedAddresses.contains(peer.address);
                if (reported)
                    continue;
                String key = (peer.address == null ? "(no address)" : peer.address) +
                             (peer.hostId == null ? "" : " (host id " + peer.hostId + ')');
                if (peer.upgraded)
                    upgraded.add(key);
                else
                    missing.computeIfAbsent(key, k -> new TreeSet<>()).add(node);
            }
        }
        if (!missing.isEmpty())
        {
            List<String> items = new ArrayList<>();
            missing.forEach((peer, by) -> items.add(peer + " listed by " + by));
            findings.add(blocking("MISSING_REPORT", "DSE nodes without a report: " + list(items)));
        }
        if (!upgraded.isEmpty())
            findings.add(info("UPGRADED_PEERS", "nodes already running HCD 2.0 (no report needed): " + list(upgraded)));
    }

    /** Whether every section and entry the checks read is there. */
    private static boolean isComplete(NodeReport report)
    {
        if (report.node == null || report.peers == null || report.findings == null || report.peers.contains(null))
            return false;
        for (Finding finding : report.findings)
            if (finding == null || finding.code == null || finding.severity == null)
                return false;
        return true;
    }

    /** The message of a read failure on one line: Jackson's adds the source and the reference chain on others. */
    private static String oneLine(Exception e)
    {
        if (e instanceof JsonProcessingException)
        {
            JsonProcessingException json = (JsonProcessingException) e;
            JsonLocation location = json.getLocation();
            return json.getOriginalMessage() + (location == null ? "" : " at line " + location.getLineNr() +
                                                                        ", column " + location.getColumnNr());
        }
        return String.valueOf(e.getMessage()).replaceAll("\\s*\n\\s*", " ");
    }

    /** Whether a JSON document says it is a node report of this tool and format. */
    private static boolean isNodeReport(JsonNode tree)
    {
        return tree != null && NodeReport.TOOL.equals(tree.path("tool").textValue()) &&
               NodeReport.NODE.equals(tree.path("kind").textValue()) &&
               tree.path("format_version").isInt() &&
               tree.path("format_version").intValue() == NodeReport.FORMAT_VERSION;
    }

    private static String blockingCodes(NodeReport report)
    {
        Set<String> codes = new TreeSet<>();
        for (Finding finding : report.findings)
            if (finding.severity == Finding.Severity.BLOCKING)
                codes.add(finding.code);
        return codes.isEmpty() ? "(" + report.result + ", without a blocking finding)" : codes.toString();
    }

    /** {@code internode_encryption} (lower case) and, unless it is {@code none}, {@code ssl_storage_port}. */
    private static String internodeTls(NodeReport.Node node)
    {
        String encryption = node.internodeEncryption == null ? "none"
                                                             : node.internodeEncryption.toLowerCase(Locale.ROOT);
        if (encryption.equals("none"))
            return "internode_encryption none";
        String port = node.sslStoragePort == null ? DEFAULT_SSL_STORAGE_PORT : node.sslStoragePort.trim();
        return "internode_encryption " + encryption + ", ssl_storage_port " + port;
    }

    /** Whether the report could not read DSE's {@code cassandra.yaml} (its blocking {@code UNREADABLE_INPUT}). */
    private static boolean cassandraYamlUnread(NodeReport report)
    {
        String prefix = NodeInspector.cannotRead(NodeLayout.CASSANDRA_YAML);
        for (Finding finding : report.findings)
            if ("UNREADABLE_INPUT".equals(finding.code) && finding.message != null &&
                finding.message.startsWith(prefix))
                return true;
        return false;
    }

    private static String describe(Path file, NodeReport report)
    {
        NodeReport.Node node = report.node;
        String address = node.broadcastAddress != null ? node.broadcastAddress : node.listenAddress;
        if (address == null)
            address = report.hostname != null ? report.hostname : file.getFileName().toString();
        return address;
    }

    /**
     * The DSE line of a node: of its release ({@link NodeInspector#dseLine}), else of its {@code dse_version}; the
     * release, or the {@code dse_version}, itself when it is of no such line; null when the report records neither.
     */
    @Nullable
    private static String line(@Nullable String release, @Nullable String dseVersion)
    {
        if (release != null)
        {
            StorageCompatibilityMode line = NodeInspector.dseLine(NodeInspector.parse(release));
            return line == null ? release : line.name();
        }
        if (dseVersion == null)
            return null;
        if (DseCompat.isDse51DseVersion(dseVersion))
            return StorageCompatibilityMode.DSE_5_1.name();
        if (dseVersion.startsWith("6.8."))
            return StorageCompatibilityMode.DSE_6_8.name();
        return dseVersion.startsWith("6.9.") ? StorageCompatibilityMode.DSE_6_9.name() : dseVersion;
    }

    /**
     * The patch release of a node, the same whichever of release_version and dse_version its report records: that of
     * its release when it is DSE 5.1's or 6's, else its dse_version, else its release; null when it records neither.
     */
    @Nullable
    private static String patchRelease(@Nullable String release, @Nullable String dseVersion)
    {
        int[] dse6 = DseCompat.dse6MinorAndPatch(NodeInspector.parse(release));
        if (dse6 != null)
            return "6." + dse6[0] + '.' + dse6[1];
        int dse51 = NodeInspector.dse51Patch(release, null);
        if (dse51 >= 0)
            return "5.1." + dse51;
        return dseVersion != null ? dseVersion : release;
    }

    private static void add(Map<String, List<String>> byValue, String value, String node)
    {
        if (value != null)
            byValue.computeIfAbsent(value, v -> new ArrayList<>()).add(node);
    }

    private static String groups(Map<String, List<String>> byValue)
    {
        List<String> items = new ArrayList<>();
        byValue.forEach((value, nodes) -> items.add(value + " on " + list(nodes)));
        return String.join("; ", items);
    }
}
