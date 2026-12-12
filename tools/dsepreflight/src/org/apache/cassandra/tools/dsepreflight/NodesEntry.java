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

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import javax.annotation.Nullable;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.CC4NodesFileReader;
import org.apache.cassandra.nodes.DseNodeWorkloads;

/**
 * One entry of DSE 6's {@code nodes/local} or {@code nodes/peers}, read in place with the msgpack mapper of
 * {@link CC4NodesFileReader}, or one row of DSE 5.1's {@code system.local} or {@code system.peers}; a field is null
 * when DSE did not write it.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
final class NodesEntry
{
    @JsonProperty("peer")
    InetAddressAndPort peer;
    @JsonProperty("broadcast_address")
    InetAddress broadcastAddress;
    @JsonProperty("listen_address")
    InetAddress listenAddress;
    @JsonProperty("host_id")
    UUID hostId;
    @JsonProperty("cluster_name")
    String clusterName;
    @JsonProperty("data_center")
    String dataCenter;
    @JsonProperty("rack")
    String rack;
    @JsonProperty("release_version")
    String releaseVersion;
    @JsonProperty("dse_version")
    String dseVersion;
    @JsonProperty("schema_version")
    UUID schemaVersion;
    // only counted: decoding the tokens needs the partitioner
    @JsonProperty("tokens")
    JsonNode tokens;
    @JsonProperty("workloads")
    List<String> workloadNames;
    @JsonProperty("graph")
    Boolean graph;
    @JsonProperty("workload")
    String workload;

    /** {@code nodes/local} of {@code nodes}, or null when the file does not exist. */
    @Nullable
    static NodesEntry readLocal(Path nodes)
    {
        return readLocalFile(nodes.resolve("local"));
    }

    /** The node entry of {@code file}, laid out as {@code nodes/local}, or null when the file does not exist. */
    @Nullable
    static NodesEntry readLocalFile(Path file)
    {
        List<NodesEntry> entries = read(file, false);
        return entries.isEmpty() ? null : entries.get(0);
    }

    /** The entries of {@code nodes/peers} of {@code nodes}; empty when the file does not exist or holds no peer. */
    static List<NodesEntry> readPeers(Path nodes)
    {
        return read(nodes.resolve("peers"), true);
    }

    private static List<NodesEntry> read(Path file, boolean peers)
    {
        try (InputStream in = new BufferedInputStream(Files.newInputStream(file)))
        {
            ObjectMapper mapper = CC4NodesFileReader.createCC4ObjectMapper();
            if (peers && CC4NodesFileReader.holdsNoPeer(in))
                return List.of();
            List<NodesEntry> entries = peers ? mapper.readerForListOf(NodesEntry.class).readValue(in)
                                             : Collections.singletonList(mapper.readerFor(NodesEntry.class).readValue(in));
            if (entries == null || entries.contains(null))
                throw new IllegalStateException("not " + (peers ? "a list of node entries" : "a node entry"));
            return entries;
        }
        catch (NoSuchFileException e)
        {
            return List.of();
        }
        catch (Exception e)
        {
            throw new RuntimeException("cannot decode " + file + ": " + e, e);
        }
    }

    /**
     * The rows of DSE 5.1's {@code system.local} (key {@code local} only) or {@code system.peers}, of the data
     * directories or, when not null, of their snapshot {@code snapshot}.
     *
     * @throws IOException when an sstable cannot be read; RuntimeException, not decoded
     */
    static List<NodesEntry> readSystemTable(List<File> dataDirectories, @Nullable String snapshot, boolean peers)
    throws IOException
    {
        DseTableReader.TableRows rows = DseTableReader.read(dataDirectories, snapshot, "system",
                                                            peers ? "peers" : "local", List.of(peers ? "peer" : "key"),
                                                            List.of(), true);
        List<NodesEntry> entries = new ArrayList<>();
        for (UntypedResultSet.Row row : rows.rows)
            if (peers || "local".equals(row.getString("key")))
                entries.add(fromRow(row));
        return entries;
    }

    private static NodesEntry fromRow(UntypedResultSet.Row row)
    {
        NodesEntry entry = new NodesEntry();
        if (row.has("peer"))
            entry.peer = InetAddressAndPort.getByAddress(row.getInetAddress("peer"));
        entry.broadcastAddress = row.has("broadcast_address") ? row.getInetAddress("broadcast_address") : null;
        entry.listenAddress = row.has("listen_address") ? row.getInetAddress("listen_address") : null;
        entry.hostId = row.has("host_id") ? row.getUUID("host_id") : null;
        entry.clusterName = text(row, "cluster_name");
        entry.dataCenter = text(row, "data_center");
        entry.rack = text(row, "rack");
        entry.releaseVersion = text(row, "release_version");
        entry.dseVersion = text(row, "dse_version");
        entry.schemaVersion = row.has("schema_version") ? row.getUUID("schema_version") : null;
        if (row.has("tokens"))
        {
            ArrayNode tokens = JsonNodeFactory.instance.arrayNode();
            for (String token : row.getSet("tokens", UTF8Type.instance))
                tokens.add(token);
            entry.tokens = tokens;
        }
        entry.workloadNames = row.has("workloads") ? new ArrayList<>(row.getSet("workloads", UTF8Type.instance))
                                                   : null;
        entry.graph = row.has("graph") ? row.getBoolean("graph") : null;
        entry.workload = text(row, "workload");
        return entry;
    }

    @Nullable
    private static String text(UntypedResultSet.Row row, String column)
    {
        return row.has(column) ? row.getString(column) : null;
    }

    @Nullable
    InetAddress address()
    {
        return peer == null ? null : peer.getAddress();
    }

    @Nullable
    Integer tokenCount()
    {
        return tokens != null && tokens.isArray() ? tokens.size() : null;
    }

    DseNodeWorkloads workloads()
    {
        return new DseNodeWorkloads(address(), workloadNames, graph, workload);
    }
}
