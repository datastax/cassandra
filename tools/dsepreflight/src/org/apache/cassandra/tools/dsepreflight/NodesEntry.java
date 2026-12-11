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
import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import javax.annotation.Nullable;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.CC4NodesFileReader;
import org.apache.cassandra.nodes.DseNodeWorkloads;

/**
 * One entry of DSE's {@code nodes/local} or {@code nodes/peers}, read in place with the msgpack mapper of
 * {@link CC4NodesFileReader}; a field is null when DSE did not write its key.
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
        List<NodesEntry> entries = read(nodes.resolve("local"), false);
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
