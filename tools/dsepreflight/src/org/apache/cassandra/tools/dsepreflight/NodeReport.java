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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * The report of the preflight inspection of one DSE node, written as JSON with {@code --json}. Plain fields; unknown
 * properties are ignored on reading, and {@link #FORMAT_VERSION} changes when a field is removed or changes meaning.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonInclude(JsonInclude.Include.NON_NULL)
public final class NodeReport
{
    public static final String TOOL = "dsepreflight";
    public static final int FORMAT_VERSION = 2;
    public static final String READY = "READY";
    public static final String BLOCKED = "BLOCKED";
    /** The {@link #kind} of a node report. */
    public static final String NODE = "node";

    @JsonProperty("tool")
    public String tool = TOOL;
    @JsonProperty("format_version")
    public int formatVersion = FORMAT_VERSION;
    /** {@link #NODE}: what this report describes */
    @JsonProperty("kind")
    public String kind = NODE;
    /** the release of the software the tool came with */
    @JsonProperty("software_version")
    public String softwareVersion;
    @JsonProperty("generated_at")
    public String generatedAt;
    /** the host name the tool ran on */
    @JsonProperty("hostname")
    public String hostname;
    /** {@link #READY} or {@link #BLOCKED}, as {@link #resultOfFindings()} gives it */
    @JsonProperty("result")
    public String result;
    @JsonProperty("node")
    public Node node = new Node();
    @JsonProperty("peers")
    public List<Peer> peers = new ArrayList<>();
    @JsonProperty("findings")
    public List<Finding> findings = new ArrayList<>();
    /** {@code DSE_6_8} or {@code DSE_6_9}; null for another release */
    @JsonProperty("storage_compatibility_mode")
    public String storageCompatibilityMode;
    /** what the access control checks read */
    @JsonProperty("access_controls")
    public AccessControls accessControls = new AccessControls();
    /** the files and directories read, by role, and what the inspection measured in them */
    @JsonProperty("inputs")
    public Map<String, Object> inputs = new LinkedHashMap<>();

    /** This node, from DSE's {@code nodes/local}, {@code ds_version.txt} and {@code cassandra.yaml}. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static final class Node
    {
        @JsonProperty("host_id")
        public String hostId;
        @JsonProperty("broadcast_address")
        public String broadcastAddress;
        @JsonProperty("listen_address")
        public String listenAddress;
        @JsonProperty("cluster_name")
        public String clusterName;
        @JsonProperty("data_center")
        public String dataCenter;
        @JsonProperty("rack")
        public String rack;
        /** {@code release_version} of {@code nodes/local}, such as {@code 4.0.0.6865} */
        @JsonProperty("release_version")
        public String releaseVersion;
        /** {@code dse_version} of {@code nodes/local}, such as {@code 6.8.65} */
        @JsonProperty("dse_version")
        public String dseVersion;
        /** the version in {@code ds_version.txt} of the DSE installation, such as {@code 6.8.65-4a7b9eb} */
        @JsonProperty("installed_dse_version")
        public String installedDseVersion;
        @JsonProperty("schema_version")
        public String schemaVersion;
        /** {@code storage_port} of DSE's {@code cassandra.yaml}; null when it sets none */
        @JsonProperty("storage_port")
        public String storagePort;
        /** {@code ssl_storage_port} of DSE's {@code cassandra.yaml}; null when it sets none */
        @JsonProperty("ssl_storage_port")
        public String sslStoragePort;
        /** {@code server_encryption_options.internode_encryption} of DSE's {@code cassandra.yaml}; null when unset */
        @JsonProperty("internode_encryption")
        public String internodeEncryption;
    }

    /** A peer as DSE recorded it in {@code nodes/peers}. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static final class Peer
    {
        @JsonProperty("address")
        public String address;
        @JsonProperty("host_id")
        public String hostId;
        @JsonProperty("data_center")
        public String dataCenter;
        @JsonProperty("rack")
        public String rack;
        @JsonProperty("release_version")
        public String releaseVersion;
        @JsonProperty("dse_version")
        public String dseVersion;
        @JsonProperty("schema_version")
        public String schemaVersion;
        /** whether the recorded release has the major version of this build: the peer already runs this software */
        @JsonProperty("upgraded")
        public boolean upgraded;
    }

    /** What the access control checks of a node read. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static final class AccessControls
    {
        /** whether DSE checks permissions; null when not known */
        @JsonProperty("authorization_enabled")
        public Boolean authorizationEnabled;
        /** the rows of this node's replica of {@code system_auth.role_permissions}; null when it could not be read */
        @JsonProperty("role_permissions_rows")
        public Integer rolePermissionsRows;
    }

    @JsonIgnore
    public long count(Finding.Severity severity)
    {
        long count = 0;
        for (Finding finding : findings)
            if (finding.severity == severity)
                count++;
        return count;
    }

    @JsonIgnore
    public boolean blocked()
    {
        return count(Finding.Severity.BLOCKING) > 0;
    }

    /** The result the findings give: {@link #BLOCKED} with a blocking finding, else {@link #READY}. */
    @JsonIgnore
    public String resultOfFindings()
    {
        return blocked() ? BLOCKED : READY;
    }
}
