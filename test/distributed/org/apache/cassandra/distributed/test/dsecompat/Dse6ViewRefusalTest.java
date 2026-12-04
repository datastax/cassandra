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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * The in-place upgrade from DSE does not support materialized views: a node whose schema holds one refuses to start in
 * the DSE 6 compatibility mode, before it opens the sstables of the view.
 */
public class Dse6ViewRefusalTest extends TestBaseImpl
{
    @Test
    public void aNodeWithAMaterializedViewDoesNotStartInDse6Mode() throws Throwable
    {
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(1)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false)
                                                        .set("materialized_views_enabled", true)
                                                        // the build of a view waits for the schema to agree
                                                        .with(Feature.NETWORK, Feature.GOSSIP))
                                      .createWithoutStarting())
        {
            IInvokableInstance node = cluster.get(1);
            // the node first runs without the mode on the storage settings the mode requires (trie sstables of version
            // bb, numeric generations), as Dse6ModeSmokeTest does; the view stands for one DSE created
            String bbVersion = InternodeCompatibilityMode.DSE_6_TRIE_INDEX_FORMAT_VERSION;
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, bbVersion))
            {
                cluster.startup();
                init(cluster);
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
                cluster.schemaChange("CREATE MATERIALIZED VIEW " + KEYSPACE + ".t_by_v AS SELECT pk, ck, v FROM " +
                                     KEYSPACE + ".t WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL " +
                                     "PRIMARY KEY (v, pk, ck)");
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, ck, v) VALUES (1, 1, 'a')"),
                                               ConsistencyLevel.ONE);
                String built = "SELECT view_name FROM system.built_views WHERE keyspace_name = ?";
                await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal(built, KEYSPACE).length == 1);
                node.flush(KEYSPACE);
            }
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "DSE_6_8")
                         // the in-JVM default, which the mode turns off
                         .set("uuid_sstable_identifiers_enabled", true);

            Throwable failure = catchThrowable(node::startup);
            assertThat(failure).isNotNull();
            assertThat(messages(failure))
            .contains("storage_compatibility_mode DSE_6_8 refused: the schema holds materialized views, which the " +
                      "in-place upgrade from DSE does not support: " + KEYSPACE + ".t_by_v (base table " + KEYSPACE +
                      ".t). Roll this node back to DSE, remove them there (drop the materialized views with DROP " +
                      "MATERIALIZED VIEW <keyspace>.<view> (their base tables keep their data)) and upgrade it again");
            // no sstable of the view, nor of its base table, was opened; those of system.local, written by the first
            // run, were
            assertThat(node.logs().grep("Opening .*/" + KEYSPACE + "/t(_by_v)?-").getResult()).isEmpty();
            assertThat(node.logs().grep("Opening .*/system/local-").getResult()).isNotEmpty();
            if (!node.isShutdown())
                node.shutdown().get();
        }
    }

    private static String messages(Throwable t)
    {
        StringBuilder messages = new StringBuilder();
        for (Throwable cause = t; cause != null; cause = cause.getCause())
            messages.append(cause.getMessage()).append('\n');
        return messages.toString();
    }
}
