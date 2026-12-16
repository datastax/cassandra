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

package org.apache.cassandra.index.sai.disk.vector;

import org.junit.Test;

import io.github.jbellis.jvector.management.GraphIndexBuilderConfig;

import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_RECONNECT_ORPHANS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * SAI sets JVector's orphan repair only when cassandra.sai.vector.reconnect_orphans is set; otherwise JVector's own
 * setting (-Djvector.reconnectOrphans or JMX) is kept.
 */
public class GraphBuilderSettingsTest
{
    @Test
    public void testReconnectOrphansKeptWhenNotSet()
    {
        var config = GraphIndexBuilderConfig.getInstance();
        boolean original = config.isReconnectOrphans();
        try (WithProperties properties = new WithProperties().clear(SAI_VECTOR_RECONNECT_ORPHANS))
        {
            for (boolean jvectorSetting : new boolean[]{ false, true })
            {
                config.setReconnectOrphans(jvectorSetting);
                JVectorVersionUtil.applyGraphBuilderSettings(config);
                assertEquals(jvectorSetting, config.isReconnectOrphans());
            }
        }
        finally
        {
            config.setReconnectOrphans(original);
        }
    }

    @Test
    public void testReconnectOrphansFollowsTheSaiSettingWhenSet()
    {
        var config = GraphIndexBuilderConfig.getInstance();
        boolean original = config.isReconnectOrphans();
        try
        {
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_RECONNECT_ORPHANS, false))
            {
                config.setReconnectOrphans(true);
                JVectorVersionUtil.applyGraphBuilderSettings(config);
                assertFalse(config.isReconnectOrphans());
            }
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_RECONNECT_ORPHANS, true))
            {
                config.setReconnectOrphans(false);
                JVectorVersionUtil.applyGraphBuilderSettings(config);
                assertTrue(config.isReconnectOrphans());
            }
        }
        finally
        {
            config.setReconnectOrphans(original);
        }
    }

    @Test
    public void testReconnectOrphansAppliedAgainOnlyWhenTheSaiSettingChanges()
    {
        var config = GraphIndexBuilderConfig.getInstance();
        boolean original = config.isReconnectOrphans();
        try
        {
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_RECONNECT_ORPHANS, true))
            {
                JVectorVersionUtil.applyGraphBuilderSettings();
            }
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_RECONNECT_ORPHANS, false))
            {
                // a changed setting is applied
                JVectorVersionUtil.applyGraphBuilderSettings();
                assertFalse(config.isReconnectOrphans());
                // a change through JVector's JMX is kept while the setting is unchanged
                config.setReconnectOrphans(true);
                JVectorVersionUtil.applyGraphBuilderSettings();
                assertTrue(config.isReconnectOrphans());
            }
        }
        finally
        {
            config.setReconnectOrphans(original);
        }
    }
}
