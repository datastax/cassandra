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
package org.apache.cassandra.config;

import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node with an empty {@code new_feature_peer_version_check} refuses to start. The test has a class of its own because
 * it needs a JVM whose {@link DatabaseDescriptor} isn't initialised yet.
 */
public class NewFeaturePeerVersionCheckStartupTest
{
    @Test
    public void testNullRefusedAtStartup()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.new_feature_peer_version_check = null;

        assertThatThrownBy(() -> DatabaseDescriptor.daemonInitialization(() -> config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("new_feature_peer_version_check must be messaging or none");
    }
}
