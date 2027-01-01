/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.hostreplacement;

import java.io.IOException;

import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.PendingRangeCalculatorService;
import org.assertj.core.api.Assertions;

import static net.bytebuddy.matcher.ElementMatchers.named;

public class NodeCannotJoinAsHibernatingNodeWithoutReplaceAddressTest extends TestBaseImpl
{
    @Test
    public void test() throws IOException
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(2);
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.values()).set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .withInstanceInitializer(BBHelper::install)
                                           .withTokenSupplier(node -> even.token((node == 3 || node == 4) ? 2 : node))
                                           .start()))
        {
            final IInvokableInstance toReplace = cluster.get(2);
            final String toReplaceAddress = toReplace.broadcastAddress().getAddress().getHostAddress();

            cluster.setUncaughtExceptionsFilter((nodeId, cause) -> nodeId > 2); // ignore host replacement errors
            fixDistributedSchemas(cluster);

            ClusterUtils.stopUnchecked(toReplace);

            Assertions.assertThatThrownBy(() -> ClusterUtils.replaceHostAndStart(cluster, toReplace, (inst, ignore) ->
                                                ClusterUtils.updateAddress(inst, toReplaceAddress)))
                      .hasMessage("Stopping replacement before joining the ring");
            ClusterUtils.stopAbrupt(cluster, cluster.get(3));

            IInvokableInstance inst = ClusterUtils.addInstance(cluster, toReplace.config(), c -> c.set("auto_bootstrap", true));
            ClusterUtils.updateAddress(inst, toReplaceAddress);
            Assertions.assertThatThrownBy(() -> inst.startup())
                      .hasMessageContaining("A node with address")
                      .hasMessageContaining("already exists, cancelling join");
        }
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber != 3)
                return;
            shutdownBeforeNormal(cl);
        }

        private static void shutdownBeforeNormal(ClassLoader cl)
        {
            new ByteBuddy().rebase(PendingRangeCalculatorService.class)
                           .method(named("blockUntilFinished"))
                           .intercept(MethodDelegation.to(ShutdownBeforeNormal.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class ShutdownBeforeNormal
    {
        public static void blockUntilFinished(@SuperCall Runnable fn)
        {
            fn.run();
            throw new IllegalStateException("Stopping replacement before joining the ring");
        }
    }
}
