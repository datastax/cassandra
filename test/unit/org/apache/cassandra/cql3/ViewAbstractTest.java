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

package org.apache.cassandra.cql3;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.diag.DiagnosticEventService;
import org.apache.cassandra.schema.SchemaEvent;

import static org.assertj.core.api.Assertions.assertThat;

@Ignore
public abstract class ViewAbstractTest extends CQLTester
{
    @BeforeClass
    public static void startup()
    {
        requireNetwork();
    }

    @Before
    @Override
    public void beforeTest() throws Throwable
    {
        super.beforeTest();

        execute("USE " + keyspace());
        executeNet("USE " + keyspace());
    }

    /**
     * Alters the current table with {@code alteration} and runs {@code write} meanwhile, when the base table has its
     * new metadata and its views not yet.
     */
    protected void writeDuringAlteration(String alteration, String write) throws Throwable
    {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        AtomicBoolean written = new AtomicBoolean();
        Consumer<SchemaEvent> writer = event -> {
            if (event.getType() == SchemaEvent.SchemaEventType.TABLE_ALTERED && written.compareAndSet(false, true))
            {
                try
                {
                    QueryProcessor.executeInternal(write);
                }
                catch (Throwable t)
                {
                    failure.set(t);
                }
            }
        };
        boolean diagnostics = DatabaseDescriptor.diagnosticEventsEnabled();
        DatabaseDescriptor.setDiagnosticEventsEnabled(true);
        DiagnosticEventService.instance().subscribe(SchemaEvent.class, writer);
        try
        {
            alterTable(alteration);
        }
        finally
        {
            DiagnosticEventService.instance().unsubscribe(writer);
            DatabaseDescriptor.setDiagnosticEventsEnabled(diagnostics);
        }
        assertThat(written.get()).isTrue();
        assertThat(failure.get()).isNull();
    }
}
