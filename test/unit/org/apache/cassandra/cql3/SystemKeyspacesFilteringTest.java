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
package org.apache.cassandra.cql3;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import com.datastax.driver.core.PagingState;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Event;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.AuthResponse;
import org.apache.cassandra.transport.messages.RegisterMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Tests {@code system_keyspaces_filtering}: a role that is not a superuser sees in the system keyspaces, DESCRIBE and
 * the schema change events only the keyspaces it has {@code DESCRIBE} on.
 */
@RunWith(BMUnitRunner.class)
public class SystemKeyspacesFilteringTest extends CQLTester
{
    private static final String USER = "ksf_user";
    private static final String PASSWORD = "ksf_password";
    private static final String KEYSPACE_CQL = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}";
    private static final String TABLE_CQL = "CREATE TABLE %s (k int PRIMARY KEY, v int)";

    private static final Set<String> VISIBLE_SYSTEM_TABLES = ImmutableSet.of("local", "peers", "peers_v2",
                                                                             "sstable_activity", "sstable_activity_v2",
                                                                             "size_estimates", "table_estimates",
                                                                             "IndexInfo", "built_views",
                                                                             "available_ranges", "available_ranges_v2",
                                                                             "view_builds_in_progress");

    private static final String CREATOR = "ksf_creator";
    private static final CountDownLatch CREATOR_EVENT_DECIDED = new CountDownLatch(1);

    private String visible;
    private String hidden;
    private String visibleTable;
    private String hiddenTable;

    @BeforeClass
    public static void setUpAuth()
    {
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void before() throws Throwable
    {
        DatabaseDescriptor.setSystemKeyspacesFilteringEnabled(true);
        useSuperUser();
        visible = createKeyspace(KEYSPACE_CQL);
        hidden = createKeyspace(KEYSPACE_CQL);
        visibleTable = createTable(visible, TABLE_CQL);
        hiddenTable = createTable(hidden, TABLE_CQL);
        executeNet(format("CREATE ROLE %s WITH LOGIN = true AND PASSWORD = '%s'", USER, PASSWORD));
        executeNet(format("GRANT DESCRIBE ON KEYSPACE %s TO %s", visible, USER));
    }

    @After
    public void after() throws Throwable
    {
        DatabaseDescriptor.setSystemKeyspacesFilteringEnabled(false);
        useSuperUser();
        closeClientCluster(USER, PASSWORD);
        executeNet("DROP ROLE IF EXISTS " + USER);
        executeNet("DROP ROLE IF EXISTS ksf_describer");
        executeNet("DROP ROLE IF EXISTS ksf_failing");
        closeClientCluster(CREATOR, PASSWORD);
        executeNet("DROP ROLE IF EXISTS " + CREATOR);
    }

    @Test
    public void testSystemSchema() throws Throwable
    {
        useUser(USER, PASSWORD);
        Set<String> keyspaces = ImmutableSet.of("system", "system_schema", visible);
        assertEquals(keyspaces, column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces"), "keyspace_name"));
        assertEquals(keyspaces, column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces LIMIT 3"), "keyspace_name"));
        String tables = "SELECT keyspace_name, table_name FROM system_schema.tables";
        assertThat(executeNetWithPaging(tables, 1).all()).usingElementComparator(CQLTester::compareNetRows)
                                                         .containsExactlyElementsOf(executeNet(tables).all());
        assertEquals(keyspaces, column(executeNet(tables), "keyspace_name"));
        assertEquals(VISIBLE_SYSTEM_TABLES, column(executeNet("SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'system'"), "table_name"));
        assertEquals(1, executeNet(format("SELECT * FROM system_schema.tables WHERE keyspace_name = '%s'", visible)).all().size());
        assertTrue(executeNet(format("SELECT * FROM system_schema.tables WHERE keyspace_name = '%s'", hidden)).all().isEmpty());

        // the driver's schema metadata
        assertNotNull(sessionNet().getCluster().getMetadata().getKeyspace(visible));
        assertNull(sessionNet().getCluster().getMetadata().getKeyspace(hidden));

        // the index of system.paxos, a hidden system table
        useSuperUser();
        String systemIndexes = "SELECT table_name FROM system_schema.indexes WHERE keyspace_name = 'system'";
        assertTrue(column(executeNet(systemIndexes), "table_name").contains("paxos"));
        useUser(USER, PASSWORD);
        assertTrue(executeNet(systemIndexes).all().isEmpty());

        // DESCRIBE on ALL KEYSPACES shows every keyspace but the system keyspaces, DSE's system_backups included
        createKeyspace(KEYSPACE_CQL, "system_backups");
        useSuperUser();
        executeNet(format("GRANT DESCRIBE ON ALL KEYSPACES TO %s", USER));
        useUser(USER, PASSWORD);
        Set<String> all = column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces"), "keyspace_name");
        assertTrue(all.contains(hidden));
        assertTrue(Collections.disjoint(all, ImmutableSet.of("system_auth", "system_traces", "system_distributed", "system_backups")));

        // a system keyspace needs a grant of its own
        useSuperUser();
        executeNet(format("GRANT DESCRIBE ON KEYSPACE system_auth TO %s", USER));
        useUser(USER, PASSWORD);
        all = column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces"), "keyspace_name");
        assertTrue(all.contains("system_auth"));
        assertFalse(all.contains("system_traces"));
    }

    @Test
    public void testDescribeThroughRole() throws Throwable
    {
        executeNet(format("GRANT SELECT ON KEYSPACE %s TO %s", hidden, USER));
        executeNet("CREATE ROLE ksf_describer");
        executeNet(format("GRANT DESCRIBE ON KEYSPACE %s TO ksf_describer", hidden));

        useUser(USER, PASSWORD);
        PreparedStatement prepared = sessionNet().prepare("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?");
        assertTrue(sessionNet().execute(prepared.bind(hidden)).all().isEmpty());

        useSuperUser();
        executeNet(format("GRANT ksf_describer TO %s", USER));
        useUser(USER, PASSWORD);
        assertEquals(1, sessionNet().execute(prepared.bind(hidden)).all().size());

        useSuperUser();
        executeNet(format("REVOKE DESCRIBE ON KEYSPACE %s FROM ksf_describer", hidden));
        useUser(USER, PASSWORD);
        assertTrue(sessionNet().execute(prepared.bind(hidden)).all().isEmpty());
    }

    @Test
    public void testReadText()
    {
        // the text of a filtered read, as in the slow query log, is that of the same read by a superuser
        String query = "SELECT table_name FROM system_schema.tables WHERE comment = '' ALLOW FILTERING";
        assertEquals(readText(query, ClientState.forExternalCalls(new AuthenticatedUser("cassandra"))),
                     readText(query, ClientState.forExternalCalls(new AuthenticatedUser(USER))));
    }

    @Test
    public void testExecuteWithReadQuery()
    {
        ClientState state = ClientState.forExternalCalls(new AuthenticatedUser(USER));
        QueryState queryState = new QueryState(state);
        String query = "SELECT keyspace_name FROM system_schema.keyspaces";
        SelectStatement select = (SelectStatement) QueryProcessor.getStatement(query, state);
        QueryOptions options = QueryOptions.DEFAULT;
        Dispatcher.RequestTime now = Dispatcher.RequestTime.forImmediateExecution();

        // a query built for the internal ClientState has no filter
        ReadQuery unfiltered = select.getQuery(options, FBUtilities.nowInSeconds());
        assertThatThrownBy(() -> select.executeWithReadQuery(queryState, options, unfiltered, now))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("system_keyspaces_filtering restricts the reads of system_schema.keyspaces by its user");

        ResultMessage.Rows rows = select.executeWithReadQuery(queryState, options, readQuery(select, state), now);
        Set<String> keyspaces = new HashSet<>();
        for (List<ByteBuffer> row : rows.result.rows)
            keyspaces.add(UTF8Type.instance.compose(row.get(0)));
        assertEquals(ImmutableSet.of("system", "system_schema", visible), keyspaces);
    }

    @Test
    public void testDseMode() throws Throwable
    {
        useUser(USER, PASSWORD);
        Set<String> keyspaces = ImmutableSet.of("system", "system_schema", visible);
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            assertEquals(keyspaces, column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces"), "keyspace_name"));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
        }
    }

    @Test
    public void testSystemTables() throws Throwable
    {
        createIndex(visible, format("CREATE INDEX ON %s.%s (v) USING 'legacy_local_table'", visible, visibleTable));
        createIndex(hidden, format("CREATE INDEX ON %s.%s (v) USING 'legacy_local_table'", hidden, hiddenTable));
        assertTrue(column(executeNet("SELECT table_name FROM system.\"IndexInfo\""), "table_name").contains(hidden));
        executeNet(format("GRANT SELECT ON system.prepared_statements TO %s", USER));
        sessionNet().prepare("SELECT * FROM system.local");
        assertFalse(executeNet("SELECT * FROM system.prepared_statements").all().isEmpty());

        // composite partition key (keyspace_name, table_name, id)
        String activity = "INSERT INTO system.sstable_activity_v2 (keyspace_name, table_name, id, rate_15m) VALUES ('%s', '%s', '1', 1.0)";
        execute(format(activity, visible, visibleTable));
        execute(format(activity, hidden, hiddenTable));

        useUser(USER, PASSWORD);
        assertEquals(1, executeNet("SELECT * FROM system.local").all().size());
        assertEquals(Collections.singleton(visible), column(executeNet("SELECT table_name FROM system.\"IndexInfo\""), "table_name"));
        assertEquals(Collections.singleton(visible), column(executeNet("SELECT keyspace_name FROM system.sstable_activity_v2"), "keyspace_name"));
        assertTrue(executeNet("SELECT * FROM system.prepared_statements").all().isEmpty());
    }

    @Test
    public void testDescribe() throws Throwable
    {
        useUser(USER, PASSWORD);
        assertEquals(ImmutableSet.of("system", "system_schema", "system_virtual_schema", visible),
                     column(executeNet("DESCRIBE KEYSPACES"), "keyspace_name"));
        Set<String> systemTables = column(executeNet("DESCRIBE KEYSPACE system"), "name");
        assertTrue(systemTables.contains("local"));
        assertFalse(systemTables.contains("paxos"));

        assertThatThrownBy(() -> executeNet("DESCRIBE KEYSPACE " + hidden)).isInstanceOf(InvalidQueryException.class)
                                                                           .hasMessageContaining("not found in keyspaces");
    }

    @Test
    public void testDescribePagingStopsWhenGrantsChange() throws Throwable
    {
        useUser(USER, PASSWORD);
        PagingState pagingState = sessionNet().execute(describeKeyspaces()).getExecutionInfo().getPagingState();
        sessionNet().execute(describeKeyspaces().setPagingState(pagingState));

        useSuperUser();
        executeNet(format("GRANT DESCRIBE ON KEYSPACE %s TO %s", hidden, USER));
        useUser(USER, PASSWORD);
        assertThatThrownBy(() -> sessionNet().execute(describeKeyspaces().setPagingState(pagingState)))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("The schema has changed since the previous page");
    }

    @Test
    public void testTraces() throws Throwable
    {
        // the tables of system_traces need a grant of their own, as in DSE
        executeNet(format("GRANT SELECT ON ALL KEYSPACES TO %s", USER));
        useUser(USER, PASSWORD);
        assertThatThrownBy(() -> executeNet("SELECT * FROM system_traces.sessions")).isInstanceOf(UnauthorizedException.class);
        assertThatThrownBy(() -> executeNet("SELECT * FROM system_traces.events")).isInstanceOf(UnauthorizedException.class);

        useSuperUser();
        executeNet(format("GRANT SELECT ON KEYSPACE system_traces TO %s", USER));
        useUser(USER, PASSWORD);
        executeNet("SELECT * FROM system_traces.sessions");
        executeNet("SELECT * FROM system_traces.events");
    }

    @Test
    public void testSchemaChangeEvents() throws Throwable
    {
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            try (SimpleClient client = newSimpleClient(version))
            {
                SimpleClient.SimpleEventHandler handler = registerForSchemaChanges(client, USER, PASSWORD);
                createTable(hidden, TABLE_CQL);
                String table = createTable(visible, TABLE_CQL);

                assertEquals(tableCreated(visible, table), handler.queue.poll(10, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    public void testSchemaChangeEventsToAll() throws Throwable
    {
        executeNet(format("CREATE ROLE ksf_describer WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet("GRANT DESCRIBE ON ALL KEYSPACES TO ksf_describer");
        try (SimpleClient userClient = newSimpleClient(ProtocolVersion.CURRENT);
             SimpleClient describerClient = newSimpleClient(ProtocolVersion.CURRENT);
             SimpleClient superuserClient = newSimpleClient(ProtocolVersion.CURRENT))
        {
            SimpleClient.SimpleEventHandler user = registerForSchemaChanges(userClient, USER, PASSWORD);
            SimpleClient.SimpleEventHandler describer = registerForSchemaChanges(describerClient, "ksf_describer",
                                                                                 PASSWORD);
            SimpleClient.SimpleEventHandler superuser = registerForSchemaChanges(superuserClient, "cassandra",
                                                                                 "cassandra");

            // superusers and the holders of DESCRIBE on ALL KEYSPACES receive the events of every keyspace
            String table = createTable(hidden, TABLE_CQL);
            assertEquals(tableCreated(hidden, table), superuser.queue.poll(10, TimeUnit.SECONDS));
            assertEquals(tableCreated(hidden, table), describer.queue.poll(10, TimeUnit.SECONDS));

            // everyone receives the events of the system keyspaces, which DESCRIBE on ALL KEYSPACES does not cover
            createKeyspace(KEYSPACE_CQL, "system_backups");
            Event created = new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "system_backups");
            assertEquals(created, user.queue.poll(10, TimeUnit.SECONDS));
            assertEquals(created, describer.queue.poll(10, TimeUnit.SECONDS));
            assertEquals(created, superuser.queue.poll(10, TimeUnit.SECONDS));
        }
    }

    @Test
    @BMRule(name = "fail the permission reads of ksf_failing",
            targetClass = "org.apache.cassandra.auth.CassandraAuthorizer",
            targetMethod = "authorize",
            condition = "$1.getName().equals(\"ksf_failing\")",
            action = "throw new Error(\"injected permission read failure\")")
    public void testSchemaChangeEventsFailedRead() throws Throwable
    {
        executeNet(format("CREATE ROLE ksf_failing WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet(format("GRANT DESCRIBE ON KEYSPACE %s TO ksf_failing", visible));
        // the failing connection is delivered to first, being before protocol v5
        try (SimpleClient userClient = newSimpleClient(ProtocolVersion.V5);
             SimpleClient failingClient = newSimpleClient(ProtocolVersion.V4))
        {
            SimpleClient.SimpleEventHandler user = registerForSchemaChanges(userClient, USER, PASSWORD);
            SimpleClient.SimpleEventHandler failing = registerForSchemaChanges(failingClient, "ksf_failing", PASSWORD);

            // a failed read, even an Error, leaves out only that user
            String table = createTable(visible, TABLE_CQL);
            assertEquals(tableCreated(visible, table), user.queue.poll(10, TimeUnit.SECONDS));
            createKeyspace(KEYSPACE_CQL, "system_backups");
            Event created = new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "system_backups");
            assertEquals(created, user.queue.poll(10, TimeUnit.SECONDS));
            assertEquals(created, failing.queue.poll(10, TimeUnit.SECONDS));
        }
    }

    @Test
    @BMRules(rules = { @BMRule(name = "count the decision on the creator's schema change event",
                               targetClass = "SystemKeyspacesFiltering",
                               targetMethod = "receives",
                               targetLocation = "AT EXIT",
                               condition = "$1.getUser().getName().equals(\"ksf_creator\")",
                               action = "org.apache.cassandra.cql3.SystemKeyspacesFilteringTest.CREATOR_EVENT_DECIDED.countDown()"),
                       @BMRule(name = "grant to the creator once its schema change event is decided",
                               targetClass = "org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement",
                               targetMethod = "grantPermissionsOnResource",
                               condition = "$2.getName().equals(\"ksf_creator\")",
                               action = "org.apache.cassandra.cql3.SystemKeyspacesFilteringTest.awaitCreatorEventDecided()") })
    public void testCreatorWithPermissionsCache() throws Throwable
    {
        executeNet(format("CREATE ROLE %s WITH LOGIN = true AND PASSWORD = '%s'", CREATOR, PASSWORD));
        executeNet("GRANT CREATE ON ALL KEYSPACES TO " + CREATOR);
        AuthenticatedUser.permissionsCache.setValidity(60000);
        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            registerForSchemaChanges(client, CREATOR, PASSWORD);
            useUser(CREATOR, PASSWORD);
            String keyspace = createKeyspaceName();
            executeNet(format(KEYSPACE_CQL, keyspace));

            // the event, decided before the grants to the creator, leaves nothing in the permissions cache
            assertTrue(column(executeNet("SELECT keyspace_name FROM system_schema.keyspaces"), "keyspace_name").contains(keyspace));
            executeNet(format("ALTER KEYSPACE %s WITH durable_writes = false", keyspace));
        }
        finally
        {
            AuthenticatedUser.permissionsCache.setValidity(0);
        }
    }

    public static void awaitCreatorEventDecided() throws InterruptedException
    {
        assertTrue(CREATOR_EVENT_DECIDED.await(10, TimeUnit.SECONDS));
    }

    @Test
    public void testSchemaChangeEventsCoalesced() throws Throwable
    {
        CountDownLatch blocking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        List<String> delivered = Collections.synchronizedList(new ArrayList<>());
        List<Predicate<ClientState>> receivers = Collections.synchronizedList(new ArrayList<>());

        SystemKeyspacesFiltering.dispatch(new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "ksf_blocking"),
                                          receives -> {
                                              blocking.countDown();
                                              Uninterruptibles.awaitUninterruptibly(release);
                                          });
        try
        {
            assertTrue(blocking.await(10, TimeUnit.SECONDS));

            // with the first event being sent, the deliveries of equal events dispatched in a row share one task
            Event.SchemaChange e = new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "ksf_e");
            Event.SchemaChange equal = new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "ksf_e");
            Event.SchemaChange f = new Event.SchemaChange(Event.SchemaChange.Change.CREATED, "ksf_f");
            SystemKeyspacesFiltering.dispatch(e, record("E A", delivered, receivers));
            SystemKeyspacesFiltering.dispatch(e, record("E B", delivered, receivers).andThen(receives -> {
                throw new RuntimeException("injected delivery failure");
            }));
            SystemKeyspacesFiltering.dispatch(equal, record("E' A", delivered, receivers));
            SystemKeyspacesFiltering.dispatch(equal, record("E' B", delivered, receivers));
            SystemKeyspacesFiltering.dispatch(f, record("F A", delivered, receivers));
            SystemKeyspacesFiltering.dispatch(e, record("E A", delivered, receivers)
                                                 .andThen(receives -> done.countDown()));
        }
        finally
        {
            release.countDown();
        }
        assertTrue(done.await(10, TimeUnit.SECONDS));

        // a failed delivery does not stop the following ones; an event equal to one before another is not merged
        assertEquals(List.of("E A", "E B", "E' A", "E' B", "F A", "E A"), delivered);
        for (int i = 1; i < 4; i++)
            assertSame(receivers.get(0), receivers.get(i));
        assertNotSame(receivers.get(0), receivers.get(4));
        assertNotSame(receivers.get(0), receivers.get(5));
        assertNotSame(receivers.get(4), receivers.get(5));
    }

    private static Consumer<Predicate<ClientState>> record(String delivery,
                                                           List<String> delivered,
                                                           List<Predicate<ClientState>> receivers)
    {
        return receives -> {
            delivered.add(delivery);
            receivers.add(receives);
        };
    }

    @Test
    public void testDisabled() throws Throwable
    {
        useUser(USER, PASSWORD);
        String keyspaces = "SELECT keyspace_name FROM system_schema.keyspaces";
        assertFalse(column(executeNet(keyspaces), "keyspace_name").contains(hidden));
        assertFalse(column(executeNet("DESCRIBE KEYSPACES"), "keyspace_name").contains(hidden));
        DatabaseDescriptor.setSystemKeyspacesFilteringEnabled(false);
        assertTrue(column(executeNet(keyspaces), "keyspace_name").contains(hidden));
        assertTrue(column(executeNet("DESCRIBE KEYSPACES"), "keyspace_name").contains(hidden));
        assertThatThrownBy(() -> executeNet("SELECT * FROM system.\"IndexInfo\"")).isInstanceOf(UnauthorizedException.class);
        executeNet("SELECT * FROM system_traces.sessions");

        try (SimpleClient client = newSimpleClient(ProtocolVersion.CURRENT))
        {
            SimpleClient.SimpleEventHandler handler = registerForSchemaChanges(client, USER, PASSWORD);
            String table = createTable(hidden, TABLE_CQL);
            assertEquals(tableCreated(hidden, table), handler.queue.poll(10, TimeUnit.SECONDS));
        }
    }

    private static Statement describeKeyspaces()
    {
        return new SimpleStatement("DESCRIBE KEYSPACES").setFetchSize(1);
    }

    private static Event tableCreated(String keyspace, String table)
    {
        return new Event.SchemaChange(Event.SchemaChange.Change.CREATED, Event.SchemaChange.Target.TABLE,
                                      keyspace, table);
    }

    // logs the client in and registers it for schema change events
    private static SimpleClient.SimpleEventHandler registerForSchemaChanges(SimpleClient client,
                                                                            String user,
                                                                            String password)
    {
        client.execute(new AuthResponse(('\0' + user + '\0' + password).getBytes(StandardCharsets.UTF_8)));
        SimpleClient.SimpleEventHandler handler = new SimpleClient.SimpleEventHandler();
        client.setEventHandler(handler);
        client.execute(new RegisterMessage(Collections.singletonList(Event.Type.SCHEMA_CHANGE)));
        return handler;
    }

    private static String readText(String query, ClientState state)
    {
        SelectStatement select = (SelectStatement) QueryProcessor.getStatement(query, state);
        return ((ReadCommand) readQuery(select, state)).toRedactedCQLString();
    }

    private static ReadQuery readQuery(SelectStatement select, ClientState state)
    {
        QueryOptions options = QueryOptions.DEFAULT;
        return select.getQuery(options, state, select.getSelection().newSelectors(options).getColumnFilter(),
                               FBUtilities.nowInSeconds(), select.getLimit(options),
                               select.getPerPartitionLimit(options), select.getOffset(options),
                               select.getAggregationSpec(options));
    }

    private static Set<String> column(ResultSet result, String name)
    {
        Set<String> values = new HashSet<>();
        for (Row row : result)
            values.add(row.getString(name));
        return values;
    }
}
