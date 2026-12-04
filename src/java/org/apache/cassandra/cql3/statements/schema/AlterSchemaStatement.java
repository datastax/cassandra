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
package org.apache.cassandra.cql3.statements.schema;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.*;
import org.apache.cassandra.schema.Keyspaces.KeyspacesDiff;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Event.SchemaChange;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.apache.cassandra.schema.KeyspaceMetadata.validateKeyspaceName;

public abstract class AlterSchemaStatement implements CQLStatement.SingleKeyspaceCqlStatement, SchemaTransformation
{
    private final String rawCQLStatement;
    protected String keyspaceName; // name of the keyspace affected by the statement
    protected ClientState state;

    protected AlterSchemaStatement(String queryString, String keyspaceName)
    {
        this.rawCQLStatement = queryString;
        this.keyspaceName = keyspaceName;
    }

    @Override
    public String getRawCQLStatement()
    {
        return rawCQLStatement;
    }

    public void validate(ClientState state)
    {
        // validation is performed while executing the statement, in apply()

        // Cache our ClientState for use by guardrails
        this.state = state;
    }

    @Override
    public ResultMessage execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    {
        return execute(state, false);
    }

    @Override
    public String keyspace()
    {
        return keyspaceName;
    }

    public void overrideKeyspace(Function<String, String> overrideKeyspace)
    {
        this.keyspaceName = overrideKeyspace.apply(keyspaceName);
    }

    public ResultMessage executeLocally(QueryState state, QueryOptions options)
    {
        return execute(state, true);
    }

    /**
     * TODO: document
     */
    abstract SchemaChange schemaChangeEvent(KeyspacesDiff diff);

    /**
     * Schema alteration may result in a new database object (keyspace, table, role, function) being created capable of
     * having permissions GRANTed on it. The creator of the object (the primary role assigned to the AuthenticatedUser
     * performing the operation) is automatically granted ALL applicable permissions on the object. This is a hook for
     * subclasses to override in order indicate which resources to to perform that grant on when the statement is executed.
     *
     * Only called if the transformation resulted in a non-empty diff.
     */
    Set<IResource> createdResources(KeyspacesDiff diff)
    {
        return ImmutableSet.of();
    }

    /**
     * Schema alteration might produce a client warning (e.g. a warning to run full repair when increading RF of a keyspace).
     * This method should be used to generate them instead of calling warn() in transformation code.
     *
     * Only called if the transformation resulted in a non-empty diff.
     */
    Set<String> clientWarnings(KeyspacesDiff diff)
    {
        return ImmutableSet.of();
    }

    public ResultMessage execute(QueryState state, boolean locally)
    {
        if (SchemaConstants.isLocalSystemKeyspace(keyspaceName))
            throw ire("System keyspace '%s' is not user-modifiable", keyspaceName);

        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(keyspaceName);
        if (null != keyspace && keyspace.isVirtual())
            throw ire("Virtual keyspace '%s' is not user-modifiable", keyspaceName);

        validateKeyspaceName(keyspaceName, AlterSchemaStatement::ire);

        SchemaTransformation transformation = DseUpgradeGuards.schemaChangesFrozen() ? new FrozenSchemaStatement(this)
                                                                                     : this;
        if (DatabaseDescriptor.isDse51CompatibilityMode())
            transformation = new Dse51SSTableOutputCheck(transformation);
        SchemaTransformationResult result = Schema.instance.transform(transformation, locally);

        clientWarnings(result.diff).forEach(ClientWarn.instance::warn);

        if (result.diff.isEmpty())
            return new ResultMessage.Void();

        /*
         * When a schema alteration results in a new db object being created, we grant permissions on the new
         * object to the user performing the request if:
         * - the user is not anonymous
         * - the configured IAuthorizer supports granting of permissions (not all do, AllowAllAuthorizer doesn't and
         *   custom external implementations may not)
         */
        AuthenticatedUser user = state.getClientState().getUser();
        if (null != user && !user.isAnonymous())
            createdResources(result.diff).forEach(r -> grantPermissionsOnResource(r, user));

        return new ResultMessage.SchemaChange(schemaChangeEvent(result.diff));
    }

    /**
     * A schema statement under the schema freeze of the DSE 6 or DSE 5.1 upgrade, which applies to client and internal
     * (local) statements alike; created only once the schema was found frozen. Applied to the schema like the statement
     * itself, by the same update handler under the same lock, it refuses a result that differs from the schema
     * ({@link DseUpgradeGuards#refuseSchemaChange}) and lets a statement that changes nothing ({@code CREATE ... IF NOT
     * EXISTS} of an existing object, {@code DROP ... IF EXISTS} of a missing one) run as without the freeze. So it
     * never yields a schema change, and it is not a {@code CQLStatement} (a schema announcement would not carry the
     * statement, but there is none to announce). The statement is applied in full before the refusal: a statement that
     * fails to apply (an existing object, a disabled feature, a guardrail) fails with its own error, as without the
     * freeze, and a refused one may have emitted its guardrail warnings. It holds no state of its own and adds no side
     * effect but the refusal: an update handler may apply it more than once, and each refusal is counted once per
     * application.
     */
    private static final class FrozenSchemaStatement implements SchemaTransformation
    {
        private final AlterSchemaStatement statement;

        private FrozenSchemaStatement(AlterSchemaStatement statement)
        {
            this.statement = statement;
        }

        @Override
        public Keyspaces apply(Keyspaces schema)
        {
            Keyspaces after = statement.apply(schema);
            if (!Keyspaces.diff(schema, after).isEmpty())
                DseUpgradeGuards.refuseSchemaChange();
            return after;
        }

        @Override
        public Optional<Long> fixedTimestampMicros()
        {
            return statement.fixedTimestampMicros();
        }

        @Override
        public String toString()
        {
            return statement.toString();
        }
    }

    /**
     * The statement of a schema transformation, for the schema announcement events: the transformation itself when it
     * is a statement, the statement {@link Dse51SSTableOutputCheck} wraps in the DSE 5.1 compatibility mode, or null.
     */
    @Nullable
    public static CQLStatement statementOf(@Nullable SchemaTransformation transformation)
    {
        if (transformation instanceof Dse51SSTableOutputCheck)
            return statementOf(((Dse51SSTableOutputCheck) transformation).statement);
        return transformation instanceof CQLStatement ? (CQLStatement) transformation : null;
    }

    /**
     * A schema statement in {@code storage_compatibility_mode: DSE_5_1}, schema freeze or not ({@code allow_ddl}): it
     * refuses a result that creates a table, or changes the compression of a table or a view, with a compressor DSE 5.1
     * does not read or with encryption ({@link Dse51Compressors#refusedStatementChanges}), so that such a table is
     * refused when the statement runs, not at the next start of the node, and one that creates a table, or changes a
     * table or a view, so that a column has a type this software does not write for DSE 5.1
     * ({@link Dse51ColumnTypes#refusedStatementChanges}), which no sstable written for DSE 5.1 can hold. Applied by the
     * same update handler under the same lock as the statement it wraps, which it applies in full first, so a statement
     * that fails to apply, or that the schema freeze refuses, fails with its own error. It adds no side effect but the
     * refusal, counted once per reason (its compression, a column type). A statement refused for both names both, after
     * one {@link Dse51Compressors#STATEMENT_REFUSAL}. It is not a {@code CQLStatement}: the schema announcement events
     * take the statement it wraps ({@link #statementOf}).
     */
    private static final class Dse51SSTableOutputCheck implements SchemaTransformation
    {
        private final SchemaTransformation statement;

        private Dse51SSTableOutputCheck(SchemaTransformation statement)
        {
            this.statement = statement;
        }

        @Override
        public Keyspaces apply(Keyspaces schema)
        {
            Keyspaces after = statement.apply(schema);
            // a statement refused for both its compression and a column type names both
            String compression = Dse51Compressors.refusedStatementChanges(schema, after);
            String types = Dse51ColumnTypes.refusedStatementChanges(schema, after);
            if (compression != null && types != null)
            {
                Preconditions.checkState(types.startsWith(Dse51Compressors.STATEMENT_REFUSAL), types);
                throw ire("%s; %s", compression, types.substring(Dse51Compressors.STATEMENT_REFUSAL.length()));
            }
            if (compression != null || types != null)
                throw ire("%s", compression != null ? compression : types);
            return after;
        }

        @Override
        public Optional<Long> fixedTimestampMicros()
        {
            return statement.fixedTimestampMicros();
        }

        @Override
        public String toString()
        {
            return statement.toString();
        }
    }

    protected void validateDefaultTimeToLive(TableParams params)
    {
        if (params.defaultTimeToLive == 0
            && !SchemaConstants.isSystemKeyspace(keyspaceName)
            && TimeWindowCompactionStrategy.class.isAssignableFrom(params.compaction.klass()))
            Guardrails.zeroTTLOnTWCSEnabled.ensureEnabled(state);
    }

    private void grantPermissionsOnResource(IResource resource, AuthenticatedUser user)
    {
        try
        {
            DatabaseDescriptor.getAuthorizer()
                              .grant(AuthenticatedUser.SYSTEM_USER,
                                     resource.applicablePermissions(),
                                     resource,
                                     user.getPrimaryRole());
        }
        catch (UnsupportedOperationException e)
        {
            // not a problem - grant is an optional method on IAuthorizer
        }
    }

    static InvalidRequestException ire(String format, Object... args)
    {
        return new InvalidRequestException(String.format(format, args));
    }

    public static interface WithKeyspaceAttributes
    {
        Object getAttribute(String key);

        void overrideAttribute(String oldKey, String newKey, String newValue);

        void overrideAttribute(String oldKey, String newKey, Map<String, String> newValue);
    }
}
