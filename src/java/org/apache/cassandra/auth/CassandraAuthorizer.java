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
package org.apache.cassandra.auth;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.collect.Table;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.cql3.BatchQueryOptions;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.UntypedResultSet.Row;
import org.apache.cassandra.cql3.VariableSpecifications;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.net.DseCompatRefusals.Reason.UPGRADE_IN_PROGRESS;

/**
 * CassandraAuthorizer is an IAuthorizer implementation that keeps
 * user permissions internally in C* using the system_auth.role_permissions
 * table.
 */
public class CassandraAuthorizer implements IAuthorizer
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraAuthorizer.class);

    // Permission.valueOf without the exception (and its stack trace) for every unknown name on the authorization path
    private static final Map<String, Permission> PERMISSIONS_BY_NAME = Maps.uniqueIndex(EnumSet.allOf(Permission.class),
                                                                                       Permission::name);
    // names of role_permissions unknown here, logged once each
    private static final Set<String> unknownPermissionsLogged = ConcurrentHashMap.newKeySet();
    private static final Set<String> unknownResourcePrefixesLogged = ConcurrentHashMap.newKeySet();
    private static final Set<String> unparseableResourcesLogged = ConcurrentHashMap.newKeySet();

    // DSE 6 writes UPDATE + TRUNCATE on a data resource for GRANT ALL and a creator's permissions: read together as
    // MODIFY; one alone is dropped, since MODIFY would also grant the other
    private static final String DSE_UPDATE = "UPDATE";
    private static final String DSE_TRUNCATE = "TRUNCATE";
    private static final List<String> DSE_MODIFY = ImmutableList.of(DSE_UPDATE, DSE_TRUNCATE);
    // permissions DSE 6 does not have on data resources, not written there in the DSE 6 mode: DSE reads the same rows
    private static final Set<Permission> UNKNOWN_TO_DSE =
        Sets.immutableEnumSet(EnumSet.complementOf(EnumSet.of(Permission.CREATE, Permission.ALTER, Permission.DROP,
                                                              Permission.SELECT, Permission.MODIFY,
                                                              Permission.AUTHORIZE, Permission.DESCRIBE,
                                                              Permission.EXECUTE)));
    private static final AtomicBoolean dseModifyPairLogged = new AtomicBoolean();
    // (role, resource) of the DSE names granted alone that were logged
    private static final Set<Pair<String, String>> loneDseWriteGrantsLogged = ConcurrentHashMap.newKeySet();
    // a column of role_permissions that only DSE defines (AUTHORIZE FOR delegations), which the update of system_auth
    // to this software's definition keeps (SchemaTransformations#updateSystemKeyspace leaves the columns it lacks)
    private static final ColumnIdentifier DSE_GRANTABLES = ColumnIdentifier.getInterned("grantables", true);
    private static final PageSize RESOURCE_INDEX_FILL_PAGE_SIZE = PageSize.inRows(1000);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1L, TimeUnit.MINUTES);

    private static final String ROLE = "role";
    private static final String RESOURCE = "resource";
    private static final String PERMISSIONS = "permissions";

    private SelectStatement authorizeRoleStatement;

    public CassandraAuthorizer()
    {
    }

    // whether the reverse index is kept up to date: always outside the DSE 6 mode, in it while the table exists
    private static boolean maintainsResourceIndex()
    {
        return !DseCompat.enabled() ||
               Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                AuthKeyspace.RESOURCE_ROLE_INDEX) != null;
    }

    /**
     * Whether this node has yet to fill the reverse index of a {@code system_auth} that came from DSE (its
     * role_permissions has DSE's {@code grantables} column); until then a dropped resource's roles are found by
     * filtering the permissions.
     */
    @VisibleForTesting
    static boolean resourceIndexFillPending()
    {
        TableMetadata permissions = Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS);
        return permissions != null && permissions.getColumn(DSE_GRANTABLES) != null &&
               !SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
    }

    /** Whether {@link #setup()} schedules {@link #fillResourceIndex()}: not in the DSE 6 mode (DSE lacks the table). */
    @VisibleForTesting
    static boolean fillsResourceIndex()
    {
        return !DseCompat.enabled() && resourceIndexFillPending();
    }

    /**
     * Fills the reverse index with an entry for every row of role_permissions once the live nodes agree on the schema,
     * and records it in this node's built indexes; false if it did not, to be tried again. The writes are idempotent.
     */
    @VisibleForTesting
    static boolean fillResourceIndex()
    {
        return fillResourceIndex(RESOURCE_INDEX_FILL_PAGE_SIZE);
    }

    @VisibleForTesting
    static boolean fillResourceIndex(PageSize pageSize)
    {
        if (Gossiper.instance.isEnabled() &&
            !Gossiper.instance.waitForSchemaAgreement(0, TimeUnit.MILLISECONDS, () -> true))
        {
            noSpamLogger.info("Filling {}.{} waits for the live nodes to agree on the schema, rescheduling",
                              SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
            return false;
        }

        ClientState state = ClientState.forInternalCalls();
        String selectQuery = String.format("SELECT role, resource FROM %s.%s",
                                           SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        String insertQuery = String.format("INSERT INTO %s.%s (resource, role) VALUES (?, ?)",
                                           SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        SelectStatement select = (SelectStatement) QueryProcessor.getStatement(selectQuery, state);
        CQLStatement insert = QueryProcessor.getStatement(insertQuery, state);
        ConsistencyLevel readLevel = authReadConsistencyLevel();
        ConsistencyLevel writeLevel = authWriteConsistencyLevel();
        QueryOptions readOptions = QueryOptions.forInternalCalls(readLevel, Collections.emptyList());
        QueryPager pager = select.getQuery(readOptions, FBUtilities.nowInSeconds())
                                 .getPager(null, ProtocolVersion.CURRENT);
        int rows = 0;
        for (Row row : UntypedResultSet.create(select, readLevel, state, pager, pageSize))
        {
            List<ByteBuffer> values = Arrays.asList(row.getBytes(RESOURCE), row.getBytes(ROLE));
            insert.execute(QueryState.forInternalCalls(), QueryOptions.forInternalCalls(writeLevel, values),
                           Dispatcher.RequestTime.forImmediateExecution());
            rows++;
        }
        SystemKeyspace.setIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        logger.info("Filled {}.{} with an entry for each of the {} rows of {}", SchemaConstants.AUTH_KEYSPACE_NAME,
                    AuthKeyspace.RESOURCE_ROLE_INDEX, rows, AuthKeyspace.ROLE_PERMISSIONS);
        return true;
    }

    private static void scheduleResourceIndexFill()
    {
        // a thread of its own, shut down once filled: the fill waits for one write per grant
        scheduleResourceIndexFill(executorFactory().scheduled(false, "ResourceIndexFill"));
    }

    @VisibleForTesting
    static void scheduleResourceIndexFill(ScheduledExecutorPlus executor)
    {
        // as CassandraRoleManager#scheduleSetupTask: the delay gives the node a chance to see its peers
        executor.scheduleSelfRecurring(() -> {
            // drain shuts down the shared executors, not this one
            if (StorageService.instance.isShutdown())
            {
                executor.shutdown();
                return;
            }
            try
            {
                if (!StorageProxy.isSafeToPerformRead())
                {
                    logger.trace("Filling {}.{} may not run as it is not safe to perform reads, rescheduling",
                                 SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
                }
                else if (fillResourceIndex())
                {
                    executor.shutdown();
                    return;
                }
            }
            catch (Exception e)
            {
                logger.info("Filling {}.{} failed, rescheduling", SchemaConstants.AUTH_KEYSPACE_NAME,
                            AuthKeyspace.RESOURCE_ROLE_INDEX, e);
            }
            scheduleResourceIndexFill(executor);
        }, AuthKeyspace.SUPERUSER_SETUP_DELAY, TimeUnit.MILLISECONDS);
    }

    // Returns every permission on the resource granted to the user either directly
    // or indirectly via roles granted to the user.
    public Set<Permission> authorize(AuthenticatedUser user, IResource resource)
    {
        try
        {
            if (user.isSuper())
                return resource.applicablePermissions();

            Set<Permission> permissions = EnumSet.noneOf(Permission.class);

            // Even though we only care about the RoleResource here, we use getRoleDetails as
            // it saves a Set creation in RolesCache
            for (Role role: user.getRoleDetails())
                addPermissionsForRole(permissions, resource, role.resource);
            return permissions;
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.debug("Failed to authorize {} for {}", user, resource);
            throw new UnauthorizedException("Unable to perform authorization of permissions: " + e.getMessage(), e);
        }
    }

    /**
     * Grants the permissions the role does not have yet; DSE's {@code UPDATE} + {@code TRUNCATE} count as
     * {@code MODIFY}. In the DSE 6 mode, on a data resource, {@code GRANT MODIFY} always writes {@code MODIFY} (a DSE
     * node may have broken the pair), and {@code GRANT ALL} and a creator's permissions leave out, with a client
     * warning, the permissions DSE 6 does not have, returned as granted.
     * @throws InvalidRequestException in the DSE 6 mode, for another grant of a permission DSE 6 does not have
     */
    public Set<Permission> grant(AuthenticatedUser performer, Set<Permission> permissions, IResource resource, RoleResource grantee)
    throws RequestValidationException, RequestExecutionException
    {
        Set<Permission> unknownToDse = readByDse(resource) ? Sets.intersection(permissions, UNKNOWN_TO_DSE)
                                                           : Collections.emptySet();
        if (!unknownToDse.isEmpty() && !permissions.equals(resource.applicablePermissions()))
        {
            String what = "GRANT " + joined(unknownToDse) + " on a table or keyspace";
            throw new InvalidRequestException(DseCompatRefusals.refuse(what, UPGRADE_IN_PROGRESS));
        }

        Set<String> storedNames = storedPermissionNames(grantee, resource);
        Set<Permission> existingPermissions = existingPermissions(grantee, resource, storedNames, permissions);
        Set<Permission> nonExistingPermissions = Sets.difference(permissions, existingPermissions);

        List<String> names = new ArrayList<>(nonExistingPermissions.size());
        Set<Permission> notGranted = EnumSet.noneOf(Permission.class);
        for (Permission permission : nonExistingPermissions)
        {
            if (unknownToDse.contains(permission))
                notGranted.add(permission);
            else
                names.add(permission.name());
        }
        if (readByDse(resource) && permissions.contains(Permission.MODIFY)
            && !permissions.equals(resource.applicablePermissions()) && !names.contains(Permission.MODIFY.name()))
            names.add(Permission.MODIFY.name());
        if (!notGranted.isEmpty())
        {
            String message = String.format("%s not granted to role '%s' on %s: storage_compatibility_mode %s writes " +
                                           "only the permissions DSE 6 has; grant them once the mode is UPGRADING",
                                           joined(notGranted), grantee.getRoleName(), resource.getName(),
                                           DatabaseDescriptor.getStorageCompatibilityMode());
            logger.info(message);
            ClientWarn.instance.warn(message);
        }

        if (!names.isEmpty())
        {
            modifyRolePermissions(names, resource, grantee, "+");
            if (maintainsResourceIndex())
                addLookupEntry(resource, grantee);
        }

        return nonExistingPermissions;
    }

    /**
     * Revokes the permissions the role has. {@code REVOKE MODIFY} on a data resource also removes DSE's {@code UPDATE}
     * and {@code TRUNCATE}, so that DSE nodes and a rollback do not keep granting them: in the DSE 6 mode always (the
     * row is read at {@code LOCAL_ONE}), otherwise those read. DSE names held alone are named in a client warning.
     */
    public Set<Permission> revoke(AuthenticatedUser performer, Set<Permission> permissions, IResource resource, RoleResource revokee)
    throws RequestValidationException, RequestExecutionException
    {
        Set<String> storedNames = storedPermissionNames(revokee, resource);
        Set<Permission> existingPermissions = existingPermissions(revokee, resource, storedNames, permissions);

        List<String> names = names(existingPermissions);
        List<String> unhonouredDseNames = new ArrayList<>(DSE_MODIFY.size());
        if (permissions.contains(Permission.MODIFY) && resource instanceof DataResource)
        {
            boolean always = readByDse(resource);
            if (always && !existingPermissions.contains(Permission.MODIFY))
                names.add(Permission.MODIFY.name());
            for (String dseName : DSE_MODIFY)
            {
                boolean stored = storedNames.contains(dseName);
                if (always || stored)
                    names.add(dseName);
                if (stored && !existingPermissions.contains(Permission.MODIFY))
                    unhonouredDseNames.add(dseName);
            }
        }

        if (!names.isEmpty())
        {
            modifyRolePermissions(names, resource, revokee, "-");
            // also when only DSE names held alone were revoked and nothing is left
            if ((!existingPermissions.isEmpty() || (!unhonouredDseNames.isEmpty() && names.containsAll(storedNames)))
                && maintainsResourceIndex())
                removeLookupEntry(resource, revokee);
        }

        // at most one name: UPDATE and TRUNCATE stored together are read as MODIFY, which the role then holds
        if (!unhonouredDseNames.isEmpty())
        {
            String message = String.format("Revoked %s (a DSE permission), granted alone to role '%s' on %s and not " +
                                           "honoured here", String.join(" and ", unhonouredDseNames),
                                           revokee.getRoleName(), resource.getName());
            logger.info(message);
            ClientWarn.instance.warn(message);
        }

        return existingPermissions;
    }

    // in their declaration order: "UNMASK and SELECT_MASKED"
    private static String joined(Set<Permission> permissions)
    {
        return StringUtils.join(EnumSet.copyOf(permissions), " and ");
    }

    // DSE nodes read the permissions of data resources in the DSE 6 mode
    private static boolean readByDse(IResource resource)
    {
        return DseCompat.enabled() && resource instanceof DataResource;
    }

    // Called when deleting a role with DROP ROLE query.
    // Internal hook, so no permission checks are needed here.
    // Executes a logged batch removing the granted premissions
    // for the role as well as the entries from the reverse index
    // table
    public void revokeAllFrom(RoleResource revokee)
    {
        try
        {
            List<CQLStatement> statements = new ArrayList<>();
            // without the reverse index (a DSE system_auth in the DSE 6 mode) only the permissions are deleted
            if (maintainsResourceIndex())
            {
                UntypedResultSet rows = process(String.format("SELECT resource FROM %s.%s WHERE role = '%s'",
                                                              SchemaConstants.AUTH_KEYSPACE_NAME,
                                                              AuthKeyspace.ROLE_PERMISSIONS,
                                                              escape(revokee.getRoleName())),
                                                authReadConsistencyLevel());

                for (UntypedResultSet.Row row : rows)
                {
                    statements.add(
                        QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE resource = '%s' AND role = '%s'",
                                                                  SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                  AuthKeyspace.RESOURCE_ROLE_INDEX,
                                                                  escape(row.getString("resource")),
                                                                  escape(revokee.getRoleName())),
                                                    ClientState.forInternalCalls()));

                }
            }

            statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE role = '%s'",
                                                                     SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                     AuthKeyspace.ROLE_PERMISSIONS,
                                                                     escape(revokee.getRoleName())),
                                                       ClientState.forInternalCalls()));

            executeLoggedBatch(statements);
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.warn(String.format("CassandraAuthorizer failed to revoke all permissions of %s", revokee.getRoleName()), e);
        }
    }

    // Called after a resource is removed (DROP KEYSPACE, DROP TABLE, etc.).
    // Execute a logged batch removing all the permissions for the resource
    // as well as the index table entry
    @Override
    public Set<RoleResource> revokeAllOn(IResource droppedResource)
    {
        Set<RoleResource> affectedRoles = new HashSet<>();
        try
        {
            // without the reverse index, or before it is filled, the roles are found in the permissions
            boolean resourceIndex = maintainsResourceIndex();
            UntypedResultSet rows = resourceIndex && !resourceIndexFillPending()
                                    ? process(String.format("SELECT role FROM %s.%s WHERE resource = '%s'",
                                                            SchemaConstants.AUTH_KEYSPACE_NAME,
                                                            AuthKeyspace.RESOURCE_ROLE_INDEX,
                                                            escape(droppedResource.getName())),
                                              authReadConsistencyLevel())
                                    : process(String.format("SELECT role FROM %s.%s WHERE resource = '%s' ALLOW FILTERING",
                                                            SchemaConstants.AUTH_KEYSPACE_NAME,
                                                            AuthKeyspace.ROLE_PERMISSIONS,
                                                            escape(droppedResource.getName())),
                                              authReadConsistencyLevel());

            List<CQLStatement> statements = new ArrayList<>();
            for (UntypedResultSet.Row row : rows)
            {
                String role = row.getString("role");
                affectedRoles.add(RoleResource.role(role));
                statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE role = '%s' AND resource = '%s'",
                                                                         SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         AuthKeyspace.ROLE_PERMISSIONS,
                                                                         escape(role),
                                                                         escape(droppedResource.getName())),
                                                           ClientState.forInternalCalls()));
            }

            if (resourceIndex)
                statements.add(QueryProcessor.getStatement(String.format("DELETE FROM %s.%s WHERE resource = '%s'",
                                                                         SchemaConstants.AUTH_KEYSPACE_NAME,
                                                                         AuthKeyspace.RESOURCE_ROLE_INDEX,
                                                                         escape(droppedResource.getName())),
                                                           ClientState.forInternalCalls()));

            if (!statements.isEmpty())
                executeLoggedBatch(statements);
        }
        catch (RequestExecutionException | RequestValidationException e)
        {
            logger.warn(String.format("CassandraAuthorizer failed to revoke all permissions on %s", droppedResource), e);
        }

        return affectedRoles;
    }

    // the stored names, DSE's included; empty without a row or with a null set (a row written with INSERT)
    private Set<String> storedPermissionNames(RoleResource role, IResource resource)
    {
        UntypedResultSet rs = process(String.format("SELECT permissions FROM %s.%s WHERE role = '%s' AND resource = '%s'",
                                                    SchemaConstants.AUTH_KEYSPACE_NAME,
                                                    AuthKeyspace.ROLE_PERMISSIONS,
                                                    escape(role.getRoleName()),
                                                    escape(resource.getName())),
                                      ConsistencyLevel.LOCAL_ONE);

        if (rs.isEmpty())
            return Collections.emptySet();

        Row one = rs.one();
        return one.has(PERMISSIONS) ? one.getSet(PERMISSIONS, UTF8Type.instance) : Collections.emptySet();
    }

    /**
     * The expected permissions that the role has on the resource.
     *
     * @param role the role
     * @param resource the resource
     * @param storedNames the permission names stored for the role on the resource, see {@link #storedPermissionNames}
     * @param expectedPermissions the permissions to check for
     * @return The existing permissions
     */
    private static Set<Permission> existingPermissions(RoleResource role,
                                                       IResource resource,
                                                       Set<String> storedNames,
                                                       Set<Permission> expectedPermissions)
    {
        if (storedNames.isEmpty())
            return Collections.emptySet();

        Set<Permission> existingPermissions = Sets.newHashSetWithExpectedSize(expectedPermissions.size());
        for (Permission permission : permissions(role.getRoleName(), resource.getName(), storedNames, false))
        {
            if (expectedPermissions.contains(permission))
                existingPermissions.add(permission);
        }
        return existingPermissions;
    }

    // the names of the permissions, in their iteration order, in a list the caller can extend
    private static List<String> names(Set<Permission> permissions)
    {
        List<String> names = new ArrayList<>(permissions.size() + DSE_MODIFY.size());
        for (Permission permission : permissions)
            names.add(permission.name());
        return names;
    }

    private void executeLoggedBatch(List<CQLStatement> statements)
    throws RequestExecutionException, RequestValidationException
    {
        BatchStatement batch = new BatchStatement(null,
                BatchStatement.Type.LOGGED,
                VariableSpecifications.empty(),
                Lists.newArrayList(Iterables.filter(statements, ModificationStatement.class)),
                Attributes.none());
        processBatch(batch);
    }

    // Add every permission on the resource granted to the role
    private void addPermissionsForRole(Set<Permission> permissions, IResource resource, RoleResource role)
    throws RequestExecutionException, RequestValidationException
    {
        QueryOptions options = QueryOptions.forInternalCalls(authReadConsistencyLevel(),
                                                             Lists.newArrayList(ByteBufferUtil.bytes(role.getRoleName()),
                                                                                ByteBufferUtil.bytes(resource.getName())));

        ResultMessage.Rows rows = select(authorizeRoleStatement, options);

        UntypedResultSet result = UntypedResultSet.create(rows.result);

        if (!result.isEmpty() && result.one().has(PERMISSIONS))
            permissions.addAll(permissions(role.getRoleName(), resource.getName(),
                                           result.one().getSet(PERMISSIONS, UTF8Type.instance), true));
    }

    // Adds or removes permissions, by name, from a role_permissions table (adds if op is "+", removes if op is "-")
    private void modifyRolePermissions(Collection<String> permissions, IResource resource, RoleResource role, String op)
            throws RequestExecutionException
    {
        process(String.format("UPDATE %s.%s SET permissions = permissions %s {%s} WHERE role = '%s' AND resource = '%s'",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.ROLE_PERMISSIONS,
                              op,
                              "'" + StringUtils.join(permissions, "','") + "'",
                              escape(role.getRoleName()),
                              escape(resource.getName())),
                authWriteConsistencyLevel());
    }

    // Removes an entry from the inverted index table (from resource -> role with defined permissions)
    private void removeLookupEntry(IResource resource, RoleResource role) throws RequestExecutionException
    {
        process(String.format("DELETE FROM %s.%s WHERE resource = '%s' and role = '%s'",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.RESOURCE_ROLE_INDEX,
                              escape(resource.getName()),
                              escape(role.getRoleName())),
                authWriteConsistencyLevel());
    }

    // Adds an entry to the inverted index table (from resource -> role with defined permissions)
    private void addLookupEntry(IResource resource, RoleResource role) throws RequestExecutionException
    {
        process(String.format("INSERT INTO %s.%s (resource, role) VALUES ('%s','%s')",
                              SchemaConstants.AUTH_KEYSPACE_NAME,
                              AuthKeyspace.RESOURCE_ROLE_INDEX,
                              escape(resource.getName()),
                              escape(role.getRoleName())),
                authWriteConsistencyLevel());
    }

    // 'grantee' can be null - in that case everyone's permissions have been requested. Otherwise, only single user's.
    // If the 'performer' requesting 'LIST PERMISSIONS' is not a superuser OR their username doesn't match 'grantee' OR
    // they have no permission to describe all roles OR they have no permission to describe 'grantee', then we throw
    // UnauthorizedException.
    public Set<PermissionDetails> list(AuthenticatedUser performer,
                                       Set<Permission> permissions,
                                       IResource resource,
                                       RoleResource grantee)
    throws RequestValidationException, RequestExecutionException
    {
        if (!performer.isSuper()
            && !performer.isSystem()
            && !performer.getRoles().contains(grantee)
            && !performer.getPermissions(RoleResource.root()).contains(Permission.DESCRIBE)
            && (grantee == null || !performer.getPermissions(grantee).contains(Permission.DESCRIBE)))
            throw new UnauthorizedException(String.format("You are not authorized to view %s's permissions",
                                                          grantee == null ? "everyone" : grantee.getRoleName()));

        if (null == grantee)
            return listPermissionsForRole(permissions, resource, null);

        Set<RoleResource> roles = DatabaseDescriptor.getRoleManager().getRoles(grantee, true);
        Set<PermissionDetails> details = new HashSet<>();
        for (RoleResource role : roles)
            details.addAll(listPermissionsForRole(permissions, resource, role));

        return details;
    }

    private Set<PermissionDetails> listPermissionsForRole(Set<Permission> permissions,
                                                          IResource resource,
                                                          RoleResource role)
    throws RequestExecutionException
    {
        Set<PermissionDetails> details = new HashSet<>();
        for (UntypedResultSet.Row row : process(buildListQuery(resource, role), authReadConsistencyLevel()))
        {
            if (row.has(PERMISSIONS))
            {
                String rowRole = row.getString(ROLE);
                String rowResourceName = row.getString(RESOURCE);
                IResource rowResource = knownResource(rowRole, rowResourceName);
                if (rowResource == null)
                    continue;
                Set<String> names = row.getSet(PERMISSIONS, UTF8Type.instance);
                for (Permission permission : permissions(rowRole, rowResourceName, names, true))
                {
                    if (permissions.contains(permission))
                        details.add(new PermissionDetails(rowRole, rowResource, permission));
                }
            }
        }
        return details;
    }

    private String buildListQuery(IResource resource, RoleResource grantee)
    {
        List<String> vars = Lists.newArrayList(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        List<String> conditions = new ArrayList<>();

        if (resource != null)
        {
            conditions.add("resource = '%s'");
            vars.add(escape(resource.getName()));
        }

        if (grantee != null)
        {
            conditions.add(ROLE + " = '%s'");
            vars.add(escape(grantee.getRoleName()));
        }

        String query = "SELECT " + ROLE + ", resource, permissions FROM %s.%s";

        if (!conditions.isEmpty())
            query += " WHERE " + StringUtils.join(conditions, " AND ");

        if (resource != null && grantee == null)
            query += " ALLOW FILTERING";

        return String.format(query, vars.toArray());
    }


    public Set<DataResource> protectedResources()
    {
        return ImmutableSet.of(DataResource.table(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS));
    }

    public void validateConfiguration() throws ConfigurationException
    {
    }

    public void setup()
    {
        authorizeRoleStatement = prepare(ROLE, AuthKeyspace.ROLE_PERMISSIONS);
        if (fillsResourceIndex())
            scheduleResourceIndexFill();
    }

    @VisibleForTesting
    public static void resetLoggedDseWriteGrants()
    {
        loneDseWriteGrantsLogged.clear();
        dseModifyPairLogged.set(false);
    }

    private SelectStatement prepare(String entityname, String permissionsTable)
    {
        String query = String.format("SELECT permissions FROM %s.%s WHERE %s = ? AND resource = ?",
                                     SchemaConstants.AUTH_KEYSPACE_NAME,
                                     permissionsTable,
                                     entityname);
        return (SelectStatement) QueryProcessor.getStatement(query, ClientState.forInternalCalls());
    }

    // We only worry about one character ('). Make sure it's properly escaped.
    private String escape(String name)
    {
        return StringUtils.replace(name, "'", "''");
    }

    ResultMessage.Rows select(SelectStatement statement, QueryOptions options)
    {
        return statement.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution());
    }

    /**
     * This is exposed so we can override the consistency level for tests that are single node
     */
    @VisibleForTesting
    UntypedResultSet process(String query, ConsistencyLevel cl) throws RequestExecutionException
    {
        return QueryProcessor.process(query, cl);
    }

    void processBatch(BatchStatement statement)
    {
        QueryOptions options = QueryOptions.forInternalCalls(authWriteConsistencyLevel(), Collections.emptyList());
        QueryProcessor.instance.processBatch(statement,
                                             QueryState.forInternalCalls(),
                                             BatchQueryOptions.withoutPerStatementVariables(options),
                                             Dispatcher.RequestTime.forImmediateExecution());
    }

    public static ConsistencyLevel authWriteConsistencyLevel()
    {
        return AuthProperties.instance.getWriteConsistencyLevel();
    }

    public static ConsistencyLevel authReadConsistencyLevel()
    {
        return AuthProperties.instance.getReadConsistencyLevel();
    }

    /**
     * Get an initial set of permissions to load into the PermissionsCache at startup
     * @return map of User/Resource -> Permissions for cache initialisation
     */
    public Supplier<Map<Pair<AuthenticatedUser, IResource>, Set<Permission>>> bulkLoader()
    {
        return () ->
        {
            Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> entries = new HashMap<>();
            String cqlTemplate = "SELECT %s, %s, %s FROM %s.%s";

            logger.info("Warming permissions cache from role_permissions table");
            UntypedResultSet results = process(String.format(cqlTemplate,
                                                             ROLE, RESOURCE, PERMISSIONS,
                                                             SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS),
                                                             AuthProperties.instance.getReadConsistencyLevel());

            // role_name -> (resource, permissions)
            Table<String, IResource, Set<Permission>> individualRolePermissions = HashBasedTable.create();
            results.forEach(row -> {
                if (row.has(PERMISSIONS))
                {
                    String role = row.getString(ROLE);
                    String resourceName = row.getString(RESOURCE);
                    IResource resource = knownResource(role, resourceName);
                    if (resource != null)
                        individualRolePermissions.put(role,
                                                      resource,
                                                      permissions(role, resourceName, row.getSet(PERMISSIONS, UTF8Type.instance), true));
                }
            });

            // Iterate all user level roles in the system and accumulate the permissions of their granted roles
            Roles.getAllRoles().forEach(roleResource -> {
                // If the role has login priv, accumulate the permissions of all its granted roles
                if (Roles.canLogin(roleResource))
                {
                    // Structure to accumulate the resource -> permission mappings for the closure of granted roles
                    Map<IResource, ImmutableSet.Builder<Permission>> userPermissions = new HashMap<>();
                    BiConsumer<IResource, Set<Permission>> accumulator = accumulator(userPermissions);

                    // For each role granted to this primary, lookup the specific resource/permissions grants
                    // we read in the first step. We'll accumlate those in the userPermissions map, which we'll turn
                    // into cache entries when we're done.
                    // Note: we need to provide a default empty set of permissions for roles without any explicitly
                    // granted to them (e.g. superusers or roles with no direct perms).
                    Roles.getRoleDetails(roleResource).forEach(grantedRole ->
                                                               individualRolePermissions.rowMap()
                                                                                        .getOrDefault(grantedRole.resource.getRoleName(), Collections.emptyMap())
                                                                                        .forEach(accumulator));

                    // Having iterated all the roles granted to this user, finalize the transitive permissions
                    // (i.e. turn them into entries for the PermissionsCache)
                    userPermissions.forEach((resource, builder) -> entries.put(cacheKey(roleResource, resource),
                                                                               builder.build()));
                }
            });

            return entries;
        };
    }

    // Helper function to group the transitive set of permissions granted
    // to user by the specific resources to which they apply
    private static BiConsumer<IResource, Set<Permission>> accumulator(Map<IResource, ImmutableSet.Builder<Permission>> accumulator)
    {
        return (resource, permissions) -> accumulator.computeIfAbsent(resource, k -> new ImmutableSet.Builder<>()).addAll(permissions);
    }

    // the known permissions of a row, in every mode: unknown (DSE) names are skipped, UPDATE + TRUNCATE read as MODIFY;
    // logDseWriteGrants is false for the reads of GRANT and REVOKE
    private static Set<Permission> permissions(String role, String resource, Set<String> permissionNames,
                                               boolean logDseWriteGrants)
    {
        Set<Permission> permissions = EnumSet.noneOf(Permission.class);
        boolean dseUpdate = false;
        boolean dseTruncate = false;
        boolean dataResource = isDataResourceName(resource);
        for (String name : permissionNames)
        {
            Permission permission = PERMISSIONS_BY_NAME.get(name);
            if (permission != null)
                permissions.add(permission);
            else if (dataResource && DSE_UPDATE.equals(name))
                dseUpdate = true;
            else if (dataResource && DSE_TRUNCATE.equals(name))
                dseTruncate = true;
            else if (unknownPermissionsLogged.add(name))
                logger.warn("Ignoring the unknown permission '{}' granted to role '{}' on '{}' in {}.{}; grant an " +
                            "equivalent if one exists (logged once per permission name)",
                            name, role, resource, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
        }
        if (dseUpdate || dseTruncate)
            mapDseWriteGrants(role, resource, permissions, dseUpdate, dseTruncate, logDseWriteGrants);
        return permissions;
    }

    /**
     * The DSE name, {@code UPDATE} or {@code TRUNCATE}, that a {@code role_permissions} row grants alone on a data
     * resource and that is dropped when read; null otherwise. Logs nothing.
     */
    public static String dseLoneWriteGrantName(String resource, Set<String> permissionNames)
    {
        if (!isDataResourceName(resource) || permissionNames.contains(Permission.MODIFY.name()))
            return null;
        boolean update = permissionNames.contains(DSE_UPDATE);
        boolean truncate = permissionNames.contains(DSE_TRUNCATE);
        if (update == truncate)
            return null;
        return update ? DSE_UPDATE : DSE_TRUNCATE;
    }

    /**
     * The names of a {@code role_permissions} row skipped as unknown when read: all but this software's permissions
     * and, on a data resource, DSE's {@code UPDATE} and {@code TRUNCATE}; sorted. Logs nothing.
     */
    public static List<String> unknownPermissionNames(String resource, Set<String> permissionNames)
    {
        boolean dataResource = isDataResourceName(resource);
        List<String> unknown = new ArrayList<>();
        for (String name : permissionNames)
        {
            if (!PERMISSIONS_BY_NAME.containsKey(name) && !(dataResource && DSE_MODIFY.contains(name)))
                unknown.add(name);
        }
        Collections.sort(unknown);
        return unknown;
    }

    /** Whether this software parses the resource name of a {@code role_permissions} row. Logs nothing. */
    public static boolean isKnownResourceName(String resourceName)
    {
        try
        {
            return Resources.tryFromName(resourceName) != null;
        }
        catch (RuntimeException e)
        {
            // any failure to parse a foreign name, IllegalArgumentException and RequestValidationException included
            return false;
        }
    }

    // the names DataResource gives: "data", "data/<keyspace>", "data/<keyspace>/*", "data/<keyspace>/<table>"
    private static boolean isDataResourceName(String resource)
    {
        return resource.equals("data") || resource.startsWith("data/");
    }

    private static void mapDseWriteGrants(String role, String resource, Set<Permission> permissions,
                                          boolean dseUpdate, boolean dseTruncate, boolean log)
    {
        if (dseUpdate && dseTruncate)
        {
            // logged only when the pair is what grants MODIFY
            if (permissions.add(Permission.MODIFY) && log && dseModifyPairLogged.compareAndSet(false, true))
                logger.info("Reading UPDATE and TRUNCATE granted together to role '{}' on '{}' in {}.{} as MODIFY " +
                            "(logged once)",
                            role, resource, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS);
            return;
        }

        if (log && !permissions.contains(Permission.MODIFY)
            && loneDseWriteGrantsLogged.add(Pair.create(role, resource)))
        {
            String name = dseUpdate ? DSE_UPDATE : DSE_TRUNCATE;
            logger.warn("Ignoring the permission '{}' granted alone to role '{}' on '{}' in {}.{}: MODIFY would also " +
                        "grant {}; GRANT MODIFY if both are needed (logged once per role and resource)",
                        name, role, resource, SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS,
                        dseUpdate ? DSE_TRUNCATE : DSE_UPDATE);
        }
    }

    // the resource of a row, or null for a type unknown here (logged once per type) or a name that cannot be parsed
    private static IResource knownResource(String role, String resourceName)
    {
        IResource resource;
        try
        {
            resource = Resources.tryFromName(resourceName);
        }
        catch (RuntimeException e)
        {
            // any failure to parse a foreign name: the row grants nothing rather than failing the read of the others
            if (unparseableResourcesLogged.add(resourceName))
                logger.warn("Ignoring the grants to role '{}' on '{}' in {}.{}: the name cannot be parsed ({}) " +
                            "(logged once per resource name)", role, resourceName, SchemaConstants.AUTH_KEYSPACE_NAME,
                            AuthKeyspace.ROLE_PERMISSIONS, e.getMessage());
            return null;
        }
        if (resource == null)
        {
            int slash = resourceName.indexOf('/');
            String prefix = slash < 0 ? resourceName : resourceName.substring(0, slash);
            if (unknownResourcePrefixesLogged.add(prefix))
                logger.warn("Ignoring the grants to role '{}' on '{}' in {}.{}: resources of type '{}' do not exist " +
                            "here (logged once per resource type)", role, resourceName,
                            SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.ROLE_PERMISSIONS, prefix);
        }
        return resource;
    }

    private static Pair<AuthenticatedUser, IResource> cacheKey(RoleResource role, IResource resource)
    {
        return cacheKey(role.getRoleName(), resource);
    }

    private static Pair<AuthenticatedUser, IResource> cacheKey(String roleName, IResource resource)
    {
        return Pair.create(new AuthenticatedUser(roleName), resource);
    }
}
