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
package org.apache.cassandra.cql3.statements;

import java.util.EnumSet;
import java.util.Set;

import com.google.common.base.Joiner;

import org.apache.cassandra.auth.*;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.RoleName;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;

public abstract class PermissionsManagementStatement extends AuthorizationStatement
{
    protected final Set<Permission> permissions;
    // ALL rather than a list: the permissions are those of the resource
    protected final boolean all;
    protected IResource resource;
    protected final RoleResource grantee;

    protected PermissionsManagementStatement(Set<Permission> permissions,
                                             boolean all,
                                             IResource resource,
                                             RoleName grantee)
    {
        this.permissions = permissions;
        this.all = all;
        this.resource = resource;
        this.grantee = RoleResource.role(grantee.getName());
    }

    @Override
    public void validate(ClientState state) throws RequestValidationException
    {
        // validate login here before authorize to avoid leaking user existence to anonymous users.
        state.ensureNotAnonymous();

        if (!DatabaseDescriptor.getRoleManager().isExistingRole(grantee))
            throw new InvalidRequestException(String.format("Role %s doesn't exist", grantee.getRoleName()));

        // if a keyspace is omitted when GRANT/REVOKE ON TABLE <table>, we need to correct the resource.
        // called both here and in authorize(), as in some cases we do not call the latter.
        resource = maybeCorrectResource(resource, state);

        if (!resource.exists())
            throw new InvalidRequestException(String.format("Resource %s doesn't exist", resource));
    }

    @Override
    public ResultMessage execute(QueryState state, QueryOptions options, Dispatcher.RequestTime requestTime)
    throws RequestValidationException, RequestExecutionException
    {
        DseUpgradeGuards.refuseRoleChange();
        return super.execute(state, options, requestTime);
    }

    public void authorize(ClientState state) throws UnauthorizedException
    {
        // if a keyspace is omitted when GRANT/REVOKE ON TABLE <table>, we need to correct the resource.
        resource = maybeCorrectResource(resource, state);

        // check that the user has AUTHORIZE permission on the resource or its parents, otherwise reject GRANT/REVOKE.
        state.ensurePermission(Permission.AUTHORIZE, resource);

        // with grant_all_held_permissions, ALL acts on the permissions the user holds, AUTHORIZE among them
        if (all && DatabaseDescriptor.getGrantAllHeldPermissions())
            return;

        // check that the user has [a single permission or all in case of ALL] on the resource or its parents.
        for (Permission p : permissions)
            state.ensurePermission(p, resource);
    }

    // the permissions to grant or revoke; a client warning names those of ALL the user does not hold
    protected Set<Permission> permissionsToManage(ClientState state, String action)
    {
        if (!all || !DatabaseDescriptor.getGrantAllHeldPermissions())
            return permissions;

        Set<Permission> held = EnumSet.noneOf(Permission.class);
        for (Permission p : permissions)
        {
            // AUTHORIZE stays required, as when the statement was authorized
            if (p == Permission.AUTHORIZE)
                state.ensurePermission(p, resource);
            else if (!state.hasPermission(p, resource))
                continue;
            held.add(p);
        }
        if (held.size() < permissions.size())
            ClientWarn.instance.warn(String.format("%s not %s: %s does not hold them on %s or any of its parents",
                                                   missing(permissions, held), action, state.getUser().getName(),
                                                   resource));
        return held;
    }

    // the permissions not in done, in their declaration order
    protected static String missing(Set<Permission> permissions, Set<Permission> done)
    {
        Set<Permission> missing = EnumSet.noneOf(Permission.class);
        for (Permission p : permissions)
            if (!done.contains(p))
                missing.add(p);
        return Joiner.on(", ").join(missing);
    }

    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }
}
