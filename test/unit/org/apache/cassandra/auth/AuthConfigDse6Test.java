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

package org.apache.cassandra.auth;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * In the DSE 6 compatibility mode the node refuses to start with an authenticator or authorizer that reads a table of
 * {@code system_auth} DSE 6 does not have: silently not enforcing a network or CIDR restriction would open access.
 * The DSE 5.1 mode refuses the same settings.
 */
public class AuthConfigDse6Test
{
    private static final IAuthenticator PASSWORD = mock(PasswordAuthenticator.class);
    private static final INetworkAuthorizer ALLOW_ALL_NETWORK = new AllowAllNetworkAuthorizer();
    private static final ICIDRAuthorizer ALLOW_ALL_CIDR = new AllowAllCIDRAuthorizer();
    private static final INetworkAuthorizer NETWORK = mock(CassandraNetworkAuthorizer.class);
    private static final ICIDRAuthorizer CIDR = mock(CassandraCIDRAuthorizer.class);

    private static final String NETWORK_REFUSAL = "storage_compatibility_mode DSE_6_8 refuses network_authorizer: " +
                                                  "it is not available while the upgrade from DSE is in progress";
    private static final String CIDR_REFUSAL = "storage_compatibility_mode DSE_6_8 refuses cidr_authorizer: it is " +
                                               "not available while the upgrade from DSE is in progress";

    private StorageCompatibilityMode modeBefore;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void defaultsAndPasswordAuthenticationAreAccepted()
    {
        assertThatCode(() -> AuthConfig.validateAgainstDseSystemAuth(new AllowAllAuthenticator(), ALLOW_ALL_NETWORK, ALLOW_ALL_CIDR)).doesNotThrowAnyException();
        assertThatCode(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, ALLOW_ALL_NETWORK, ALLOW_ALL_CIDR)).doesNotThrowAnyException();
    }

    @Test
    public void networkAuthorizerIsRefused()
    {
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, NETWORK, ALLOW_ALL_CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(NETWORK_REFUSAL);
    }

    @Test
    public void cidrAuthorizerIsRefused()
    {
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, ALLOW_ALL_NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(CIDR_REFUSAL);
    }

    @Test
    public void mutualTlsAuthenticatorsAreRefused()
    {
        IAuthenticator[] mutualTls = { mock(MutualTlsAuthenticator.class),
                                       mock(MutualTlsWithPasswordFallbackAuthenticator.class) };
        for (IAuthenticator authenticator : mutualTls)
            assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(authenticator, ALLOW_ALL_NETWORK, ALLOW_ALL_CIDR))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 refuses authenticator: it is not available while the " +
                        "upgrade from DSE is in progress");
    }

    @Test
    public void everyRefusedSettingIsNamedAtOnce()
    {
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_6_8 refuses network_authorizer, cidr_authorizer: it is not " +
                    "available while the upgrade from DSE is in progress");
    }

    @Test
    public void theSameSettingsAreRefusedInDse51Mode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        assertThatCode(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, ALLOW_ALL_NETWORK, ALLOW_ALL_CIDR))
        .doesNotThrowAnyException();
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_5_1 refuses network_authorizer, cidr_authorizer: it is not " +
                    "available while the upgrade from DSE is in progress");
    }

    @Test
    public void nothingIsRefusedOutsideTheDseModes()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            if (mode.isDse())
                continue;
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThatCode(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, NETWORK, CIDR))
            .as("%s", mode)
            .doesNotThrowAnyException();
        }
    }
}
