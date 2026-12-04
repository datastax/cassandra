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
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * In the DSE 6 compatibility mode the node refuses to start with an authenticator or authorizer that reads a table of
 * {@code system_auth} DSE 6 does not have: silently not enforcing a network or CIDR restriction would open access.
 * Without the mode they are accepted as before. The DSE 5.1 compatibility mode refuses the same ones.
 */
public class AuthConfigDse6Test
{
    private static final IAuthenticator PASSWORD = mock(PasswordAuthenticator.class);
    private static final INetworkAuthorizer ALLOW_ALL_NETWORK = new AllowAllNetworkAuthorizer();
    private static final ICIDRAuthorizer ALLOW_ALL_CIDR = new AllowAllCIDRAuthorizer();
    private static final INetworkAuthorizer NETWORK = mock(CassandraNetworkAuthorizer.class);
    private static final ICIDRAuthorizer CIDR = mock(CassandraCIDRAuthorizer.class);

    private static final String NETWORK_REFUSAL = "network_authorizer " + NETWORK.getClass().getName() + " reads system_auth.network_permissions, " +
                                                  "which DSE 6 does not have: the replicated system keyspaces keep DSE 6's definitions during the " +
                                                  "upgrade, and this software creates its own tables in them at the first start with " +
                                                  "storage_compatibility_mode UPGRADING (or a later mode); use " +
                                                  "AllowAllNetworkAuthorizer until then";
    private static final String CIDR_REFUSAL = "cidr_authorizer " + CIDR.getClass().getName() + " reads system_auth.cidr_permissions and " +
                                               "system_auth.cidr_groups, which DSE 6 does not have: this software creates them only with " +
                                               "storage_compatibility_mode UPGRADING or NONE, after the upgrade " +
                                               "(DSE_6_8 and DSE_6_9 stay before 5.0, like HCD_1); use " +
                                               "AllowAllCIDRAuthorizer until then";

    private InternodeCompatibilityMode modeBefore;
    private StorageCompatibilityMode storageModeBefore;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getInternodeCompatibilityMode();
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(modeBefore);
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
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
        .hasMessage("storage_compatibility_mode DSE_6_8 refused: " + NETWORK_REFUSAL);
    }

    @Test
    public void cidrAuthorizerIsRefused()
    {
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, ALLOW_ALL_NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_6_8 refused: " + CIDR_REFUSAL);
    }

    @Test
    public void mutualTlsAuthenticatorsAreRefused()
    {
        for (IAuthenticator authenticator : new IAuthenticator[]{ mock(MutualTlsAuthenticator.class), mock(MutualTlsWithPasswordFallbackAuthenticator.class) })
            assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(authenticator, ALLOW_ALL_NETWORK, ALLOW_ALL_CIDR))
            .isInstanceOf(ConfigurationException.class)
            .hasMessage("storage_compatibility_mode DSE_6_8 refused: " + authenticatorRefusal(authenticator));
    }

    /** The refusal of a mutual TLS authenticator, as part of the message. */
    private static String authenticatorRefusal(IAuthenticator authenticator)
    {
        return "authenticator " + authenticator.getClass().getName() + " reads system_auth.identity_to_role, which DSE 6 does not have: " +
               "this software creates it only with storage_compatibility_mode UPGRADING or NONE, after the upgrade " +
               "(DSE_6_8 and DSE_6_9 stay before 5.0, like HCD_1); use PasswordAuthenticator until then";
    }

    @Test
    public void everyRefusedSettingIsNamedAtOnce()
    {
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(PASSWORD, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_6_8 refused: " + NETWORK_REFUSAL + ". " + CIDR_REFUSAL);
    }

    /** The check applyAuth runs refuses in DSE_6 mode only. */
    @Test
    public void refusedInDse6ModeOnly()
    {
        IAuthenticator mutualTls = mock(MutualTlsAuthenticator.class);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        assertThatCode(() -> AuthConfig.checkDse6CompatibilityMode(mutualTls, NETWORK, CIDR)).doesNotThrowAnyException();

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThatThrownBy(() -> AuthConfig.checkDse6CompatibilityMode(mutualTls, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage("storage_compatibility_mode DSE_6_8 refused: " + NETWORK_REFUSAL + ". " + CIDR_REFUSAL + ". " +
                    authenticatorRefusal(mutualTls));
    }

    /**
     * DSE 5.1's {@code system_auth} has no network, CIDR or identity table either: the DSE_5_1 mode refuses the same
     * three settings, in its own words, and accepts the defaults and password authentication.
     */
    @Test
    public void theSameSettingsAreRefusedInDse51Mode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        InternodeCompatibilityMode dse51 = InternodeCompatibilityMode.DSE_5_1;
        IAuthenticator allowAll = new AllowAllAuthenticator();
        for (IAuthenticator accepted : new IAuthenticator[]{ allowAll, PASSWORD })
            assertThatCode(() -> AuthConfig.validateAgainstDseSystemAuth(dse51, accepted, ALLOW_ALL_NETWORK,
                                                                         ALLOW_ALL_CIDR))
            .doesNotThrowAnyException();

        IAuthenticator mutualTls = mock(MutualTlsWithPasswordFallbackAuthenticator.class);
        String networkRefusal = "network_authorizer " + NETWORK.getClass().getName() + " reads " +
                                "system_auth.network_permissions, which DSE 5.1 does not have; use " +
                                "AllowAllNetworkAuthorizer until storage_compatibility_mode is changed";
        String cidrRefusal = "cidr_authorizer " + CIDR.getClass().getName() + " reads system_auth.cidr_permissions " +
                             "and system_auth.cidr_groups, which DSE 5.1 does not have: this software creates them " +
                             "only with storage_compatibility_mode UPGRADING or NONE, after the upgrade " +
                             "(DSE_5_1 stays before 5.0, like HCD_1); use AllowAllCIDRAuthorizer until then";
        String authenticatorRefusal = "authenticator " + mutualTls.getClass().getName() + " reads " +
                                      "system_auth.identity_to_role, which DSE 5.1 does not have: this software " +
                                      "creates it only with storage_compatibility_mode UPGRADING or NONE, after the " +
                                      "upgrade (DSE_5_1 stays before 5.0, like HCD_1); use PasswordAuthenticator " +
                                      "until then";
        String refusal = "storage_compatibility_mode DSE_5_1 refused: " + networkRefusal + ". " + cidrRefusal + ". " +
                         authenticatorRefusal;
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(dse51, mutualTls, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(refusal);

        // the check applyAuth runs for DSE 5.1 refuses in DSE_5_1 mode only, and the DSE 6 check does not refuse there
        for (InternodeCompatibilityMode mode : new InternodeCompatibilityMode[]{ InternodeCompatibilityMode.NONE,
                                                                                 InternodeCompatibilityMode.DSE_6 })
        {
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
            assertThatCode(() -> AuthConfig.checkDse51CompatibilityMode(mutualTls, NETWORK, CIDR))
            .as(mode.name())
            .doesNotThrowAnyException();
        }
        DatabaseDescriptor.setInternodeCompatibilityMode(dse51);
        assertThatCode(() -> AuthConfig.checkDse6CompatibilityMode(mutualTls, NETWORK, CIDR))
        .doesNotThrowAnyException();
        assertThatThrownBy(() -> AuthConfig.checkDse51CompatibilityMode(mutualTls, NETWORK, CIDR))
        .isInstanceOf(ConfigurationException.class)
        .hasMessage(refusal);

        // the refusal is worded for a mode of an upgrade from DSE only
        assertThatThrownBy(() -> AuthConfig.validateAgainstDseSystemAuth(InternodeCompatibilityMode.NONE, mutualTls,
                                                                         NETWORK, CIDR))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("not a mode of an upgrade from DSE: NONE");
    }
}
