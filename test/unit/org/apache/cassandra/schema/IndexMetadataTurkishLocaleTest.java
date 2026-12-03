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

package org.apache.cassandra.schema;

import java.util.Locale;

import org.junit.AfterClass;
import org.junit.Test;

import org.apache.cassandra.index.sai.StorageAttachedIndex;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The index class aliases under a default locale whose lower case of {@code I} is not {@code i}, set before
 * {@link IndexMetadata} registers them.
 */
public class IndexMetadataTurkishLocaleTest
{
    private static final Locale localeBefore = Locale.getDefault();

    static
    {
        Locale.setDefault(Locale.forLanguageTag("tr-TR"));
    }

    @AfterClass
    public static void restoreLocale()
    {
        Locale.setDefault(localeBefore);
    }

    @Test
    public void testDse68StorageAttachedIndexAlias()
    {
        // the default locale lower-cases I to a dotless i
        assertThat("I".toLowerCase()).isEqualTo("\u0131");
        assertThat(IndexMetadata.expandAliases("com.datastax.bdp.index.StorageAttachedIndex")).isEqualTo(StorageAttachedIndex.class.getCanonicalName());
    }
}
