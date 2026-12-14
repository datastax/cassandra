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

package org.apache.cassandra.hints;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.UUID;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/** Hints files as a node in {@code storage_compatibility_mode: DSE_6_9} writes them, for tests outside this package. */
public final class Dse6HintsFiles
{
    private Dse6HintsFiles()
    {
    }

    /**
     * Writes a hints file of {@code count} hints for {@code host} into {@code directory} with the writer of the node in
     * the {@code DSE_6_9} mode: version 1, its hints at messaging version 11.
     *
     * @return the hints file
     */
    public static Path write(Path directory, UUID host, int count) throws IOException
    {
        Config config = DatabaseDescriptor.getRawConfig();
        // a client initialisation leaves it unset, and the mutations need it
        if (config.max_mutation_size == null)
        {
            int half = config.commitlog_segment_size.toKibibytes() / 2;
            config.max_mutation_size = new DataStorageSpec.IntKibibytesBound(half);
        }
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_9);
        try
        {
            HintsDescriptor descriptor = new HintsDescriptor(host, 1790300000000L);
            if (descriptor.version != HintsDescriptor.VERSION_30)
                throw new IllegalStateException("hints version " + descriptor.version + " in the DSE_6_9 mode");
            TableMetadata table = TableMetadata.builder("ks", "t")
                                               .partitioner(Murmur3Partitioner.instance)
                                               .addPartitionKeyColumn("k", Int32Type.instance)
                                               .addRegularColumn("v", UTF8Type.instance)
                                               .build();
            ByteBuffer buffer = ByteBuffer.allocateDirect(256 * 1024);
            try (HintsWriter writer = HintsWriter.create(new File(directory), descriptor);
                 HintsWriter.Session session = writer.newSession(buffer))
            {
                for (int k = 0; k < count; k++)
                {
                    PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(table, k).timestamp(1000);
                    builder.row().add("v", "v" + k);
                    session.append(Hint.create(builder.buildAsMutation(), 1790300000000L + k));
                }
            }
            finally
            {
                FileUtils.clean(buffer);
            }
            return directory.resolve(descriptor.fileName());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }
}
