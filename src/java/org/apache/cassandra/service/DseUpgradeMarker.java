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

package org.apache.cassandra.service;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The file that says "this node is part of an in-place upgrade from DataStax Enterprise that has not
 * been completed": {@code <metadata_directory>/dse-upgrade-in-progress}; its content names the DSE release.
 * <p>
 * The node writes it on its first start in a DSE mode. While it exists, a start outside the DSE modes is refused,
 * because DSE peers may still be in the cluster and a node without the mode cannot talk to them. The operator deletes
 * it once every node of the cluster runs this software, before dropping the mode.
 */
public final class DseUpgradeMarker
{
    public static final String FILE_NAME = "dse-upgrade-in-progress";

    private DseUpgradeMarker()
    {
    }

    public static Path path()
    {
        return DatabaseDescriptor.getMetadataDirectory().toPath().resolve(FILE_NAME);
    }

    /**
     * Whether the marker is present. A marker whose existence cannot be determined (for example the metadata
     * directory is not readable) counts as present, so that a start without the mode is refused rather than let
     * through.
     */
    public static boolean exists()
    {
        return !Files.notExists(path());
    }

    /**
     * Creates the marker if it is absent and syncs it and its directory to disk; returns true if this call created it.
     * Only the existence of the file matters: when its content cannot be written, the file is kept and the failure
     * is thrown. CREATE_NEW: of two concurrent callers only one creates it. Its content names {@code release}.
     */
    public static boolean writeIfAbsent(String release) throws IOException
    {
        Path path = path();
        Files.createDirectories(path.getParent());
        FileChannel channel;
        try
        {
            channel = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        }
        catch (FileAlreadyExistsException e)
        {
            return false;
        }

        try (FileChannel created = channel)
        {
            String content = release + " in-place upgrade in progress on this node since " + FBUtilities.now() +
                             " (" + FBUtilities.getBroadcastAddressAndPort() + "). Delete this file only after " +
                             "every node of the cluster runs this software, before restarting with " +
                             "storage_compatibility_mode: UPGRADING.\n";
            ByteBuffer bytes = ByteBuffer.wrap(content.getBytes(StandardCharsets.UTF_8));
            while (bytes.hasRemaining())
                created.write(bytes);
            SyncUtil.force(created, true);
        }
        finally
        {
            SyncUtil.trySyncDir(new File(path.getParent()));
        }
        return true;
    }
}
