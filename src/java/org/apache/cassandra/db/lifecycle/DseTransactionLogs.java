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

package org.apache.cassandra.db.lifecycle;

import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.TimeUUID;

/**
 * DSE 6 compatibility: the names and the remove records of the transaction logs written while the node, or a tool,
 * writes the sstables DSE 6 reads, so that DSE 6, after a rollback, completes a transaction this software left
 * unfinished. DSE 6 reads a log only with the name {@code <version>_txn_<type>_<id>.log} and refuses to start on a type
 * it does not know, so the type is always {@code compaction}: the records alone say which files a start deletes. The
 * time of a remove record includes the stats file, as DSE 6 requires. After the mode such a record is accepted only
 * while its time is still the latest of the sstable's files: leave the mode on a drained node.
 */
final class DseTransactionLogs
{
    private static final Logger logger = LoggerFactory.getLogger(DseTransactionLogs.class);

    /** The only type DSE 6 is given in a log name: it accepts it, and the type is only a label. */
    private static final String DSE_TYPE = "compaction";

    private DseTransactionLogs()
    {
    }

    /** {@code <version>_txn_compaction_<id>.log}. */
    static String fileName(Version version, TimeUUID id)
    {
        return StringUtils.join(version.toString(), LogFile.SEP,
                                "txn", LogFile.SEP,
                                DSE_TYPE, LogFile.SEP,
                                id.toString(), LogFile.EXT);
    }

    /**
     * Whether a remove record whose time is not that of the sstable's files without the stats file is one written in
     * this mode ({@link LogRecord#make(LogRecord.Type, org.apache.cassandra.io.sstable.SSTable)}): its time is the
     * latest of the files with the stats file (temporary files left out, as when it was written); or it lies between
     * the latest time of the other files and the stats file's, the stats file having been the newest file when the
     * record was written, and written again since (a level or repairedAt change racing with a shutdown, the reason
     * CASSANDRA-18119 left the stats file out of the records). Any other time is refused, as files restored after the
     * record would give.
     */
    static boolean isDse6RemoveRecord(LogRecord record, List<File> existingFiles)
    {
        long others = 0;
        long stats = 0;
        for (File file : existingFiles)
        {
            if (file.name().endsWith(Descriptor.TMP_EXT))
                continue;
            if (Descriptor.componentFromFile(file) == SSTableFormat.Components.STATS)
                stats = Math.max(stats, file.lastModified());
            else
                others = Math.max(others, file.lastModified());
        }
        long time = LogFile.truncateMillis(record.updateTime);
        if (time == LogFile.truncateMillis(Math.max(others, stats)))
        {
            logger.debug("Found a log record {} with updateTime based on the stats file, as DSE 6, and this software in DSE 6 " +
                         "compatibility mode, write it", record);
            return true;
        }
        if (LogFile.truncateMillis(others) < time && time < LogFile.truncateMillis(stats))
        {
            logger.debug("Found a log record {} with updateTime based on the stats file, which was written again since", record);
            return true;
        }
        return false;
    }
}
