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

package org.apache.cassandra.db.commitlog;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.InternodeCompatibilityMode;
import org.apache.cassandra.io.util.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The segments {@link CommitLog#isReplayedDseSegmentToDelete} selects for deletion after the replay at the start: only
 * in {@code DSE_6} mode, only a DSE segment (version 680), only when no mutation failed; in {@code DSE_5_1} mode, the
 * same for a segment of DSE 5.1 (version 6). The replay through the start-up path, the deletion and its log line are
 * in {@code DseCommitLogReplayTest}.
 */
public class DseReplayedSegmentTest
{
    private static final File DSE_SEGMENT = new File("CommitLog-680-1790248906231.log");
    private static final File OWN_SEGMENT = new File("CommitLog-7-1790248906232.log");
    /** A segment of DSE 5.1, which writes version 6, that of Cassandra 3.x. */
    private static final File DSE_51_SEGMENT = new File("CommitLog-6-1790248906234.log");

    private InternodeCompatibilityMode previous;

    @BeforeClass
    public static void initialize()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setUp()
    {
        previous = DatabaseDescriptor.getInternodeCompatibilityMode();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(previous);
    }

    @Test
    public void dse6ModeSelectsADseSegment()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_SEGMENT, false)).isTrue();
    }

    @Test
    public void noneModeSelectsNoSegment()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.NONE);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_SEGMENT, false)).isFalse();
    }

    @Test
    public void dse6ModeDoesNotSelectItsOwnSegments()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(OWN_SEGMENT, false)).isFalse();
    }

    @Test
    public void dse6ModeDoesNotSelectADseSegmentWithFailedMutations()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_6);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_SEGMENT, true)).isFalse();
    }

    @Test
    public void dse51ModeSelectsADse51Segment()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_51_SEGMENT, false)).isTrue();
    }

    @Test
    public void dse51ModeDoesNotSelectItsOwnSegmentsNorThoseOfDse6()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(OWN_SEGMENT, false)).isFalse();
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_SEGMENT, false)).isFalse();
    }

    @Test
    public void dse51ModeDoesNotSelectADse51SegmentWithFailedMutations()
    {
        DatabaseDescriptor.setInternodeCompatibilityMode(InternodeCompatibilityMode.DSE_5_1);
        assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_51_SEGMENT, true)).isFalse();
    }

    /** Version 6 is selected in DSE_5_1 mode only. */
    @Test
    public void theOtherModesDoNotSelectADse51Segment()
    {
        for (InternodeCompatibilityMode mode : InternodeCompatibilityMode.values())
        {
            if (mode.isDse51())
                continue;
            DatabaseDescriptor.setInternodeCompatibilityMode(mode);
            assertThat(CommitLog.isReplayedDseSegmentToDelete(DSE_51_SEGMENT, false)).as("%s", mode).isFalse();
        }
    }
}
