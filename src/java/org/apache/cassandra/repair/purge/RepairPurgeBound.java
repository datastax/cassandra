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

package org.apache.cassandra.repair.purge;

import org.apache.cassandra.dht.Token;

/**
 * The limit successful full repairs place on purging deletions: a deletion on a token may be purged only if its local
 * deletion time is earlier than {@link #coveredBefore} of that token.
 * <p>
 * A bound is {@link #UNRESTRICTED}, {@link #NOTHING_COVERED} or the effective view of a {@link RepairPurgeHistory} for
 * the current ring, see {@link TableRepairPurgeHistory#effective}.
 */
public interface RepairPurgeBound
{
    /**
     * Places no limit on purging.
     */
    RepairPurgeBound UNRESTRICTED = new RepairPurgeBound()
    {
        @Override
        public long coveredBefore(Token token)
        {
            return Long.MAX_VALUE;
        }

        @Override
        public long minCoveredBefore(Token first, Token last)
        {
            return Long.MAX_VALUE;
        }

        @Override
        public long minCoveredBefore()
        {
            return Long.MAX_VALUE;
        }
    };

    /**
     * Lets nothing be purged, as if no repair had covered any token.
     */
    RepairPurgeBound NOTHING_COVERED = new RepairPurgeBound()
    {
        @Override
        public long coveredBefore(Token token)
        {
            return RepairPurgeHistory.NEVER;
        }

        @Override
        public long minCoveredBefore(Token first, Token last)
        {
            return RepairPurgeHistory.NEVER;
        }

        @Override
        public long minCoveredBefore()
        {
            return RepairPurgeHistory.NEVER;
        }
    };

    /**
     * @return the time, in seconds, before which deletions on {@code token} were covered by a successful full repair,
     * or {@link RepairPurgeHistory#NEVER} if no such repair covers the token or this node does not replicate it
     */
    long coveredBefore(Token token);

    /**
     * For whole-sstable decisions: an sstable holds data of the ranges this node does not replicate only until cleanup.
     *
     * @return the minimum {@link #coveredBefore} over the tokens from {@code first} to {@code last}, both inclusive,
     * that this node replicates or is to replicate, or {@code Long.MAX_VALUE} if there is none; a token in the middle of
     * a topology change counts as not covered if it is one of those. The span wraps past the end of the ring if
     * {@code first} is greater than {@code last}.
     */
    long minCoveredBefore(Token first, Token last);

    /**
     * For the table's metric, which shows whether repairs still advance what this node may purge.
     *
     * @return {@link #minCoveredBefore(Token, Token)} over the whole ring
     */
    long minCoveredBefore();
}
