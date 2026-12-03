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

package org.apache.cassandra.db.tries;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.utils.Hex;

/// Test utility that lists the positions of basic deletion-aware cursors, also for use outside the tries package.
public class BasicCursorWalks
{
    /// A position of a basic deletion-aware cursor with something to show, the path leading to it and what it has.
    public static class Step
    {
        public final byte[] path;
        public final boolean onReturnPath;
        public final boolean isDeletionBranchRoot;
        public final Object content;
        public final Object deletion;

        Step(byte[] path, boolean onReturnPath, boolean isDeletionBranchRoot, Object content, Object deletion)
        {
            this.path = path;
            this.onReturnPath = onReturnPath;
            this.isDeletionBranchRoot = isDeletionBranchRoot;
            this.content = content;
            this.deletion = deletion;
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof Step))
                return false;
            Step step = (Step) o;
            return onReturnPath == step.onReturnPath &&
                   isDeletionBranchRoot == step.isDeletionBranchRoot &&
                   Arrays.equals(path, step.path) &&
                   Objects.equals(content, step.content) &&
                   Objects.equals(deletion, step.deletion);
        }

        @Override
        public int hashCode()
        {
            return Arrays.hashCode(path);
        }

        @Override
        public String toString()
        {
            return Hex.bytesToHex(path) + (onReturnPath ? "↑" : "") + (isDeletionBranchRoot ? " BRANCH" : "") +
                   (content != null ? " " + content : "") + (deletion != null ? " DEL[" + deletion + "]" : "");
        }
    }

    /// Walks the given cursor to its end using `advance` and closes it. Returns the positions that have content, a
    /// deletion or mark a deletion branch root.
    public static List<Step> walk(BasicDeletionAwareCursor<?, ?> cursor)
    {
        return walk(cursor, false);
    }

    /// As [#walk(BasicDeletionAwareCursor)], using `advanceMultiple`.
    public static List<Step> walkMultiple(BasicDeletionAwareCursor<?, ?> cursor)
    {
        return walk(cursor, true);
    }

    private static List<Step> walk(BasicDeletionAwareCursor<?, ?> cursor, boolean multiple)
    {
        List<Step> steps = new ArrayList<>();
        PathTracker path = new PathTracker();
        try (cursor)
        {
            long position = cursor.encodedPosition();
            while (!Cursor.isExhausted(position))
            {
                path.moveTo(position);
                Object content = BasicCursor.content(cursor, position);
                Object deletion = BasicDeletionAwareCursor.deletion(cursor, position);
                boolean isDeletionBranchRoot = BasicDeletionAwareCursor.isDeletionBranchRoot(position);
                if (content != null || deletion != null || isDeletionBranchRoot)
                    steps.add(new Step(path.getTrimmedPathBytes(),
                                       Cursor.isOnReturnPath(position),
                                       isDeletionBranchRoot,
                                       content,
                                       deletion));
                position = multiple ? cursor.advanceMultiple(path) : cursor.advance();
            }
        }
        return steps;
    }

    public static Step filterUnproductive(Step s, List<Step> data, boolean keepBranches)
    {
        boolean contentPreserved = TrieBackedRow.shouldPreserveContentWithoutChildren(s.content) || hasChildContent(s.path, data);
        boolean deletionPreserved = TrieBackedRow.shouldPreserveContentWithoutChildren(s.deletion) || hasChildDeletion(s.path, data);
        boolean reallyHasBranch = s.isDeletionBranchRoot && (keepBranches || hasChildDeletion(s.path, data));
        if (contentPreserved && deletionPreserved && s.isDeletionBranchRoot == reallyHasBranch)
            return s;
        Object newContent = contentPreserved ? s.content : null;
        Object newDeletion = deletionPreserved ? s.deletion : null;
        if (newContent != null || newDeletion != null)
            return new Step(s.path, s.onReturnPath, reallyHasBranch, newContent, newDeletion);
        else
            return null;
    }

    static boolean hasChildContent(byte[] prefix, List<Step> data)
    {
        for (Step s : data)
            if (s.path.length >= prefix.length && Arrays.equals(s.path, 0, prefix.length, prefix, 0, prefix.length))
                if (s.content != null && TrieBackedRow.shouldPreserveContentWithoutChildren(s.content))
                    return true;
        return false;
    }

    static boolean hasChildDeletion(byte[] prefix, List<Step> data)
    {
        for (Step s : data)
            if (s.path.length >= prefix.length && Arrays.equals(s.path, 0, prefix.length, prefix, 0, prefix.length))
                if (s.deletion != null && TrieBackedRow.shouldPreserveContentWithoutChildren(s.deletion))
                    return true;
        return false;
    }

    /// Tracks the path of the cursor from the positions it reports and the bytes `advanceMultiple` gives.
    private static class PathTracker extends TriePathReconstructor
    {
        void moveTo(long position)
        {
            int depth = Cursor.depth(position);
            // The bytes given by advanceMultiple, if any, lead to the parent of the new position.
            assert keyPos <= Math.max(depth - 1, 0) || keyPos >= depth : "Unexpected path length " + keyPos + " at " + Cursor.toString(position);
            if (depth >= 0)
                resetPathLength(Math.max(depth - 1, 0));
            if (depth > 0)
                addPathByte(Cursor.incomingTransition(position));
        }
    }
}
