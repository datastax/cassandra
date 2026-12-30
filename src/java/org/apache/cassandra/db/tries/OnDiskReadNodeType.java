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

package org.apache.cassandra.db.tries;

import org.apache.cassandra.db.tries.BasicCursor.TransitionsReceiver;

/**
 * Enum representing different types of trie nodes for reading from disk.
 * Each enum constant implements the logic for deserializing and traversing its specific node type.
 */
enum OnDiskReadNodeType
{
    LEAF
    {
        @Override
        public void load(OnDiskCursor<?> state)
        {
            if (state.currentFullNodePostCodePos != state.postCodePos)
                throw OnDiskCursor.corrupt("chained prefix to leaf nodes at " + state.currentFullNodePostCodePos);

            // Note: This takes advantage of the fact that leaf codes are 00llllll, which reads correctly as a
            // varint length.
            presentLeaf(state, false, state.postCodePos + 1);
       }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            return OnDiskCursor.NO_CHILD;
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            return OnDiskCursor.NO_CHILD;
        }

        @Override
        public <T> T getContent(OnDiskCursor<T> state, Direction direction, int nodeCode, long postCodePos)
        {
            return state.readContentAtPos(postCodePos + 1);
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            return OnDiskCursor.NO_CHILD;
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            return "Leaf: " + state.content;
        }
    },

    CHAIN
    {
        private static final int CHAIN_LENGTH_MASK = 63;

        private int length(int nodeCode)
        {
            return (nodeCode & CHAIN_LENGTH_MASK) + 1;
        }

        @Override
        public void load(OnDiskCursor<?> state)
        {
        }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            return descend(state, state.readByteBefore(state.postCodePos));
        }

        /// Descend with the chain's next byte, onto the rest of the chain, or onto the node it leads to after its last.
        private long descend(OnDiskCursor<?> state, int nextByte)
        {
            long nextPos = Cursor.positionForDescentWithByte(state.currentEncodedPosition, nextByte);
            if (length(state.nodeCode) > 1)
                return state.descendInto(nextPos, state.postCodePos - 1, state.nodeCode - 1);
            else
                return state.descendInto(nextPos, state.postCodePos - 1);
        }

        @Override
        public long advanceMultiple(OnDiskCursor<?> state, TransitionsReceiver receiver)
        {
            int length = length(state.nodeCode);
            long nextBytePos = state.postCodePos;
            int skippedBytes = length - 1;
            long encodedPosition = state.currentEncodedPosition;
            if (skippedBytes > 0)
            {
                if (receiver != null)
                {
                    while (length > 1)
                    {
                        int nextByte = state.readByteBefore(nextBytePos);
                        receiver.addPathByte(nextByte);
                        --nextBytePos;
                        --length;
                    }
                }
                else
                    nextBytePos -= skippedBytes;

                encodedPosition += Cursor.DEPTH_ADJUSTMENT_ONE * skippedBytes;
            }
            int nextByte = state.readByteBefore(nextBytePos);
            long nextPos = Cursor.positionForDescentWithByte(encodedPosition, nextByte);

            return state.descendInto(nextPos, nextBytePos - 1);
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            int nextByte = state.readByteBefore(state.postCodePos);
            if (Cursor.direction(state.currentEncodedPosition).lt(nextByte, transition))
                return OnDiskCursor.NO_CHILD;

            return descend(state, nextByte);
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            int length = length(nodeCode);
            return postCodePos - length;
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            String s = "Chain: ";
            int length = length(state.nodeCode);
            for (int i = 0; i < length; ++i)
                s += String.format("%02x", state.readByteBefore(state.postCodePos - i));
            return s + " --> " + (state.postCodePos - length);
        }
    },

    SPARSE
    {
        private int length(int nodeCode)
        {
            return ((nodeCode >> 2) & 0b11111) + 2;
        }

        private int bytes(int nodeCode)
        {
            return (nodeCode & 0b11) + 1;
        }

        private int index(long implData)
        {
            return (int) implData;
        }

        private long base(long postCodePos, int length, int bytes)
        {
            return postCodePos - (length + (length - 1) * bytes);
        }

        // The transitions and pointers are listed starting with the child closest to the node, which is the first or
        // the last one (see OnDiskCursor.ChildOrder). The index of a child is its place in that list, and the list
        // is taken in the cursor's `childIndexDirection` to give the children in the order of the walk.

        @Override
        public void load(OnDiskCursor<?> state)
        {
            state.nodeImplData = state.childIndexDirection.select(0, length(state.nodeCode) - 1);
        }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            int currIndex = index(state.nodeImplData);
            int length = length(state.nodeCode);
            long nextPosition = encodedPositionForChild(state, currIndex);

            return descendToChild(state, currIndex, length, nextPosition);
        }

        private long descendToChild(OnDiskCursor<?> state, int currIndex, int length, long nextPosition)
        {
            Direction indexDirection = state.childIndexDirection;
            int nextIndex = currIndex + indexDirection.increase;
            long postCodePos = state.postCodePos;
            int nodeCode = state.nodeCode;
            if (indexDirection.inLoop(nextIndex, 0, length - 1))
                state.addBacktrack(postCodePos, nodeCode, nextIndex);
            return state.descendInto(nextPosition, child(state, postCodePos, nodeCode, length, currIndex));
        }

        private long child(OnDiskCursor<?> state, long postCodePos, int nodeCode, int length, int index)
        {
            int bytes = bytes(nodeCode);
            long base = base(postCodePos, length, bytes);
            return OnDiskCursor.checkChild(base - state.readSizedIntImplicit0(postCodePos - length, index, bytes), base);
        }

        private long encodedPositionForChild(OnDiskCursor<?> state, int index)
        {
            int nextByte = state.readByteBefore(state.postCodePos - index);
            return Cursor.positionForDescentWithByte(state.currentEncodedPosition, nextByte);
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            Direction direction = Cursor.direction(state.currentEncodedPosition);
            Direction indexDirection = state.childIndexDirection;
            int currIndex = index(state.nodeImplData);
            int length = length(state.nodeCode);
            while (direction.lt(state.readByteBefore(state.postCodePos - currIndex), transition))
            {
                currIndex += indexDirection.increase;
                if (!indexDirection.inLoop(currIndex, 0, length - 1))
                    return OnDiskCursor.NO_CHILD;
            }

            return descendToChild(state, currIndex, length, encodedPositionForChild(state, currIndex));
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            int length = length(nodeCode);
            return child(state, postCodePos, nodeCode, length, state.childOrder.indexDirection(direction).select(0, length - 1));
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            long postCodePos = state.postCodePos;
            int nodeCode = state.nodeCode;
            int length = length(nodeCode);
            int bytes = bytes(nodeCode);
            long base = base(postCodePos, length, bytes);
            String s = String.format("Sparse%d", bytes);
            for (int i = 0; i < length; ++i)
                s += String.format("\n%02x --> %d", state.readByteBefore(postCodePos - i),
                                   base - state.readSizedIntImplicit0(postCodePos - length, i, bytes));
            return s;
        }
    },

    DENSE
    {
        private int bytes(int nodeCode)
        {
            return (nodeCode & 0b111) + 1;
        }

        /// The writer marks an absent child with all-ones. `1L << bytes * 8` is not that for the
        /// widest pointer the three-bit size field permits, as the shift count is taken modulo 64.
        private long notPresent(int bytes)
        {
            return bytes == 8 ? -1L : (1L << bytes * 8) - 1;
        }

        // The pointers are listed starting with the child closest to the node, which is the first or the last one
        // (see OnDiskCursor.ChildOrder), with a place for every transition: the index of a child is its transition
        // if the first child is the closest, and the mirror image of it otherwise. As for the other types, the list
        // is taken in the cursor's `childIndexDirection` to give the children in the order of the walk.

        /// The index of the child for the given transition and, the mapping being its own inverse, the transition
        /// of the child at the given index.
        private int mirrorIfLastClosest(OnDiskCursor<?> state, int transitionOrIndex)
        {
            return state.childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST ? transitionOrIndex : 255 - transitionOrIndex;
        }

        @Override
        public void load(OnDiskCursor<?> state)
        {
            Direction indexDirection = state.childIndexDirection;
            state.nodeImplData = findNext(state, indexDirection, state.nodeCode, state.postCodePos, indexDirection.select(0, 255));
            if (!indexDirection.inLoop((int) state.nodeImplData, 0, 255))
                throw OnDiskCursor.corrupt("dense node with no children before position " + state.postCodePos);
        }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            return descendToChild(state, (int) state.nodeImplData);
        }

        private long descendToChild(OnDiskCursor<?> state, int index)
        {
            Direction indexDirection = state.childIndexDirection;
            long postCodePos = state.postCodePos;
            int nodeCode = state.nodeCode;
            int next = findNext(state, indexDirection, nodeCode, postCodePos, index + indexDirection.increase);
            if (indexDirection.inLoop(next, 0, 255))
                state.addBacktrack(postCodePos, nodeCode, next);
            long nextPosition = Cursor.positionForDescentWithByte(state.currentEncodedPosition, mirrorIfLastClosest(state, index));
            return state.descendInto(nextPosition, child(state, postCodePos, nodeCode, index));
        }

        private long child(OnDiskCursor<?> state, long postCodePos, int nodeCode, int index)
        {
            int bytes = bytes(nodeCode);
            long base = postCodePos - 256 * bytes;
            return OnDiskCursor.checkChild(base - state.readSizedInt(postCodePos - index * bytes, bytes), base);
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            Direction indexDirection = state.childIndexDirection;
            int index = mirrorIfLastClosest(state, transition);
            if (indexDirection.le(index, (int) state.nodeImplData))
                return advance(state);
            int currIndex = findNext(state, indexDirection, state.nodeCode, state.postCodePos, index);
            if (!indexDirection.inLoop(currIndex, 0, 255))
                return OnDiskCursor.NO_CHILD;
            return descendToChild(state, currIndex);
        }

        /// Find the first index at or after `index` in the given direction that has a child, or the
        /// out-of-range value the callers test for with [Direction#inLoop] if there is none. `index` can
        /// already be out of range, in which case nothing is read: the pointer array holds exactly 256
        /// entries, and the byte after it belongs to another node, or is past the end of the file if this
        /// is the root.
        private int findNext(OnDiskCursor<?> state, Direction indexDirection, int nodeCode, long postCodePos, int index)
        {
            int bytes = bytes(nodeCode);
            long notPresent = notPresent(bytes);
            while (indexDirection.inLoop(index, 0, 255))
            {
                long child = state.readSizedInt(postCodePos - index * bytes, bytes);
                if (child != notPresent)
                    break;

                index += indexDirection.increase;
            }

            return index;
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            Direction indexDirection = state.childOrder.indexDirection(direction);
            int index = findNext(state, indexDirection, nodeCode, postCodePos, indexDirection.select(0, 255));
            if (!indexDirection.inLoop(index, 0, 255))
                throw OnDiskCursor.corrupt("dense node with no children before position " + postCodePos);
            return child(state, postCodePos, nodeCode, index);
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            int bytes = bytes(state.nodeCode);
            long base = state.postCodePos - 256 * bytes;
            long notPresent = notPresent(bytes);
            StringBuilder s = new StringBuilder(String.format("Dense%d", bytes));
            for (int i = 0; i < 256; ++i)
            {
                long child = state.readSizedInt(state.postCodePos - mirrorIfLastClosest(state, i) * bytes, bytes);
                if (child != notPresent)
                    s.append(String.format("\n%02x --> %d", i, base - child));
            }
            return s.toString();
        }
    },

    BITMAP
    {
        private int transition(OnDiskCursor<?> state)
        {
            return (int) state.nodeImplData & 0xFF;
        }

        private int childIndex(OnDiskCursor<?> state)
        {
            return (int) (state.nodeImplData >> 8) & 0xFF;
        }

        /// The number of children. This can be all 256: a bitmap node is smaller than a dense one with a child for
        /// every transition when the latter needs wider pointers (see [OnDiskWriteNodeType#selectChildrenType]).
        private int length(OnDiskCursor<?> state)
        {
            return (int) (state.nodeImplData >> 16) & 0x1FF;
        }

        private int bytes(int nodeCode)
        {
            return (nodeCode & 0b111) + 1;
        }

        private long encode(int transition, int childIndex, int length)
        {
            return transition | (childIndex << 8) | (length << 16);
        }

        // The pointers are listed starting with the child closest to the node, which is the first or the last one
        // (see OnDiskCursor.ChildOrder). The index of a child is its place in that list, and the list is taken in
        // the cursor's `childIndexDirection` to give the children in the order of the walk.

        /// The index of the child that has the given number of children before it.
        private int childIndex(OnDiskCursor<?> state, int childrenBefore, int length)
        {
            return state.childOrder == OnDiskCursor.ChildOrder.FIRST_CLOSEST ? childrenBefore : length - 1 - childrenBefore;
        }

        @Override
        public void load(OnDiskCursor<?> state)
        {
            Direction direction = Cursor.direction(state.currentEncodedPosition);
            int length = cardinality(state, state.postCodePos, 256);
            if (length == 0)
                throw OnDiskCursor.corrupt("bitmap node with no children before position " + state.postCodePos);
            state.nodeImplData = encode(findNextEntry(state,
                                                      state.postCodePos,
                                                      direction,
                                                      direction.select(0, 255)),
                                        state.childIndexDirection.select(0, length - 1),
                                        length);
        }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            return descendToChild(state, Cursor.direction(state.currentEncodedPosition), transition(state), childIndex(state));
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            Direction direction = Cursor.direction(state.currentEncodedPosition);
            if (direction.le(transition, transition(state)))
                return advance(state);

            int currTransition = findNextEntry(state, state.postCodePos, direction, transition);
            if (!direction.inLoop(currTransition, 0, 255))
                return OnDiskCursor.NO_CHILD;
            int currIndex = childIndex(state, cardinality(state, state.postCodePos, currTransition), length(state));
            return descendToChild(state, direction, currTransition, currIndex);
        }

        private long descendToChild(OnDiskCursor<?> state, Direction direction, int currTransition, int currIndex)
        {
            long postCodePos = state.postCodePos;
            int nextTransition = findNextEntry(state, postCodePos, direction, currTransition + direction.increase);
            int length = length(state);
            if (direction.inLoop(nextTransition, 0, 255))
                state.addBacktrack(postCodePos, state.nodeCode, encode(nextTransition, currIndex + state.childIndexDirection.increase, length));
            return state.descendInto(Cursor.positionForDescentWithByte(state.currentEncodedPosition, currTransition),
                                     child(state, postCodePos, state.nodeCode, length, currIndex));
        }

        private long child(OnDiskCursor<?> state, long postCodePos, int nodeCode, int length, int index)
        {
            int bytes = bytes(nodeCode);
            long base = base(postCodePos, length, bytes);
            return OnDiskCursor.checkChild(base - state.readSizedIntImplicit0(postCodePos - 32, index, bytes), base);
        }

        private int cardinality(OnDiskCursor<?> state, long postCodePos, int upToIndex)
        {
            state.seekTo(postCodePos);
            int bits = 0;
            if (postCodePos - state.currentBufferOffset >= 32)
            {
                int i;
                for (i = 1; i <= upToIndex / 64; ++i)
                    bits += Long.bitCount(state.currentBuffer.getLong((int) (postCodePos - state.currentBufferOffset - i * 8)));
                int remainder = upToIndex % 64;
                if (remainder > 0)
                {
                    long l = state.currentBuffer.getLong((int) (postCodePos - state.currentBufferOffset - i * 8));
                    long mask = (1L << remainder) - 1;
                    bits += Long.bitCount(l & mask);
                }
            }
            else
            {
                int i;
                for (i = 0; i < upToIndex / 8; ++i)
                    bits += Integer.bitCount(state.readByteBefore(postCodePos - i));
                int remainder = upToIndex % 8;
                if (remainder > 0)
                {
                    int l = state.readByteBefore(postCodePos - i);
                    int mask = (1 << remainder) - 1;
                    bits += Integer.bitCount(l & mask);
                }
            }
            return bits;
        }

        /// Find the first transition at or after `start` in the given direction that is set in the bitmap, or
        /// the out-of-range value the callers test for with [Direction#inLoop] if there is none. `start` can
        /// already be out of range, in which case nothing is read: the bitmap is exactly 32 bytes and the
        /// byte below it is the top of the pointer array.
        private int findNextEntry(OnDiskCursor<?> state, long postCodePos, Direction direction, int start)
        {
            if (!direction.inLoop(start, 0, 255))
                return start;

            if (direction.isForward())
            {
                int i = start / 8;
                int remainder = start % 8;
                int b = state.readByteBefore(postCodePos - i);
                int mask = ~((1 << remainder) - 1);
                b &= mask;
                while (true)
                {
                    int bits = Integer.numberOfTrailingZeros(b);
                    if (bits < 8)
                        return i * 8 + bits;
                    if (++i == 256 / 8)
                        return 256;
                    b = state.readByteBefore(postCodePos - i);
                }
            }
            else
            {
                int i = start / 8;
                int remainder = start % 8;
                int b = state.readByteBefore(postCodePos - i);
                int mask = (1 << (remainder + 1)) - 1;
                b &= mask;
                while (true)
                {
                    int bits = Integer.numberOfLeadingZeros(b);
                    if (bits < 32)
                        return i * 8 + (31 - bits);
                    if (--i < 0)
                        return -1;
                    b = state.readByteBefore(postCodePos - i);
                }
            }
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            int length = cardinality(state, postCodePos, 256);
            if (length == 0)
                throw OnDiskCursor.corrupt("bitmap node with no children before position " + postCodePos);
            return child(state, postCodePos, nodeCode, length, state.childOrder.indexDirection(direction).select(0, length - 1));
        }

        private long base(long postCodePos, int length, int bytes)
        {
            return postCodePos - 32 - (length - 1) * bytes;
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            int bytes = bytes(state.nodeCode);
            long postCodePos = state.postCodePos;
            int length = cardinality(state, postCodePos, 256);
            long base = base(postCodePos, length, bytes);
            StringBuilder s = new StringBuilder(String.format("Bitmap%d", bytes));
            
            // Read the bitmap (32 bytes = 256 bits)
            state.seekTo(postCodePos);
            int childrenBefore = 0;
            for (int byteIdx = 0; byteIdx < 32; ++byteIdx)
            {
                int bitmapByte = state.readByteBefore(postCodePos - byteIdx);
                for (int bitIdx = 0; bitIdx < 8; ++bitIdx)
                {
                    if ((bitmapByte & (1 << bitIdx)) != 0)
                    {
                        int transition = byteIdx * 8 + bitIdx;
                        long childDelta = state.readSizedIntImplicit0(postCodePos - 32, childIndex(state, childrenBefore, length), bytes);
                        s.append(String.format("\n%02x --> %d", transition, base - childDelta));
                        childrenBefore++;
                    }
                }
            }
            return s.toString();
        }
    },

    PREFIX
    {
        @Override
        public void load(OnDiskCursor<?> state)
        {
            if (state.currentFullNodePostCodePos != state.postCodePos)
                throw OnDiskCursor.corrupt("chained prefix nodes at " + state.currentFullNodePostCodePos);
            long currentPos = state.postCodePos;
            int nodeCode = state.nodeCode;
            boolean hasAscent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
            boolean hasDescent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0;
            boolean hasChild = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
            // The writer only emits this code for content; with neither flag it is reserved for backtrack entries.
            if (!hasAscent && !hasDescent)
                throw OnDiskCursor.corrupt("prefix node " + nodeCode + " with no content before position " + currentPos);
            state.nodeImplData = -1;

            switch (state.contentStyle)
            {
                case UNORDERED:
                    currentPos = loadUnordered(state, hasDescent, hasAscent, hasChild, currentPos);
                    break;
                case ORDERED:
                    currentPos = loadOrdered(state, hasDescent, hasAscent, hasChild, currentPos);
                    break;
                case RANGE:
                    currentPos = loadRange(state, hasDescent, hasAscent, hasChild, currentPos);
                    break;
                case ALTERNATE_BRANCH:
                    currentPos = loadWithBranchPointer(state, hasDescent, hasAscent, hasChild, currentPos);
                    break;
            }

            if (hasChild)
                state.descendPostPrefix(currentPos);
            else
                state.descendPostPrefixToEmpty(); // no children
        }

        long loadUnordered(OnDiskCursor<?> state, boolean hasDescent, boolean hasAscent, boolean hasChild, long currentPos)
        {
            if (!hasDescent || hasAscent)
                throw OnDiskCursor.corrupt("unordered prefix node with invalid flags descent " + hasDescent + " ascent " + hasAscent);

            return state.getContentAtPos(currentPos);
        }

        long loadOrdered(OnDiskCursor<?> state, boolean hasDescent, boolean hasAscent, boolean hasChild, long currentPos)
        {
            if (!hasDescent || hasAscent)
                throw OnDiskCursor.corrupt("ordered prefix node with invalid flags descent " + hasDescent + " ascent " + hasAscent);

            if (!hasChild)
                return presentLeaf(state, false, currentPos);

            if (state.swapContentSides)
                return addBacktrackAndMaybeAdvanceOver(state, currentPos, hasChild);
            else
                return state.getContentAtPos(currentPos);
        }

        long loadRange(OnDiskCursor<?> state, boolean hasDescent, boolean hasAscent, boolean hasChild, long currentPos)
        {
            if (!hasChild && !(hasAscent && hasDescent))
                return presentLeaf(state, hasAscent, currentPos);

            if (state.swapContentSides)
            {
                if (hasDescent)
                    currentPos = addBacktrackAndMaybeAdvanceOver(state, currentPos, hasChild || hasAscent);
                if (hasAscent)
                    currentPos = state.getContentAtPos(currentPos);
            }
            else
            {
                if (hasDescent)
                    currentPos = state.getContentAtPos(currentPos);
                if (hasAscent)
                    currentPos = addBacktrackAndMaybeAdvanceOver(state, currentPos, hasChild);
            }
            return currentPos;
        }

        /// [#load] for a node whose ascent slot holds an alternate-branch pointer, not content to present on the return
        /// path: flag it on the position and step over its bytes. The branch is read on demand, by
        /// [OnDiskCursor#alternateBranch]. The live trie of a deletion-aware trie is never written ordered, so the two sides are
        /// never swapped here.
        private long loadWithBranchPointer(OnDiskCursor<?> state, boolean hasDescent, boolean hasAscent, boolean hasChild, long currentPos)
        {
            if (hasAscent)
                state.currentEncodedPosition |= Cursor.MAY_HAVE_DELETION_BRANCH_BIT;
            if (hasDescent)
                currentPos = state.getContentAtPos(currentPos);
            return maybeSkipOverContent(state, currentPos, hasAscent);
        }

        private long addBacktrackAndMaybeAdvanceOver(OnDiskCursor<?> state, long currentPos, boolean shouldAdvanceOverContent)
        {
            // Make up a node on the return path; its advance or skipTo will be called
            addReturnPathBacktrack(state, currentPos);
            return maybeSkipOverContent(state, currentPos, shouldAdvanceOverContent);
        }

        // Because load() always moves on to the post-prefix part, the advance and skipTo methods below are only called
        // by backtracking to present return-path content.

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            state.getContentAtPos(state.postCodePos);
            state.descendPostPrefixToEmpty(); // no further children
            // The return-path position was saved before the content above was read, so re-apply the content flag.
            long position = state.nodeImplData;
            if (state.content != null)
                position |= Cursor.MAY_HAVE_CONTENT_BIT;
            return state.currentEncodedPosition = position;
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            // The only child of a return-path entry is the return path it presents, held in nodeImplData. Its
            // transition may be before the target's, in which case there is nothing here for the skip.
            long returnPathPosition = state.nodeImplData;
            if (Cursor.direction(returnPathPosition).lt(Cursor.incomingTransition(returnPathPosition), transition))
                return OnDiskCursor.NO_CHILD;
            return advance(state);
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            boolean hasChild = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
            if (!hasChild)
                return OnDiskCursor.NO_CHILD;
            boolean hasAscent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
            boolean hasDescent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0;
            long pos = postCodePos;
            pos = maybeSkipOverContent(state, pos, hasDescent);
            pos = maybeSkipOverContent(state, pos, hasAscent);
            return pos;
        }

        @Override
        public long getAlternateBranch(OnDiskCursor<?> state, int nodeCode, long postCodePos)
        {
            if ((nodeCode & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) == 0)
                return OnDiskCursor.NO_CHILD;
            long pos = maybeSkipOverContent(state, postCodePos,
                                            (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0);
            int vintlen = state.readVIntLength(pos);
            int len = state.readContentLength(pos, vintlen);
            // These bytes can be a corrupt commit-log record; a width readSizedInt cannot hold would make it return a
            // wrong value, so reject it the way readContentLength rejects an impossible length.
            if (len > 8)
                throw OnDiskCursor.corrupt("alternate branch pointer of " + len + " bytes before position " + pos);
            // The pointer is a delta back from the start of the slot, and an empty slot is the delta 0 of a node whose
            // branch ends where it starts. A branch takes at least one byte, so its root is above 0, and it is written
            // before the node, so its root is at or before the slot; anything else would have us seek to a position
            // that is not in the data, or read the node as its own branch. An eight-byte delta can read back negative.
            long slotStart = pos - vintlen - len;
            long delta = len > 0 ? state.readSizedInt(pos - vintlen, len) : 0;
            if (delta < 0 || delta >= slotStart)
                throw OnDiskCursor.corrupt("alternate branch pointer delta " + delta + " from position " + slotStart);
            // Only a node without children has the delta 0, however it is written: a node's children are written
            // between its branch and the node, and the first would be read as the branch.
            if (delta == 0 && (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0)
                throw OnDiskCursor.corrupt("alternate branch pointer delta 0 of a node with children, from position "
                                           + slotStart);
            return slotStart - delta;
        }

        @Override
        public <T> T getContent(OnDiskCursor<T> state, Direction direction, int nodeCode, long postCodePos)
        {
            boolean hasDescent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0;
            boolean hasChild = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
            // An alternate-branch pointer in the ascent slot is not content and must never be handed back as such.
            boolean hasAscent = state.contentStyle == OnDiskCursor.ContentStyle.RANGE
                                && (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
            long pos = postCodePos;
            if (direction.isForward())
            {
                if (hasDescent || hasAscent && !hasChild)
                    return state.readContentAtPos(pos);
            }
            else
            {
                if (hasAscent)
                {
                    pos = maybeSkipOverContent(state, pos, hasDescent);
                    return state.readContentAtPos(pos);
                }
                else if (hasDescent && !hasChild)
                    return state.readContentAtPos(pos);
            }
            return null;
        }

        @Override
        public String dump(OnDiskCursor state)
        {
            int nodeCode = state.nodeCode;
            boolean hasAscent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_ASCENT_CONTENT) != 0;
            boolean hasDescent = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_DESCENT_CONTENT) != 0;
            boolean hasChild = (nodeCode & OnDiskWriteNodeType.PREFIX_HAS_CHILD) != 0;
            Object saved = state.content;
            long savedPosition = state.currentEncodedPosition;
            String descentContent = "";
            long pos = state.postCodePos;
            if (hasDescent)
            {
                pos = state.getContentAtPos(pos);
                descentContent = "D[" + state.content + "]";
            }
            String ascentContent = "";
            if (hasAscent)
            {
                if (state.contentStyle == OnDiskCursor.ContentStyle.ALTERNATE_BRANCH)
                {
                    ascentContent = "alt: " + getAlternateBranch(state, nodeCode, state.postCodePos);
                    pos = maybeSkipOverContent(state, pos, true);
                }
                else
                {
                    pos = state.getContentAtPos(pos);
                    ascentContent = "A[" + state.content + "]";
                }
            }
            // getContentAtPos above also sets the content flag on the position; this method must not change state.
            state.content = saved;
            state.currentEncodedPosition = savedPosition;
            String children = hasChild ? " --> " + pos : "";
            return "Prefix: " + descentContent + ascentContent + children;
        }
    },
    RELAY
    {
        @Override
        public void load(OnDiskCursor<?> state)
        {
            // Immediately move to child node
            state.descendPostRelay(relayTarget(state, state.postCodePos, state.nodeCode));
        }

        /// The position of the node that the relay whose code `nodeCode` is just before `postCodePos + 1` stands for. A
        /// relay gives it as the distance from its own start to that node, in `bbb + 1` bytes.
        long relayTarget(OnDiskCursor<?> state, long postCodePos, int nodeCode)
        {
            int bytes = (nodeCode & 0b111) + 1;
            // The bytes being read can be corrupt (see readContentLength); do not let a bad pointer turn into an
            // arbitrary position to seek to. An eight-byte delta can read back negative.
            if (postCodePos < bytes)
                throw OnDiskCursor.corrupt("relay at position " + (postCodePos + 1) + " has no room for its pointer");
            long delta = state.readSizedInt(postCodePos, bytes);
            long target = postCodePos - bytes - delta;
            if (delta < 0 || target <= 0)
                throw OnDiskCursor.corrupt("relay at position " + (postCodePos + 1) + " points outside the data");
            return target;
        }

        @Override
        public long advance(OnDiskCursor<?> state)
        {
            throw new IllegalStateException("Requesting advance from RELAY node");
        }

        @Override
        public long skipTo(OnDiskCursor<?> state, int transition)
        {
            throw new IllegalStateException("Requesting advance from RELAY node");
        }

        @Override
        public String dump(OnDiskCursor<?> state)
        {
            return "Relay --> " + relayTarget(state, state.postCodePos, state.nodeCode);
        }

        @Override
        public long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos)
        {
            return relayTarget(state, postCodePos, nodeCode);
        }
    };

    // prefix with no content and no child is used for backtrack entry to return ascent-side content
    private static final int ASCENT_LEAF_CODE = OnDiskWriteNodeType.PREFIX_BITS;

    /// Record the content at `contentPos` to be presented on the return path of the cursor's current position, as a
    /// backtrack entry for a made-up [#PREFIX] node with no content and no child ([#ASCENT_LEAF_CODE]), which presents
    /// it when the walk comes back to it.
    ///
    /// Like the in-memory cursor, this stores the entry at the depth of the parent: on the parent's level the return
    /// path of a child is ordered after the descent into it and before the next sibling, which is what
    /// [OnDiskCursor#skipTo] relies on when the target is that return-path position. For the root the depth is -1.
    static void addReturnPathBacktrack(OnDiskCursor<?> state, long contentPos)
    {
        state.addBacktrack(Cursor.depth(state.currentEncodedPosition) - 1,
                           contentPos,
                           ASCENT_LEAF_CODE,
                           state.currentEncodedPosition | Cursor.ON_RETURN_PATH_BIT);
    }

    /// Whether a backtrack entry with the given node code is one [#addReturnPathBacktrack] recorded to present
    /// return-path content, rather than a node to come back to for its remaining children.
    static boolean isReturnPathEntry(int nodeCode)
    {
        return nodeCode == ASCENT_LEAF_CODE;
    }

    /// Abstract methods that each enum constant must implement for reading trie nodes from disk.
    ///
    /// [#load] sets the cursor up on the node it has just moved to, whose code and position the cursor has stored: it
    /// reads the content the node presents at its position and prepares what [#advance] and [#skipTo] need to move on.
    /// The only backtrack entry it may record is one for the node's return-path content ([#addReturnPathBacktrack]); a
    /// node records entries for its remaining children only as the walk descends into one of them. A range tail relies
    /// on this to find its root's return-path content on top of the stack before its first move.
    public abstract void load(OnDiskCursor<?> state);
    public abstract long advance(OnDiskCursor<?> state);
    public long advanceMultiple(OnDiskCursor<?> state, TransitionsReceiver receiver)
    {
        // only implemented by chain
        return advance(state);
    }
    /// Move to the first remaining child at or after the given transition, in the cursor's direction, and return its
    /// position, or the [OnDiskCursor#NO_CHILD] if there is none. Because a caller might request a position on the
    /// return path, the returned position may be before the position [OnDiskCursor#skipTo] is asked to advance to,
    /// but it may be necessary to descend into the child to store its return-path content as a backtrack entry.
    public abstract long skipTo(OnDiskCursor<?> state, int transition);
    public abstract String dump(OnDiskCursor<?> state);

    /// The position of the alternate branch whose pointer is in the ascent-side content slot of the node described by
    /// `nodeCode` and `postCodePos`, resolved from the delta stored there, or [OnDiskCursor#NO_CHILD] if it has none.
    /// Only PREFIX nodes can carry one.
    public long getAlternateBranch(OnDiskCursor<?> state, int nodeCode, long postCodePos)
    {
        return OnDiskCursor.NO_CHILD;
    }

    /// Used by readNearestContent in range tries; reads the content preceding the node in the given direction.
    public <T> T getContent(OnDiskCursor<T> state, Direction direction, int nodeCode, long postCodePos)
    {
        return null; // overridden by leaf and prefix
    }

    /// Return the position of the first child in the given direction of the node described by `nodeCode` and
    /// `postCodePos`; the child in question may be a no-transition one, such as the child of a prefix or relay node.
    /// This is used to descend to the nearest content of a branch and is called for nodes other than
    /// the one the cursor is positioned on, thus it must only use the passed node and never `state`'s own
    /// `nodeCode`/`postCodePos`.
    public abstract long getFirstChild(OnDiskCursor<?> state, Direction direction, int nodeCode, long postCodePos);

    /// Called to present leaf content on the return path. Because the leaf has no children, we can normally simply
    /// adjust its encoded position. However, if the root is a leaf we must present the forward root position separately,
    /// which this does by adding a backtrack position and returning true, to which the caller must respond by preparing
    /// no content.
    private static long presentLeaf(OnDiskCursor<?> state, boolean isAscentPathContent, long contentPos)
    {
        if (state.swapContentSides != isAscentPathContent)
        {
            if (Cursor.isRootPosition(state.currentEncodedPosition))
            {
                // Root content needs to be presented on the way back.
                addReturnPathBacktrack(state, contentPos);
                return contentPos;
            }
            state.currentEncodedPosition |= Cursor.ON_RETURN_PATH_BIT;
        }
        return state.getContentAtPos(contentPos);
    }

    /// Step back over the length-prefixed content item that ends at `currentPos` if `shouldAdvanceOverContent` is set.
    private static long maybeSkipOverContent(OnDiskCursor<?> state, long currentPos, boolean shouldAdvanceOverContent)
    {
        if (shouldAdvanceOverContent)
        {
            int vintlen = state.readVIntLength(currentPos);
            int len = state.readContentLength(currentPos, vintlen);
            currentPos -= vintlen + len;
        }
        return currentPos;
    }

    /// Array mapping node codes to their corresponding OnDiskReadNodeType enum constants.
    /// Note: Any changes to [OnDiskWriteNodeType#bits] must be reflected here.
    private static final OnDiskReadNodeType[] IMPLEMENTATIONS = new OnDiskReadNodeType[]
    {
        LEAF, LEAF, LEAF, LEAF, LEAF, LEAF, LEAF, LEAF,
        CHAIN, CHAIN, CHAIN, CHAIN, CHAIN, CHAIN, CHAIN, CHAIN,
        SPARSE, SPARSE, SPARSE, SPARSE, SPARSE, SPARSE, SPARSE, SPARSE,
        SPARSE, SPARSE, SPARSE, SPARSE, BITMAP, DENSE, PREFIX, RELAY
    };

    /// Selects the appropriate OnDiskReadNodeType based on the node code.
    static OnDiskReadNodeType selectNodeImpl(int nodeCode)
    {
        return IMPLEMENTATIONS[nodeCode >> 3];
    }
}
