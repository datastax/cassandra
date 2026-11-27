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

/// A range cursor that can only walk the trie in order. See [BasicCursor].
///
/// Like [RangeCursor], this presents the boundaries of the ranges as content ([RangeState#isBoundary] is true for all
/// of it), and can stop on the return path of a node to place a boundary after the node's descendants. The state that
/// covers the positions between boundaries is not presented: a consumer that walks in order can take it from the
/// [RangeState#succedingState] of the preceding boundary.
///
/// @param <S> The range state type of the trie.
interface BasicRangeCursor<S extends RangeState<S>> extends BasicCursor<S>
{
}
