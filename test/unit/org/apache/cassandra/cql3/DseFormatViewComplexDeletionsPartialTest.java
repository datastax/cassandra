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


package org.apache.cassandra.cql3;

import org.junit.Test;

import org.apache.cassandra.db.view.DseFormatViews;

/**
 * The tests of {@link ViewComplexDeletionsPartialTest} on views in DSE's format, including those of out-of-order
 * deletions of unselected columns, which views of this release's format don't pass (CASSANDRA-11500).
 */
public class DseFormatViewComplexDeletionsPartialTest extends ViewComplexDeletionsPartialTest
{
    @Override
    protected String createView(String viewName, String query)
    {
        String view = super.createView(viewName, query);
        DseFormatViews.toDseFormat(KEYSPACE, view);
        return view;
    }

    @Test
    @Override
    public void testPartialDeleteUnselectedColumnWithFlush() throws Throwable
    {
        super.testPartialDeleteUnselectedColumnWithFlush();
    }

    @Test
    @Override
    public void testPartialDeleteUnselectedColumnWithoutFlush() throws Throwable
    {
        super.testPartialDeleteUnselectedColumnWithoutFlush();
    }
}
