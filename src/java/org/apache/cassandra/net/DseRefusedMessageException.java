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

package org.apache.cassandra.net;

/**
 * A message of a DSE peer refused on purpose while it is read: the inbound handler answers it with a failure response
 * when the sender asked for one, and logs it at WARN at most once a minute instead of an ERROR with a stack trace.
 */
public final class DseRefusedMessageException extends IllegalStateException
{
    public DseRefusedMessageException(String message)
    {
        super(message);
    }
}
