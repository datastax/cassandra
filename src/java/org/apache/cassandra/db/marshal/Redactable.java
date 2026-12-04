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

package org.apache.cassandra.db.marshal;

/**
 * An object that can contain sensitive data, such as user-provided values, and that can present itself either
 * in clear or with that data redacted.
 * <p>
 * Implementations should not redact anything when asked for {@link Redaction#NONE}, and should not leak any
 * sensitive data when asked for {@link Redaction#REDACT}.
 *
 * @see Redaction
 */
public interface Redactable
{
    /**
     * @param redaction whether the sensitive data should be redacted
     * @return the string representation of this object, with or without its sensitive data
     */
    String toString(Redaction redaction);
}
