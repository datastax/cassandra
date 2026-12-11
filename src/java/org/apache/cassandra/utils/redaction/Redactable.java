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

package org.apache.cassandra.utils.redaction;

/// An object that can contain sensitive data, such as user-provided values, and that can present itself either in
/// clear or with that data redacted.
///
/// Implementations should not redact anything when asked for [Redaction#NONE], and should not leak any sensitive data
/// when asked for [Redaction#REDACT].
///
/// Implementations should also override the no-argument [Object#toString()] method as `final`, delegating to
/// [#toString(Redaction)] with [Redaction#REDACT], so any string concatenation or logging of the object is safe by
/// default. This can't be enforced by the interface, but it is verified by `RedactableTest`.
///
/// @see Redaction
public interface Redactable
{
    /// @param redaction whether the sensitive data should be redacted
    /// @return the string representation of this object, with or without its sensitive data
    String toString(Redaction redaction);

    /// @param redaction whether the sensitive data should be redacted
    /// @param redactables a set of redactable objects
    /// @return the string representation of the objects
    static String toString(Redaction redaction, Iterable<? extends Redactable> redactables)
    {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (Redactable redactable : redactables)
        {
            if (!first)
                sb.append(", ");
            first = false;
            sb.append(redactable.toString(redaction));
        }
        return sb.append(']').toString();
    }
}
