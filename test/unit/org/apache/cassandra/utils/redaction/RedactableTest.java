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

import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import org.assertj.core.api.Assertions;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.reflections.Reflections;
import org.reflections.scanners.Scanners;
import org.reflections.util.ConfigurationBuilder;

import static org.apache.cassandra.utils.FBUtilities.ASM_BYTECODE_VERSION;

/// Verifies that all the concrete implementations of [Redactable] follow the convention for their no-argument
/// [Object#toString()] method, which is what gets called when the object is concatenated into a string or passed to a
/// logger, so it should always be safe. The convention is:
///
/// - The method is `final` (or declared in a `final` class), so subclasses can't override it to bypass redaction. The
///   interface can't enforce this, since it can't define default methods for the methods of [Object].
/// - The method redacts, by delegating with [Redaction#REDACT]. This is checked structurally on the bytecode,
///   verifying that the method reads `Redaction.REDACT` and never `Redaction.NONE`. It is not a proof that the delegate
///   actually redacts, which is covered by the behavioral tests, but it detects the most likely mistakes.
public class RedactableTest
{
    @Test
    public void testToStringIsFinalAndNotInherited() throws Exception
    {
        Reflections reflections = new Reflections(new ConfigurationBuilder().forPackage("org.apache.cassandra")
                                                                            .setScanners(Scanners.SubTypes)
                                                                            .setExpandSuperTypes(true));
        Set<Class<? extends Redactable>> implementations = reflections.getSubTypesOf(Redactable.class);

        List<String> offenders = new ArrayList<>();
        for (Class<?> clazz : implementations)
        {
            // interfaces can't define a final toString(), and the implementations will be checked on their own
            if (clazz.isInterface())
                continue;

            // anonymous and synthetic classes can't be extended, and they are typically ad-hoc lambda-like implementations
            if (clazz.isAnonymousClass() || clazz.isSynthetic())
                continue;

            Method toString = clazz.getMethod("toString");
            Class<?> declaringClass = toString.getDeclaringClass();

            // abstract classes can leave toString() to their concrete subclasses, which are checked on their own
            if (declaringClass == Object.class && Modifier.isAbstract(clazz.getModifiers()))
                continue;

            if (declaringClass == Object.class)
            {
                offenders.add(clazz.getName() + " doesn't override toString()");
                continue;
            }

            if (!Modifier.isFinal(toString.getModifiers()) && !Modifier.isFinal(declaringClass.getModifiers()))
            {
                offenders.add(clazz.getName() + " has a non-final toString(), declared in " + declaringClass.getName());
                continue;
            }

            if (!usesRedactionConstant(declaringClass, "REDACT") || usesRedactionConstant(declaringClass, "NONE"))
                offenders.add(clazz.getName() + " has a toString() that doesn't redact, declared in " + declaringClass.getName());
        }

        Assertions.assertThat(offenders.stream().sorted().collect(Collectors.toList()))
                  .as("All implementations of Redactable should have a final toString() method that redacts, " +
                      "for example: public final String toString() { return toString(Redaction.REDACT); }")
                  .isEmpty();
    }

    /// Checks whether the bytecode of the no-argument `toString()` method declared by the specified class reads the
    /// specified constant of [Redaction]. This is a structural check that verifies that the method is implemented by
    /// delegating to some redacting method with a hard-coded [Redaction], which isn't a proof that the delegate
    /// actually redacts, but it detects the most likely mistakes.
    ///
    /// @return whether the method reads the constant
    private static boolean usesRedactionConstant(Class<?> clazz, String constant) throws Exception
    {
        String redactionClass = Redaction.class.getName().replace('.', '/');
        boolean[] found = new boolean[1];

        try (InputStream in = clazz.getClassLoader().getResourceAsStream(clazz.getName().replace('.', '/') + ".class"))
        {
            Assertions.assertThat(in).as("class file of %s", clazz).isNotNull();
            new ClassReader(in).accept(new ClassVisitor(ASM_BYTECODE_VERSION)
            {
                @Override
                public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions)
                {
                    if (!name.equals("toString") || !descriptor.equals("()Ljava/lang/String;"))
                        return null;

                    return new MethodVisitor(ASM_BYTECODE_VERSION)
                    {
                        @Override
                        public void visitFieldInsn(int opcode, String owner, String fieldName, String fieldDescriptor)
                        {
                            if (opcode == Opcodes.GETSTATIC && owner.equals(redactionClass) && fieldName.equals(constant))
                                found[0] = true;
                        }
                    };
                }
            }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
        }

        return found[0];
    }
}
