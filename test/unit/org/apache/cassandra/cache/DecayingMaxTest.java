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
package org.apache.cassandra.cache;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class DecayingMaxTest
{
    @Test
    public void testConstructorRejectsFactorOutOfRange()
    {
        assertThrows(IllegalArgumentException.class, () -> new DecayingMax(0.0));
        assertThrows(IllegalArgumentException.class, () -> new DecayingMax(1.0));
        assertThrows(IllegalArgumentException.class, () -> new DecayingMax(-0.5));
        assertThrows(IllegalArgumentException.class, () -> new DecayingMax(1.5));
    }

    @Test
    public void testInitialValueIsZero()
    {
        assertEquals(0L, new DecayingMax(0.8).get());
    }

    @Test
    public void testHigherSampleWins()
    {
        DecayingMax decayingMax = new DecayingMax(0.8);
        decayingMax.update(100);
        assertEquals(100L, decayingMax.get());
        decayingMax.update(200);
        assertEquals(200L, decayingMax.get());
    }

    /**
     * Passing 0 repeatedly is a pure decay: the stored value just keeps getting multiplied by {@code factor}.
     */
    @Test
    public void testZeroSampleDecaysPreviousValue()
    {
        DecayingMax decayingMax = new DecayingMax(0.8);
        decayingMax.update(1000);
        assertEquals(1000L, decayingMax.get());

        decayingMax.update(0);
        assertEquals(800L, decayingMax.get());

        decayingMax.update(0);
        assertEquals(640L, decayingMax.get());

        decayingMax.update(0);
        assertEquals(512L, decayingMax.get());
    }

    /**
     * When a sample is lower than the previous peak, the watermark decays the headroom
     * {@code (prev - sample)} by {@code factor} rather than dropping immediately to the sample.
     */
    @Test
    public void testLowerSampleDecaysHeadroomTowardsSample()
    {
        DecayingMax decayingMax = new DecayingMax(0.8);
        decayingMax.update(200);
        assertEquals(200L, decayingMax.get());

        // sample = 100: new value = 100 + (200 - 100) * 0.8 = 180
        decayingMax.update(100);
        assertEquals(180L, decayingMax.get());

        // sample = 100 again: new value = 100 + (180 - 100) * 0.8 = 164
        decayingMax.update(100);
        assertEquals(164L, decayingMax.get());
    }

    @Test
    public void testSampleHigherThanCurrentWins()
    {
        DecayingMax decayingMax = new DecayingMax(0.8);
        decayingMax.update(200);
        decayingMax.update(100);
        assertEquals(180L, decayingMax.get());

        // Higher sample immediately resets the watermark to the new peak
        decayingMax.update(250);
        assertEquals(250L, decayingMax.get());
    }

    @Test
    public void testDifferentFactor()
    {
        DecayingMax decayingMax = new DecayingMax(0.5);
        decayingMax.update(1000);
        decayingMax.update(500);
        // 500 + (1000 - 500) * 0.5 = 750
        assertEquals(750L, decayingMax.get());

        decayingMax.update(500);
        // 500 + (750 - 500) * 0.5 = 625
        assertEquals(625L, decayingMax.get());
    }

    /**
     * Demonstrates the slow, geometric decay progression when the previous peak was 64
     * and the observed steady-state sample is 32 (with default factor = 0.8).
     * It tracks the excess headroom (prev - sample) decaying smoothly by 20% on each tick.
     */
    @Test
    public void testSlowDecayFrom64To32()
    {
        DecayingMax decayingMax = new DecayingMax(0.8);
        decayingMax.update(64);
        assertEquals(64L, decayingMax.get());

        // Each call with sample 32 shrinks the remaining headroom (prev - 32) by factor 0.8:
        // Tick 1: 32 + (64 - 32) * 0.8 = 32 + 25.6 = 57
        decayingMax.update(32);
        assertEquals(57L, decayingMax.get());

        // Tick 2: 32 + (57 - 32) * 0.8 = 32 + 20.0 = 52
        decayingMax.update(32);
        assertEquals(52L, decayingMax.get());

        // Tick 3: 32 + (52 - 32) * 0.8 = 32 + 16.0 = 48
        decayingMax.update(32);
        assertEquals(48L, decayingMax.get());

        // Count how many total ticks/calls are needed to fully decay from 64 down to 32:
        int ticks = 3;
        while (decayingMax.get() > 32)
        {
            decayingMax.update(32);
            ticks++;
        }

        assertEquals(32L, decayingMax.get());
        assertEquals(12, ticks);
    }
}
