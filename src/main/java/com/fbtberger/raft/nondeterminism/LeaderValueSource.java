/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import java.security.SecureRandom;
import java.time.Clock;
import java.util.Objects;

/**
 * Where the leader gets the two things no replica may compute for itself: the
 * time and randomness.
 *
 * <p>This is the single non-deterministic input of the whole mechanism. It is
 * read in exactly one place -- {@link ValueIssuerStateMachine#prepare}, on the
 * leader, before the issue command enters the log -- and what it returns is
 * replicated, not recomputed. Tests replace it to make a run reproducible.
 */
public interface LeaderValueSource {

    /** Length of the seed every stamp carries. */
    int SEED_BYTES = 32;

    /** @return the leader's wall clock, in milliseconds since the epoch */
    long clockMillis();

    /** @return {@value #SEED_BYTES} fresh random bytes */
    byte[] seed();

    /** The system clock and a {@link SecureRandom}. */
    static LeaderValueSource system() {
        return of(Clock.systemUTC(), new SecureRandom());
    }

    /** A source over the given clock and random generator. */
    static LeaderValueSource of(Clock clock, SecureRandom random) {
        Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(random, "random");
        return new LeaderValueSource() {
            @Override
            public long clockMillis() {
                return clock.millis();
            }

            @Override
            public byte[] seed() {
                byte[] seed = new byte[SEED_BYTES];
                random.nextBytes(seed);
                return seed;
            }
        };
    }
}
