/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

/** A leader whose clock and randomness the test sets. */
final class FixedValueSource implements LeaderValueSource {

    long clockMillis = 1_800_000_000_000L;
    private int seeds;
    int reads;

    @Override
    public long clockMillis() {
        reads++;
        return clockMillis;
    }

    /** A different, reproducible seed on every call. */
    @Override
    public byte[] seed() {
        reads++;
        byte[] seed = new byte[SEED_BYTES];
        seed[0] = (byte) ++seeds;
        seed[SEED_BYTES - 1] = 0x5a;
        return seed;
    }
}
