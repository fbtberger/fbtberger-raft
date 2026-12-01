/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.nondeterminism.proto.IssueResult;
import com.fbtberger.raft.nondeterminism.proto.SequenceGrant;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.Objects;

/**
 * Counts issued values and refused issue commands in Micrometer.
 *
 * <ul>
 *   <li>{@code fbtberger.nondeterminism.issued}, tag {@code kind} =
 *       {@code timestamp | uuid | random | sequence} -- values issued</li>
 *   <li>{@code fbtberger.nondeterminism.refused}, tag {@code status} -- issue
 *       commands refused, by {@link IssueResult.Status}</li>
 * </ul>
 *
 * <p>Every node counts what it applies, so the counters of all nodes agree once
 * they have applied the same log. The only class here that needs Micrometer on
 * the classpath.
 */
public final class MicrometerIssueListener implements IssueListener {

    static final String ISSUED = "fbtberger.nondeterminism.issued";
    static final String REFUSED = "fbtberger.nondeterminism.refused";

    private final MeterRegistry registry;
    private final Counter timestamps;
    private final Counter uuids;
    private final Counter randoms;
    private final Counter sequenceNumbers;

    public MicrometerIssueListener(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
        this.timestamps = issued("timestamp");
        this.uuids = issued("uuid");
        this.randoms = issued("random");
        this.sequenceNumbers = issued("sequence");
    }

    private Counter issued(String kind) {
        return Counter.builder(ISSUED)
                .tag("kind", kind)
                .description("Non-deterministic values issued through the Raft log")
                .register(registry);
    }

    @Override
    public void issued(IssueResult result) {
        if (result.hasTimestampMillis()) {
            timestamps.increment();
        }
        uuids.increment(result.getUuidsCount());
        randoms.increment(result.getRandomsCount());
        long numbers = 0;
        for (SequenceGrant grant : result.getSequencesList()) {
            numbers += Integer.toUnsignedLong(grant.getCount());
        }
        sequenceNumbers.increment(numbers);
    }

    @Override
    public void refused(IssueResult.Status status) {
        Counter.builder(REFUSED)
                .tag("status", status.name())
                .description("Issue commands refused by the issuing state machine")
                .register(registry)
                .increment();
    }
}
