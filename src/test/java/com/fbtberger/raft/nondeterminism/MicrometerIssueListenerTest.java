/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static org.assertj.core.api.Assertions.assertThat;

import com.fbtberger.raft.nondeterminism.example.CreateOrder;
import com.fbtberger.raft.nondeterminism.example.OrderLine;
import com.fbtberger.raft.nondeterminism.proto.IssueCommand;
import com.fbtberger.raft.nondeterminism.proto.IssueResult;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class MicrometerIssueListenerTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ValueIssuerStateMachine issuer =
            new ValueIssuerStateMachine(new FixedValueSource(), new MicrometerIssueListener(registry));
    private long index;

    @Test
    void issuedValuesAreCountedByKind() {
        NondeterminismResolver resolver =
                new NondeterminismResolver(
                        (stateMachine, command) -> issuer.apply(++index, issuer.prepare(command)));

        resolver.resolve(CreateOrder.newBuilder()
                .addLines(OrderLine.getDefaultInstance()).addLines(OrderLine.getDefaultInstance()).build());

        assertThat(issued("timestamp")).isEqualTo(1);
        assertThat(issued("uuid")).isEqualTo(1);
        assertThat(issued("random")).isEqualTo(1);
        assertThat(issued("sequence")).isEqualTo(3); // one order id, two line ids
    }

    @Test
    void refusedIssueCommandsAreCountedByStatus() {
        issuer.apply(++index, IssueCommand.newBuilder().setUuids(1).build().toByteArray()); // not stamped

        assertThat(registry.get(MicrometerIssueListener.REFUSED)
                .tag("status", IssueResult.Status.NOT_STAMPED.name()).counter().count()).isEqualTo(1);
        assertThat(issued("uuid")).isZero();
    }

    @Test
    void aFailingListenerDoesNotChangeWhatIsIssued() throws Exception {
        IssueListener broken = new IssueListener() {
            @Override
            public void issued(IssueResult result) {
                throw new IllegalStateException("metrics backend is down");
            }
        };
        ValueIssuerStateMachine observed = new ValueIssuerStateMachine(new FixedValueSource(), broken);
        ValueIssuerStateMachine unobserved =
                new ValueIssuerStateMachine(new FixedValueSource(), IssueListener.NOOP);
        byte[] stamped = unobserved.prepare(IssueCommand.newBuilder().setUuids(2).build().toByteArray());

        assertThat(observed.apply(1, stamped)).isEqualTo(unobserved.apply(1, stamped));
    }

    private double issued(String kind) {
        return registry.get(MicrometerIssueListener.ISSUED).tag("kind", kind).counter().count();
    }
}
