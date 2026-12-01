/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Three replicas and one log, without Raft: enough to test the issuer and the
 * resolver against exactly what Raft promises them.
 *
 * <p>Like a Raft node with named state machines, every replica has two state
 * machines side by side -- the value issuer and the application -- and an entry
 * is applied by the one its name addresses, never by both. The leader prepares
 * an entry for the issuer before it enters the log; every replica then applies
 * the same entry at the same index, and the results must be equal.
 */
final class LoopbackCluster implements CommandSubmitter {

    final List<ValueIssuerStateMachine> replicas = new ArrayList<>();
    final List<RecordingStateMachine> applications = new ArrayList<>();
    /** Every command as it entered the "log", i.e. after prepare. */
    final List<byte[]> log = new ArrayList<>();
    /** The state machine each log entry is for; same positions as {@link #log}. */
    final List<String> targets = new ArrayList<>();
    final FixedValueSource source = new FixedValueSource();
    int leader;
    int submissions;

    LoopbackCluster(int size) {
        for (int i = 0; i < size; i++) {
            applications.add(new RecordingStateMachine());
            replicas.add(new ValueIssuerStateMachine(source, IssueListener.NOOP));
        }
    }

    @Override
    public byte[] submit(String stateMachine, byte[] command) {
        submissions++;
        boolean forIssuer = ValueIssuerStateMachine.NAME.equals(stateMachine);
        return append(stateMachine, forIssuer ? replicas.get(leader).prepare(command) : command);
    }

    /** Sends an issue command the way the resolver does. */
    byte[] submitIssue(byte[] command) {
        return submit(ValueIssuerStateMachine.NAME, command);
    }

    /** Sends an application command. */
    byte[] submitApplication(byte[] command) {
        return submit(APPLICATION, command);
    }

    /** Puts {@code entry} in the log as it is -- what a leader that does not prepare would do. */
    byte[] append(String stateMachine, byte[] entry) {
        assertThat(stateMachine).isIn(APPLICATION, ValueIssuerStateMachine.NAME);
        log.add(entry.clone());
        targets.add(stateMachine);
        long index = log.size();
        byte[] first = null;
        for (int i = 0; i < replicas.size(); i++) {
            byte[] result = APPLICATION.equals(stateMachine)
                    ? applications.get(i).apply(index, entry.clone())
                    : replicas.get(i).apply(index, entry.clone());
            if (i == 0) {
                first = result;
            } else {
                assertThat(result).as("replica %d at index %d", i, index).isEqualTo(first);
            }
        }
        return first;
    }

    /** The application commands the first replica applied. */
    List<byte[]> appliedCommands() {
        return applications.get(0).applied;
    }
}
