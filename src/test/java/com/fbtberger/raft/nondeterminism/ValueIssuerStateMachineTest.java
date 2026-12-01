/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fbtberger.raft.nondeterminism.proto.IssueCommand;
import com.fbtberger.raft.nondeterminism.proto.IssueResult;
import com.fbtberger.raft.nondeterminism.proto.IssuerSnapshot;
import com.fbtberger.raft.nondeterminism.proto.LeaderStamp;
import com.fbtberger.raft.nondeterminism.proto.SequenceDemand;
import com.google.protobuf.ByteString;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class ValueIssuerStateMachineTest {

    private final LoopbackCluster cluster = new LoopbackCluster(3);

    // ── Issuing ──────────────────────────────────────────────────────────────

    @Test
    void sequenceNumbersStartAtOneAndContinue() throws Exception {
        IssueResult first = issue(demand("orders", 3));
        IssueResult second = issue(demand("orders", 2));

        assertThat(first.getStatus()).isEqualTo(IssueResult.Status.OK);
        assertThat(first.getSequences(0).getFirst()).isEqualTo(1);
        assertThat(first.getSequences(0).getCount()).isEqualTo(3);
        assertThat(second.getSequences(0).getFirst()).isEqualTo(4);
        assertThat(cluster.replicas.get(2).lastSequenceNumber("orders")).isEqualTo(5);
    }

    @Test
    void sequencesAreIndependentOfEachOther() throws Exception {
        IssueResult result = issue(IssueCommand.newBuilder()
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(2))
                .addSequences(SequenceDemand.newBuilder().setName("invoices").setCount(1))
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(1))
                .build());

        assertThat(result.getSequencesList()).extracting(grant -> grant.getName() + ":" + grant.getFirst())
                .containsExactly("orders:1", "invoices:1", "orders:3");
    }

    @Test
    void theTimestampIsTheLeadersClock() throws Exception {
        cluster.source.clockMillis = 1_800_000_000_123L;

        IssueResult result = issue(IssueCommand.newBuilder().setTimestamp(true).build());

        assertThat(result.hasTimestampMillis()).isTrue();
        assertThat(result.getTimestampMillis()).isEqualTo(1_800_000_000_123L);
    }

    @Test
    void timeNeverGoesBackwardsWhenANewLeadersClockIsBehind() throws Exception {
        cluster.source.clockMillis = 5_000;
        long before = issue(IssueCommand.newBuilder().setTimestamp(true).build()).getTimestampMillis();

        cluster.leader = 1;                 // leader change ...
        cluster.source.clockMillis = 4_000; // ... to a node whose clock is a second behind
        long held = issue(IssueCommand.newBuilder().setTimestamp(true).build()).getTimestampMillis();

        cluster.source.clockMillis = 6_000;
        long after = issue(IssueCommand.newBuilder().setTimestamp(true).build()).getTimestampMillis();

        assertThat(List.of(before, held, after)).containsExactly(5_000L, 5_000L, 6_000L);
    }

    @Test
    void noTimestampIsIssuedUnlessAsked() throws Exception {
        IssueResult result = issue(IssueCommand.newBuilder().setUuids(1).build());

        assertThat(result.hasTimestampMillis()).isFalse();
        assertThat(cluster.replicas.get(0).lastTimestampMillis()).isNull();
    }

    @Test
    void uuidsAreVersionFourAndAllDifferent() throws Exception {
        Set<UUID> seen = new HashSet<>();
        for (int round = 0; round < 3; round++) {
            for (ByteString bytes : issue(IssueCommand.newBuilder().setUuids(50).build()).getUuidsList()) {
                assertThat(bytes.size()).isEqualTo(16);
                ByteBuffer buffer = bytes.asReadOnlyByteBuffer();
                UUID uuid = new UUID(buffer.getLong(), buffer.getLong());
                assertThat(uuid.version()).isEqualTo(4);
                assertThat(uuid.variant()).isEqualTo(2);
                seen.add(uuid);
            }
        }
        assertThat(seen).hasSize(150);
    }

    @Test
    void randomNumbersDifferWithinAndBetweenCommands() throws Exception {
        Set<Long> seen = new HashSet<>();
        seen.addAll(issue(IssueCommand.newBuilder().setRandoms(20).build()).getRandomsList());
        seen.addAll(issue(IssueCommand.newBuilder().setRandoms(20).build()).getRandomsList());

        assertThat(seen).hasSize(40);
    }

    // ── Determinism ──────────────────────────────────────────────────────────

    @Test
    void applyReadsNeitherClockNorRandomness() throws Exception {
        byte[] stamped = cluster.replicas.get(0).prepare(
                IssueCommand.newBuilder().setTimestamp(true).setUuids(2).build().toByteArray());
        int readsAfterPrepare = cluster.source.reads;

        cluster.append(ValueIssuerStateMachine.NAME, stamped);

        assertThat(readsAfterPrepare).isEqualTo(2);       // the clock and the seed, once each
        assertThat(cluster.source.reads).isEqualTo(readsAfterPrepare);
    }

    @Test
    void replicasFedTheSameLogEndInTheSameStateAndSnapshot() throws Exception {
        issue(IssueCommand.newBuilder().setTimestamp(true).setUuids(3).setRandoms(2)
                .addSequences(SequenceDemand.newBuilder().setName("b").setCount(4))
                .addSequences(SequenceDemand.newBuilder().setName("a").setCount(1)).build());
        cluster.submitApplication("an application command".getBytes(UTF_8));
        issue(demand("a", 7));

        byte[] snapshot = cluster.replicas.get(0).takeSnapshot();

        // LoopbackCluster already compared every result; the snapshots must be byte-identical too.
        assertThat(cluster.replicas.get(1).takeSnapshot()).isEqualTo(snapshot);
        assertThat(cluster.replicas.get(2).takeSnapshot()).isEqualTo(snapshot);
    }

    @Test
    void aReplicaReplayingTheLogFromTheStartIssuesTheSameValues() throws Exception {
        IssueResult original = issue(IssueCommand.newBuilder().setTimestamp(true).setUuids(2)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(2)).build());

        ValueIssuerStateMachine restarted = new ValueIssuerStateMachine();
        IssueResult replayed = IssueResult.parseFrom(restarted.apply(1, cluster.log.get(0)));

        assertThat(replayed).isEqualTo(original);
    }

    @Test
    void anIssueCommandAtAnAlreadyAppliedIndexChangesNothing() throws Exception {
        issue(demand("orders", 2));
        ValueIssuerStateMachine replica = cluster.replicas.get(0);

        byte[] replay = replica.apply(1, cluster.log.get(0));

        assertThat(replay).isEmpty();
        assertThat(replica.lastSequenceNumber("orders")).isEqualTo(2);
    }

    // ── The leader's stamp ───────────────────────────────────────────────────

    @Test
    void theLeaderOverwritesAStampTheClientSent() throws Exception {
        cluster.source.clockMillis = 7_000;
        IssueCommand forged = IssueCommand.newBuilder().setTimestamp(true)
                .setStamp(LeaderStamp.newBuilder().setClockMillis(99)
                        .setSeed(ByteString.copyFrom(new byte[LeaderValueSource.SEED_BYTES])))
                .build();

        IssueResult result = issue(forged);

        assertThat(result.getTimestampMillis()).isEqualTo(7_000);
    }

    @Test
    void anUnstampedIssueCommandIsRefusedOnEveryReplicaAndIssuesNothing() throws Exception {
        byte[] unstamped = demand("orders", 1).toByteArray();

        // As a leader that does not prepare would log it.
        IssueResult result = IssueResult.parseFrom(cluster.append(ValueIssuerStateMachine.NAME, unstamped));

        assertThat(result.getStatus()).isEqualTo(IssueResult.Status.NOT_STAMPED);
        assertThat(result.getSequencesCount()).isZero();
        assertThat(cluster.replicas.get(0).lastSequenceNumber("orders")).isZero();
    }

    @Test
    void bytesThatAreNoIssueCommandAreRefusedAsMalformedNotThrown() throws Exception {
        byte[] garbage = {(byte) 0xff, (byte) 0xff, (byte) 0xff};

        IssueResult result = IssueResult.parseFrom(cluster.submitIssue(garbage));

        assertThat(result.getStatus()).isEqualTo(IssueResult.Status.MALFORMED);
    }

    @Test
    void aSequenceWithoutANameOrWithCountZeroIsMalformed() throws Exception {
        assertThat(issue(demand("", 1)).getStatus()).isEqualTo(IssueResult.Status.MALFORMED);
        assertThat(issue(demand("orders", 0)).getStatus()).isEqualTo(IssueResult.Status.MALFORMED);
    }

    @Test
    void moreThanTheLimitIsRefusedAndLeavesTheStateAlone() throws Exception {
        issue(demand("orders", 5));

        IssueResult tooMany = issue(IssueCommand.newBuilder().setTimestamp(true).setUuids(4_000).setRandoms(4_000)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(2_001)).build());
        IssueResult exactly = issue(IssueCommand.newBuilder().setUuids(4_000).setRandoms(4_000)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(2_000)).build());

        assertThat(tooMany.getStatus()).isEqualTo(IssueResult.Status.LIMIT_EXCEEDED);
        assertThat(cluster.replicas.get(0).lastTimestampMillis()).isNull();
        assertThat(exactly.getStatus()).isEqualTo(IssueResult.Status.OK);
        assertThat(exactly.getSequences(0).getFirst()).isEqualTo(6);
    }

    // ── One domain ───────────────────────────────────────────────────────────

    @Test
    void theIssuerNeverSeesAnApplicationCommandAndTheApplicationNeverAnIssueCommand() throws Exception {
        byte[] command = "SET x 1".getBytes(UTF_8);
        byte[] before = cluster.replicas.get(0).takeSnapshot();

        byte[] result = cluster.submitApplication(command);

        assertThat(result).isEqualTo(command);
        assertThat(cluster.appliedCommands()).containsExactly(command);
        assertThat(cluster.source.reads).as("an application command is not prepared").isZero();
        assertThat(cluster.replicas.get(0).takeSnapshot()).as("the issuer's state").isEqualTo(before);

        issue(demand("orders", 1));

        assertThat(cluster.appliedCommands()).containsExactly(command);
        assertThat(cluster.targets).containsExactly(CommandSubmitter.APPLICATION, ValueIssuerStateMachine.NAME);
    }

    @Test
    void theIssuerServesNoReads() {
        assertThatThrownBy(() -> cluster.replicas.get(0).read(new byte[0]))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    // ── Snapshots ────────────────────────────────────────────────────────────

    @Test
    void sequencesAndTimeContinueAfterSnapshotAndRestore() throws Exception {
        cluster.source.clockMillis = 9_000;
        issue(IssueCommand.newBuilder().setTimestamp(true)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(3)).build());
        byte[] snapshot = cluster.replicas.get(0).takeSnapshot();

        FixedValueSource source = new FixedValueSource();
        source.clockMillis = 8_000; // the node that restores has a clock that is behind
        ValueIssuerStateMachine restored = new ValueIssuerStateMachine(source, IssueListener.NOOP);
        restored.restoreSnapshot(snapshot);

        byte[] stamped = restored.prepare(IssueCommand.newBuilder().setTimestamp(true)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(1)).build().toByteArray());
        IssueResult next = IssueResult.parseFrom(restored.apply(2, stamped));

        assertThat(next.getSequences(0).getFirst()).isEqualTo(4);
        assertThat(next.getTimestampMillis()).isEqualTo(9_000);
    }

    @Test
    void theSnapshotIsTheIssuersOwnStateAndNothingElse() throws Exception {
        cluster.source.clockMillis = 9_000;
        issue(IssueCommand.newBuilder().setTimestamp(true)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(3)).build());
        cluster.submitApplication("an application command".getBytes(UTF_8));

        IssuerSnapshot snapshot = IssuerSnapshot.parseFrom(cluster.replicas.get(0).takeSnapshot());

        assertThat(snapshot.getLastTimestampMillis()).isEqualTo(9_000);
        assertThat(snapshot.getSequencesList()).extracting(state -> state.getName() + "=" + state.getLast())
                .containsExactly("orders=3");
        assertThat(snapshot.getAppliedIndex()).as("the index of the issue command, not of the application's")
                .isEqualTo(1);
    }

    @Test
    void anEmptySnapshotIsAnIssuerThatIssuedNothing() throws Exception {
        issue(IssueCommand.newBuilder().setTimestamp(true)
                .addSequences(SequenceDemand.newBuilder().setName("orders").setCount(2)).build());
        ValueIssuerStateMachine replica = cluster.replicas.get(0);

        // What Raft hands a named state machine when the snapshot has no section for it.
        replica.restoreSnapshot(new byte[0]);

        assertThat(replica.lastSequenceNumber("orders")).isZero();
        assertThat(replica.lastTimestampMillis()).isNull();
        assertThat(replica.takeSnapshot()).isEqualTo(new ValueIssuerStateMachine().takeSnapshot());
    }

    @Test
    void theCopyOnWriteSnapshotShowsTheIssuerAsItWasAtCapture() throws Exception {
        issue(demand("orders", 2));
        ValueIssuerStateMachine replica = cluster.replicas.get(0);

        Supplier<byte[]> captured = replica.prepareCowSnapshot();
        issue(demand("orders", 10));
        byte[] snapshot = captured.get();

        ValueIssuerStateMachine restored = new ValueIssuerStateMachine();
        restored.restoreSnapshot(snapshot);
        assertThat(restored.lastSequenceNumber("orders")).isEqualTo(2);
    }

    @Test
    void aSnapshotThatDoesNotParseIsCorruption() throws Exception {
        issue(demand("orders", 2));
        byte[] snapshot = cluster.replicas.get(0).takeSnapshot();
        byte[] truncated = Arrays.copyOf(snapshot, snapshot.length - 1);

        assertThatThrownBy(() -> cluster.replicas.get(0).restoreSnapshot(truncated))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(cluster.replicas.get(0).lastSequenceNumber("orders")).as("state is kept").isEqualTo(2);
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private IssueResult issue(IssueCommand command) throws Exception {
        return IssueResult.parseFrom(cluster.submitIssue(command.toByteArray()));
    }

    private static IssueCommand demand(String sequence, int count) {
        return IssueCommand.newBuilder()
                .addSequences(SequenceDemand.newBuilder().setName(sequence).setCount(count))
                .build();
    }
}
