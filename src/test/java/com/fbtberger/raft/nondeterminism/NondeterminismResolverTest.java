/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fbtberger.raft.nondeterminism.example.Audit;
import com.fbtberger.raft.nondeterminism.example.BadOneof;
import com.fbtberger.raft.nondeterminism.example.BadRepeated;
import com.fbtberger.raft.nondeterminism.example.BadSequenceType;
import com.fbtberger.raft.nondeterminism.example.BadType;
import com.fbtberger.raft.nondeterminism.example.CancelOrder;
import com.fbtberger.raft.nondeterminism.example.CreateOrder;
import com.fbtberger.raft.nondeterminism.example.OrderLine;
import com.fbtberger.raft.nondeterminism.proto.IssueCommand;
import com.google.protobuf.ByteString;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class NondeterminismResolverTest {

    private static final long NOW = 1_800_000_000_123L;

    private final LoopbackCluster cluster = new LoopbackCluster(3);
    private final NondeterminismResolver resolver = new NondeterminismResolver(cluster);

    NondeterminismResolverTest() {
        cluster.source.clockMillis = NOW;
    }

    // ── The example command of the specification ─────────────────────────────

    @Test
    void everyMarkedFieldOfTheExampleCommandIsFilled() {
        CreateOrder order = resolver.resolve(CreateOrder.newBuilder().setCustomer("acme").build());

        assertThat(order.getOrderId()).isEqualTo(1);
        assertThat(UUID.fromString(order.getCorrelationId()).version()).isEqualTo(4);
        assertThat(order.getCreatedAt()).isEqualTo(NOW);
        assertThat(order.getSalt()).isNotZero();
        assertThat(order.getCustomer()).isEqualTo("acme");
    }

    @Test
    void allValuesOfOneCommandComeFromOneIssueCommand() throws Exception {
        resolver.resolve(CreateOrder.newBuilder()
                .addLines(OrderLine.newBuilder().setSku("a"))
                .addLines(OrderLine.newBuilder().setSku("b"))
                .setAudit(Audit.getDefaultInstance())
                .build());

        assertThat(cluster.submissions).isEqualTo(1);
        IssueCommand logged = IssueCommand.parseFrom(cluster.log.get(0));
        assertThat(logged.getTimestamp()).isTrue();
        assertThat(logged.getUuids()).isEqualTo(2);    // correlation_id, audit.trace_id
        assertThat(logged.getRandoms()).isEqualTo(3);  // salt, audit.nonce, audit.bucket
        assertThat(logged.getSequencesList()).extracting(demand -> demand.getName() + ":" + demand.getCount())
                .containsExactly("orders:1", "fbtberger.example.OrderLine.line_id:2");
        assertThat(logged.hasStamp()).isTrue();
    }

    @Test
    void submitSendsTheIssueCommandFirstAndTheCompletedCommandSecond() throws Exception {
        byte[] result = resolver.submit(CreateOrder.newBuilder().setCustomer("acme").build());

        assertThat(cluster.submissions).isEqualTo(2);
        assertThat(cluster.targets).containsExactly(ValueIssuerStateMachine.NAME, CommandSubmitter.APPLICATION);
        CreateOrder applied = CreateOrder.parseFrom(cluster.appliedCommands().get(0));
        assertThat(applied.getOrderId()).isEqualTo(1);
        assertThat(applied.getCreatedAt()).isEqualTo(NOW);
        assertThat(result).isEqualTo(applied.toByteArray());
    }

    @Test
    void theStateMachineNeverSeesAnUnfilledMarkedField() throws Exception {
        for (int i = 0; i < 5; i++) {
            resolver.submit(CreateOrder.newBuilder().setCustomer("c" + i)
                    .addLines(OrderLine.getDefaultInstance()).build());
        }

        assertThat(cluster.appliedCommands()).hasSize(5);
        for (byte[] bytes : cluster.appliedCommands()) {
            CreateOrder order = CreateOrder.parseFrom(bytes);
            assertThat(order.getOrderId()).isPositive();
            assertThat(order.getCorrelationId()).isNotEmpty();
            assertThat(order.getCreatedAt()).isPositive();
            assertThat(order.getLines(0).getLineId()).isPositive();
        }
    }

    @Test
    void sequenceNumbersAreNeverHandedOutTwice() throws Exception {
        java.util.Set<Long> ids = new java.util.HashSet<>();
        for (int i = 0; i < 20; i++) {
            if (i == 10) {
                cluster.leader = 2; // a leader change in the middle
            }
            ids.add(resolver.resolve(CreateOrder.getDefaultInstance()).getOrderId());
        }
        assertThat(ids).hasSize(20).contains(1L, 20L);
    }

    // ── Field types ──────────────────────────────────────────────────────────

    @Test
    void everyAllowedFieldTypeGetsItsOwnEncoding() {
        Audit audit = resolver.resolve(CreateOrder.newBuilder().setAudit(Audit.getDefaultInstance()).build())
                .getAudit();

        assertThat(audit.getRecordedAt()).isEqualTo(Timestamp.newBuilder()
                .setSeconds(1_800_000_000L).setNanos(123_000_000).build());
        assertThat(audit.getRecordedAtText()).isEqualTo(Instant.ofEpochMilli(NOW).toString());
        assertThat(audit.getTraceId().size()).isEqualTo(16);
        assertThat(audit.getNonce().size()).isEqualTo(8);
        assertThat(audit.hasReviewedAt()).isTrue();
        assertThat(audit.getReviewedAt()).isEqualTo(NOW);
    }

    @Test
    void allTimestampFieldsOfOneCommandCarryTheSameInstant() {
        CreateOrder order = resolver.resolve(CreateOrder.newBuilder().setAudit(Audit.getDefaultInstance()).build());

        assertThat(order.getAudit().getReviewedAt()).isEqualTo(order.getCreatedAt());
        assertThat(order.getAudit().getRecordedAtText()).isEqualTo(Instant.ofEpochMilli(order.getCreatedAt()).toString());
    }

    @Test
    void uuidFieldsOfOneCommandDiffer() {
        CreateOrder order = resolver.resolve(CreateOrder.newBuilder().setAudit(Audit.getDefaultInstance()).build());

        UUID correlation = UUID.fromString(order.getCorrelationId());
        java.nio.ByteBuffer trace = order.getAudit().getTraceId().asReadOnlyByteBuffer();
        assertThat(new UUID(trace.getLong(), trace.getLong())).isNotEqualTo(correlation);
    }

    // ── Where marked fields are found ────────────────────────────────────────

    @Test
    void markedFieldsInRepeatedAndMapMessagesAreFilled() {
        CreateOrder order = resolver.resolve(CreateOrder.newBuilder()
                .addLines(OrderLine.newBuilder().setSku("a"))
                .addLines(OrderLine.newBuilder().setSku("b"))
                .putLinesBySku("c", OrderLine.newBuilder().setSku("c").build())
                .build());

        assertThat(order.getLinesList()).extracting(OrderLine::getLineId).containsExactly(1L, 2L);
        assertThat(order.getLinesList()).extracting(OrderLine::getSku).containsExactly("a", "b");
        assertThat(order.getLinesBySkuOrThrow("c").getLineId()).isEqualTo(3);
        assertThat(order.getLinesBySkuOrThrow("c").getSku()).isEqualTo("c");
    }

    @Test
    void anAbsentMessageFieldIsNotCreated() {
        CreateOrder order = resolver.resolve(CreateOrder.getDefaultInstance());

        assertThat(order.hasAudit()).isFalse();
    }

    @Test
    void aDynamicMessageIsResolvedLikeAGeneratedOne() throws Exception {
        DynamicMessage dynamic = DynamicMessage.newBuilder(CreateOrder.getDescriptor()).build();

        CreateOrder order = CreateOrder.parseFrom(resolver.resolve(dynamic).toByteArray());

        assertThat(order.getOrderId()).isEqualTo(1);
        assertThat(order.getCreatedAt()).isEqualTo(NOW);
    }

    // ── What stays ───────────────────────────────────────────────────────────

    @Test
    void aValueTheCallerSetIsLeftAlone() throws Exception {
        CreateOrder order = resolver.resolve(CreateOrder.newBuilder()
                .setOrderId(4711).setCorrelationId("mine").setCreatedAt(42)
                .setAudit(Audit.newBuilder().setReviewedAt(0)) // explicitly set, even to 0
                .build());

        assertThat(order.getOrderId()).isEqualTo(4711);
        assertThat(order.getCorrelationId()).isEqualTo("mine");
        assertThat(order.getCreatedAt()).isEqualTo(42);
        assertThat(order.getAudit().getReviewedAt()).isZero();
        assertThat(order.getSalt()).isNotZero();
        assertThat(IssueCommand.parseFrom(cluster.log.get(0)).getSequencesList())
                .as("no number of 'orders' is taken for a field that was set").isEmpty();
    }

    @Test
    void resolvingACompletedCommandAgainSendsNothingAndChangesNothing() {
        CreateOrder completed = resolver.resolve(CreateOrder.newBuilder().setCustomer("acme").build());
        int submissionsAfterFirst = cluster.submissions;

        CreateOrder again = resolver.resolve(completed);

        assertThat(again).isSameAs(completed);
        assertThat(cluster.submissions).isEqualTo(submissionsAfterFirst);
    }

    @Test
    void aCommandWithoutMarkedFieldsCostsNoIssueCommand() throws Exception {
        CancelOrder cancel = CancelOrder.newBuilder().setOrderId(7).setReason("changed my mind").build();

        byte[] result = resolver.submit(cancel);

        assertThat(cluster.submissions).isEqualTo(1);
        assertThat(cluster.log).hasSize(1);
        assertThat(CancelOrder.parseFrom(result)).isEqualTo(cancel);
        assertThat(cluster.source.reads).isZero();
    }

    // ── What is refused ──────────────────────────────────────────────────────

    @Test
    void invalidAnnotationsAreRejectedBeforeAnythingIsSent() {
        assertThatThrownBy(() -> resolver.resolve(BadRepeated.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("BadRepeated.ids");
        assertThatThrownBy(() -> resolver.resolve(BadOneof.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("oneof");
        assertThatThrownBy(() -> resolver.resolve(BadType.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("BOOL");
        assertThatThrownBy(() -> resolver.resolve(BadSequenceType.getDefaultInstance()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("SEQUENCE");
        assertThat(cluster.submissions).isZero();
    }

    @Test
    void anUnstampedLeaderIsReportedAndTheCommandIsNotSent() {
        // A leader that does not prepare: the issue command goes into the log
        // exactly as the resolver sent it.
        NondeterminismResolver againstOldLeader = new NondeterminismResolver(cluster::append);

        assertThatThrownBy(() -> againstOldLeader.submit(CreateOrder.getDefaultInstance()))
                .isInstanceOf(ValueIssueException.class).hasMessageContaining("NOT_STAMPED");
        assertThat(cluster.appliedCommands()).isEmpty();
    }

    @Test
    void aServerWithoutNamedStateMachinesIsReported() {
        // A server that predates named state machines ignores the name and hands
        // the issue command to its application state machine.
        RecordingStateMachine application = new RecordingStateMachine();
        NondeterminismResolver againstOld =
                new NondeterminismResolver((stateMachine, command) -> application.apply(command));

        assertThatThrownBy(() -> againstOld.resolve(CreateOrder.getDefaultInstance()))
                .isInstanceOf(ValueIssueException.class).hasMessageContaining("named state machines");
    }

    @Test
    void aClusterWithoutARegisteredIssuerIsReported() {
        IllegalArgumentException unknown = new IllegalArgumentException("no state machine is registered as 'fbt.values'");
        NondeterminismResolver againstBare = new NondeterminismResolver((stateMachine, command) -> {
            throw unknown;
        });

        assertThatThrownBy(() -> againstBare.resolve(CreateOrder.getDefaultInstance()))
                .isInstanceOf(ValueIssueException.class).hasCause(unknown)
                .hasMessageContaining("registered as 'fbt.values'");
    }

    @Test
    void aFailedIssueCommandIsReportedWithItsCause() {
        IllegalStateException notLeader = new IllegalStateException("no leader");
        NondeterminismResolver offline = new NondeterminismResolver((stateMachine, command) -> {
            throw notLeader;
        });

        assertThatThrownBy(() -> offline.resolve(CreateOrder.getDefaultInstance()))
                .isInstanceOf(ValueIssueException.class).hasCause(notLeader);
    }

    @Test
    void aRetryOfTheCompletedCommandCarriesTheSameValues() throws Exception {
        CreateOrder completed = resolver.resolve(CreateOrder.newBuilder().setCustomer("acme").build());

        cluster.leader = 1; // the first attempt is lost in a leader change; send again
        resolver.submit(completed);
        resolver.submit(completed);

        assertThat(cluster.appliedCommands()).hasSize(2);
        assertThat(cluster.appliedCommands().get(0)).isEqualTo(cluster.appliedCommands().get(1));
        assertThat(cluster.submissions).as("one issue command, two sends").isEqualTo(3);
    }

    @Test
    void aBytesFieldThatIsSetIsLeftAlone() {
        ByteString mine = ByteString.copyFromUtf8("0123456789abcdef");

        Audit audit = resolver.resolve(CreateOrder.newBuilder()
                .setAudit(Audit.newBuilder().setTraceId(mine)).build()).getAudit();

        assertThat(audit.getTraceId()).isEqualTo(mine);
    }
}
