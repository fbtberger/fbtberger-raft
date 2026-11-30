/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

public final class RaftMetrics {

        private static final RaftMetrics NOOP = new RaftMetrics(new SimpleMeterRegistry(), "noop");

        private final MeterRegistry registry;
        private final Tags tags;

        /** One entry per peer the leader is replicating to. Empty on a follower. */
        private final Map<String, PeerMeters> peerMeters = new ConcurrentHashMap<>();

        private final Counter electionsStarted;
        private final Counter electionsWon;
        private final Counter votesGranted;
        private final Counter snapshotsTaken;
        private final Counter snapshotsInstalled;
        private final Counter entriesApplied;
        private final Counter stepDowns;
        private final Counter clientRejected;
        private final Counter clientDuplicates;
        private final Counter clientOverloadedWrites;
        private final Counter clientOverloadedReads;
        private final Counter followerReads;
        private final Counter readIndexServed;
        private final Counter clientAuthAccepted;
        private final Counter clientAuthUnauthenticated;
        private final Counter clientAuthForbidden;
        private final Counter replicationSent;
        private final Counter snapshotChunksSent;
        private final Counter snapshotChunksReceived;
        private final Counter replicationSuccess;
        private final Counter replicationFailure;

        private final Timer appendEntriesTimer;
        private final Timer requestVoteTimer;
        private final Timer installSnapshotTimer;
        private final Timer takeSnapshotTimer;
        private final Timer captureSnapshotTimer;
        private final Timer clientSubmitTimer;

        public RaftMetrics(MeterRegistry registry, String nodeId) {
                this.registry = registry;
                this.tags = Tags.of("node", nodeId);

                this.electionsStarted = Counter.builder("raft.election.started")
                                .tags(tags).description("Elections started by this node").register(registry);
                this.electionsWon = Counter.builder("raft.election.won")
                                .tags(tags).description("Elections won by this node").register(registry);
                this.votesGranted = Counter.builder("raft.vote.granted")
                                .tags(tags).description("Votes granted to other candidates").register(registry);
                this.snapshotsTaken = Counter.builder("raft.snapshot.taken")
                                .tags(tags).description("Snapshots taken").register(registry);
                this.snapshotsInstalled = Counter.builder("raft.snapshot.installed")
                                .tags(tags).description("Snapshots installed from leader").register(registry);
                this.entriesApplied = Counter.builder("raft.entry.applied")
                                .tags(tags).description("Log entries applied to state machine").register(registry);
                this.stepDowns = Counter.builder("raft.stepdown")
                                .tags(tags).description("Times this node stepped down to follower").register(registry);
                this.clientRejected = Counter.builder("raft.client.rejected")
                                .tags(tags).description("Client submissions rejected (not leader)").register(registry);
                this.clientOverloadedWrites = Counter.builder("raft.client.overloaded")
                                .tags(tags).tag("kind", "write")
                                .description("Client requests refused because too many were already waiting").register(registry);
                this.clientOverloadedReads = Counter.builder("raft.client.overloaded")
                                .tags(tags).tag("kind", "read")
                                .description("Client requests refused because too many were already waiting").register(registry);
                this.clientDuplicates = Counter.builder("raft.client.duplicate")
                                .tags(tags).description("Committed commands not applied again because their client session had seen them").register(registry);
                this.followerReads = Counter.builder("raft.read.follower")
                                .tags(tags).description("Linearizable reads answered by this node while not leader").register(registry);
                this.readIndexServed = Counter.builder("raft.read.index.served")
                                .tags(tags).description("ReadIndex requests from followers this leader took on").register(registry);
                this.clientAuthAccepted = Counter.builder("raft.client.auth.accepted")
                                .tags(tags).description("Client RPCs admitted by token and role").register(registry);
                this.clientAuthUnauthenticated = Counter.builder("raft.client.auth.rejected")
                                .tags(tags.and("reason", "unauthenticated"))
                                .description("Client RPCs refused: no token, or one that did not verify").register(registry);
                this.clientAuthForbidden = Counter.builder("raft.client.auth.rejected")
                                .tags(tags.and("reason", "forbidden"))
                                .description("Client RPCs refused: valid token without the required role").register(registry);
                this.replicationSent = Counter.builder("raft.replication.sent")
                                .tags(tags).description("Log entries sent to followers").register(registry);
                this.snapshotChunksSent = Counter.builder("raft.snapshot.chunk.sent")
                                .tags(tags).description("Snapshot chunks sent to followers").register(registry);
                this.snapshotChunksReceived = Counter.builder("raft.snapshot.chunk.received")
                                .tags(tags).description("Snapshot chunks received from leader").register(registry);
                this.replicationSuccess = Counter.builder("raft.replication.success")
                                .tags(tags).description("Successful AppendEntries responses from followers").register(registry);
                this.replicationFailure = Counter.builder("raft.replication.failure")
                                .tags(tags).description("Failed AppendEntries responses (log mismatch backoff)").register(registry);

                this.appendEntriesTimer = Timer.builder("raft.rpc.append.entries")
                                .tags(tags).description("AppendEntries RPC handling time").register(registry);
                this.requestVoteTimer = Timer.builder("raft.rpc.request.vote")
                                .tags(tags).description("RequestVote RPC handling time").register(registry);
                this.installSnapshotTimer = Timer.builder("raft.rpc.install.snapshot")
                                .tags(tags).description("InstallSnapshot RPC handling time").register(registry);
                // How long taking one costs, as opposed to how many were taken. The counter
                // says a snapshot happened; only this says what it did to the node while it
                // was happening -- and the work runs on the same two-thread scheduler as the
                // heartbeat and the election timer, so "what it cost" is a question about
                // availability, not about disk.
                this.takeSnapshotTimer = Timer.builder("raft.snapshot.duration")
                                .tags(tags).description("Time to serialise a snapshot and compact the log").register(registry);
                // The half nobody was measuring. StateMachine#prepareCowSnapshot runs under
                // the Raft lock, and an implementation is free to serialise there rather
                // than hand back a lazy supplier -- one backed by a database table may do
                // exactly that, because deferring a read of a mutating table is worse. Under
                // the lock means heartbeats wait too, so this is the one part of taking a
                // snapshot that can cost a node its leadership without touching a disk.
                this.captureSnapshotTimer = Timer.builder("raft.snapshot.capture")
                                .tags(tags).description("Time the Raft lock is held capturing state machine state for a snapshot").register(registry);
                this.clientSubmitTimer = Timer.builder("raft.client.submit")
                                .tags(tags).description("Client command submit-to-commit time").register(registry);
        }

        public static RaftMetrics noop() {
                return NOOP;
        }

        public void registerGauges(Supplier<Number> term,
                        Supplier<Number> commitIndex,
                        Supplier<Number> lastApplied,
                        Supplier<Number> role,
                        Supplier<Number> clusterSize,
                        Supplier<Number> logLastIndex,
                        Supplier<Number> snapshotIndex) {
                Gauge.builder("raft.node.term", term).tags(tags)
                                .description("Current Raft term").register(registry);
                Gauge.builder("raft.node.commit.index", commitIndex).tags(tags)
                                .description("Highest committed log index").register(registry);
                Gauge.builder("raft.node.last.applied", lastApplied).tags(tags)
                                .description("Last log index applied to state machine").register(registry);
                Gauge.builder("raft.node.role", role).tags(tags)
                                .description("Current role (0=follower, 1=candidate, 2=leader)").register(registry);
                Gauge.builder("raft.cluster.size", clusterSize).tags(tags)
                                .description("Number of nodes in current configuration").register(registry);
                Gauge.builder("raft.node.log.last.index", logLastIndex).tags(tags)
                                .description("Index of the last log entry").register(registry);
                Gauge.builder("raft.node.snapshot.index", snapshotIndex).tags(tags)
                                .description("Snapshot boundary (last compacted index)").register(registry);
        }

        /**
         * How many state machines the catalog holds, by status. Tagged with the status and
         * never with a name: the number of time series must not grow with the registrations.
         */
        public void registerCatalogGauges(StateMachineCatalog catalog) {
                for (CatalogEntry.Status status : CatalogEntry.Status.values()) {
                        Gauge.builder("raft.catalog.entries", () -> catalog.count(status))
                                        .tags(tags).tag("status", status.name().toLowerCase(java.util.Locale.ROOT))
                                        .description("State machines in the catalog").register(registry);
                }
        }

        /**
         * The node certificate's remaining life and what became of renewals found on disk.
         * The first is the alarm worth having: it falls steadily and jumps up at every
         * renewal, and a line that keeps falling says the renewal is not arriving.
         */
        public void registerTlsGauges(com.fbtberger.raft.transport.TlsMaterial material) {
                Gauge.builder("raft.tls.certificate.expiry.seconds", () ->
                                (material.certificate().getNotAfter().getTime() - System.currentTimeMillis()) / 1000.0)
                                .tags(tags).description("Seconds until the node certificate in use expires")
                                .register(registry);
                io.micrometer.core.instrument.FunctionCounter
                                .builder("raft.tls.reload", material, m -> m.reloadCount())
                                .tags(tags).tag("result", "success")
                                .description("Renewed TLS material found on disk").register(registry);
                io.micrometer.core.instrument.FunctionCounter
                                .builder("raft.tls.reload", material, m -> m.failedReloadCount())
                                .tags(tags).tag("result", "refused")
                                .description("Renewed TLS material found on disk").register(registry);
        }

        /** 1 on a witness, 0 on a data node: which members of a cluster hold no state. */
        public void registerWitnessGauge(Supplier<Number> witness) {
                Gauge.builder("raft.node.witness", witness).tags(tags)
                                .description("1 if this node is a witness (votes, stores the log, holds no state)")
                                .register(registry);
        }

        /**
         * How far each peer has got, as the leader sees it.
         *
         * <p>The leader already knows this -- it logs a line per peer every ten seconds --
         * and until now that was the only way out. A log line is not an interface: reading
         * it means an SSH session and a parser coupled to a format nobody declared stable.
         *
         * <p>The series carry a {@code peer} and a {@code peer_role} tag, so the set of
         * series on the leader <em>is</em> the live configuration, roles included. That is
         * something no other metric says: {@code raft.cluster.size} gives a count, and a
         * node removed from the configuration keeps reporting the last count it knew.
         *
         * <p>Only a leader has any of this. A follower publishes nothing here, and a leader
         * that steps down drops what it published -- see {@link #forgetPeersExcept}. A
         * stale series claiming a node is still being replicated to would be worse than no
         * series at all.
         */
        public void peerReplication(String peerId, String peerRole, long matchIndex, long lastAckAgeMillis) {
                PeerMeters existing = peerMeters.get(peerId);
                if (existing != null && !existing.role.equals(peerRole)) {
                        // A learner that has been promoted is the same peer with a different
                        // tag, and Micrometer keys a meter by name plus tags. Leaving the old
                        // one would publish the node twice, once under each role.
                        removePeerMeters(peerId, existing.role);
                        existing = null;
                }
                if (existing == null) {
                        existing = new PeerMeters(peerRole);
                        Tags peerTags = tags.and("peer", peerId).and("peer_role", peerRole);
                        Gauge.builder("raft.replication.match.index", existing.matchIndex, AtomicLong::doubleValue)
                                        .tags(peerTags)
                                        .description("Highest log index this peer has acknowledged, per the leader")
                                        .register(registry);
                        Gauge.builder("raft.replication.last.ack.seconds", existing.lastAckAgeMillis,
                                        a -> a.get() < 0 ? Double.NaN : a.get() / 1000.0)
                                        .tags(peerTags)
                                        .description("Seconds since this peer last acknowledged anything")
                                        .register(registry);
                        peerMeters.put(peerId, existing);
                }
                existing.matchIndex.set(matchIndex);
                existing.lastAckAgeMillis.set(lastAckAgeMillis);
        }

        /**
         * Drops the peers that are no longer in the configuration.
         *
         * <p>Called with the whole membership every time it is published, so removal needs
         * no separate notification and cannot be forgotten on a path that removes a node.
         * Passing an empty collection clears everything, which is what a node that has just
         * stepped down should do.
         */
        public void forgetPeersExcept(Collection<String> stillMembers) {
                peerMeters.keySet().removeIf(peerId -> {
                        if (stillMembers.contains(peerId)) {
                                return false;
                        }
                        removePeerMeters(peerId, peerMeters.get(peerId).role);
                        return true;
                });
        }

        private void removePeerMeters(String peerId, String peerRole) {
                Tags peerTags = tags.and("peer", peerId).and("peer_role", peerRole);
                registry.find("raft.replication.match.index").tags(peerTags).gauges()
                                .forEach(registry::remove);
                registry.find("raft.replication.last.ack.seconds").tags(peerTags).gauges()
                                .forEach(registry::remove);
        }

        private static final class PeerMeters {
                private final String role;
                private final AtomicLong matchIndex = new AtomicLong();
                private final AtomicLong lastAckAgeMillis = new AtomicLong(-1);

                private PeerMeters(String role) {
                        this.role = role;
                }
        }

        public void electionStarted() {
                electionsStarted.increment();
        }

        public void electionWon() {
                electionsWon.increment();
        }

        public void voteGranted() {
                votesGranted.increment();
        }

        public void snapshotTaken() {
                snapshotsTaken.increment();
        }

        public void snapshotInstalled() {
                snapshotsInstalled.increment();
        }

        public void entryApplied() {
                entriesApplied.increment();
        }

        public void stepDown() {
                stepDowns.increment();
        }

        public void clientRejected() {
                clientRejected.increment();
        }

        public void clientAuthAccepted() {
                clientAuthAccepted.increment();
        }

        /** @param reason {@code "forbidden"} for a missing role, anything else counts as unauthenticated */
        public void clientAuthRejected(String reason) {
                ("forbidden".equals(reason) ? clientAuthForbidden : clientAuthUnauthenticated).increment();
        }

        public void followerReadServed() {
                followerReads.increment();
        }

        public void readIndexServed() {
                readIndexServed.increment();
        }

        public void clientDuplicate() {
                clientDuplicates.increment();
        }

        /** @param write true for a refused command, false for a refused read */
        public void clientOverloaded(boolean write) {
                (write ? clientOverloadedWrites : clientOverloadedReads).increment();
        }

        /** How many commands and reads are waiting on the leader right now: what the limits are measured against. */
        public void registerPendingGauges(Supplier<Number> pendingWrites, Supplier<Number> pendingReads) {
                Gauge.builder("raft.client.pending", pendingWrites).tags(tags).tag("kind", "write")
                                .description("Client requests waiting on this node").register(registry);
                Gauge.builder("raft.client.pending", pendingReads).tags(tags).tag("kind", "read")
                                .description("Client requests waiting on this node").register(registry);
        }

        public void replicationSent(int entryCount) {
                replicationSent.increment(entryCount);
        }

        public void snapshotChunkSent() {
                snapshotChunksSent.increment();
        }

        public void snapshotChunkReceived() {
                snapshotChunksReceived.increment();
        }

        public void replicationSuccess() {
                replicationSuccess.increment();
        }

        public void replicationFailure() {
                replicationFailure.increment();
        }

        public Timer appendEntriesTimer() {
                return appendEntriesTimer;
        }

        public Timer requestVoteTimer() {
                return requestVoteTimer;
        }

        public Timer captureSnapshotTimer() {
                return captureSnapshotTimer;
        }

        public Timer takeSnapshotTimer() {
                return takeSnapshotTimer;
        }

        public Timer installSnapshotTimer() {
                return installSnapshotTimer;
        }

        public Timer clientSubmitTimer() {
                return clientSubmitTimer;
        }

        public MeterRegistry registry() {
                return registry;
        }
}
