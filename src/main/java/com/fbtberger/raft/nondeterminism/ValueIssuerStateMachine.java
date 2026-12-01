/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.nondeterminism.proto.IssueCommand;
import com.fbtberger.raft.nondeterminism.proto.IssueResult;
import com.fbtberger.raft.nondeterminism.proto.IssuerSnapshot;
import com.fbtberger.raft.nondeterminism.proto.LeaderStamp;
import com.fbtberger.raft.nondeterminism.proto.SequenceDemand;
import com.fbtberger.raft.nondeterminism.proto.SequenceGrant;
import com.fbtberger.raft.nondeterminism.proto.SequenceState;
import com.fbtberger.raft.LeaderPreparation;
import com.fbtberger.raft.StateMachine;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.slf4j.LoggerFactory;
import org.slf4j.Logger;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A Raft state machine with exactly one domain: issuing the values another
 * state machine must not choose for itself -- the time, UUIDs, random numbers,
 * sequence numbers.
 *
 * <h2>Beside the application state machine, not around it</h2>
 * A node registers this state machine under the name {@link #NAME}, next to its
 * application state machine (fbtberger-raft's {@code StateMachineRegistry}).
 * Raft delivers a command to exactly one of the two, chosen by the name the log
 * entry carries. So this class never sees an application command and the
 * application state machine never sees an issue command; neither knows the
 * other exists, and neither has to recognise the other's commands.
 *
 * <h2>Why a state machine at all</h2>
 * A value is safe to use in a replicated command only if every replica agrees
 * on it and no replica ever hands the same one out again. Both follow for free
 * from putting the issuing itself in the log: an issue command is committed like
 * any command, every node applies it, and the issuer's state (the last timestamp,
 * the last number of each sequence) is replicated state like any other. A new
 * leader has applied the same issue commands as the old one, so it cannot repeat
 * a number and cannot go back in time.
 *
 * <h2>The two halves</h2>
 * <ul>
 *   <li>{@link #prepare} ({@link LeaderPreparation}) runs <b>on the leader
 *       only</b>, before the append. It writes the leader's clock and a random
 *       seed into the issue command. This is the one place where anything
 *       non-deterministic is read.</li>
 *   <li>{@link #apply(long, byte[])} runs <b>on every node</b>. It reads no clock
 *       and no random source: the timestamp is the larger of the stamped clock and
 *       the last one issued, sequence numbers continue from replicated state, and
 *       UUIDs and random numbers are derived from the stamped seed with SHA-256.</li>
 * </ul>
 *
 * <h2>What apply refuses</h2>
 * Every refusal is a result, computed from the command alone, and therefore the
 * same on every node -- never an exception:
 * <ul>
 *   <li>{@code NOT_STAMPED} -- the command reached the log without a stamp, so
 *       the leader did not prepare it; to issue anything then would mean reading
 *       a clock in apply.</li>
 *   <li>{@code MALFORMED} -- not an IssueCommand, or a sequence without a name or
 *       with a count of zero.</li>
 *   <li>{@code LIMIT_EXCEEDED} -- more than {@value #MAX_VALUES_PER_COMMAND}
 *       values, or a sequence that would overflow.</li>
 * </ul>
 *
 * <h2>Snapshots</h2>
 * The snapshot is the issuer's own state and nothing else, a serialized
 * {@code IssuerSnapshot}. Raft stores it in this state machine's own section.
 * An empty snapshot means "nothing issued yet": that is what a node restores
 * when the cluster's snapshot was taken before the issuer was registered.
 *
 * <h2>Threading</h2>
 * Raft applies single-threaded; snapshots may be captured while the accessors
 * are read. The state is guarded by this object's monitor.
 */
public final class ValueIssuerStateMachine implements StateMachine, LeaderPreparation {

    /** The name this state machine is registered and addressed under. */
    public static final String NAME = "fbt.values";


    /** The most values one issue command may ask for, all kinds together. */
    public static final int MAX_VALUES_PER_COMMAND = 10_000;

    private static final Logger LOG = LoggerFactory.getLogger(ValueIssuerStateMachine.class);

    private static final byte[] NO_RESULT = new byte[0];
    private static final byte KIND_UUID = 'U';
    private static final byte KIND_RANDOM = 'R';

    private final LeaderValueSource source;
    private final IssueListener listener;

    // ── Replicated issuer state; guarded by this ─────────────────────────────
    private boolean timestampIssued;
    private long lastTimestampMillis;
    /** name -> last number issued. Sorted, so the snapshot is byte-identical on every node. */
    private final TreeMap<String, Long> sequences = new TreeMap<>();
    private long appliedIndex;

    /** An issuer with the system clock, a secure random source and no listener. */
    public ValueIssuerStateMachine() {
        this(LeaderValueSource.system(), IssueListener.NOOP);
    }

    public ValueIssuerStateMachine(LeaderValueSource source, IssueListener listener) {
        this.source = Objects.requireNonNull(source, "source");
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    // ── Leader only ──────────────────────────────────────────────────────────

    /**
     * Stamps an issue command with the leader's clock and a fresh seed.
     *
     * <p>A stamp that is already there is replaced: only the leader chooses, and a
     * client that sends its own stamp gets the leader's. A command that cannot be
     * parsed is passed on as it is, so that {@code apply} refuses it on every node
     * in the same way instead of the leader failing it alone.
     */
    @Override
    public byte[] prepare(byte[] command) {
        IssueCommand request;
        try {
            request = IssueCommand.parseFrom(command);
        } catch (InvalidProtocolBufferException e) {
            return command;
        }
        LeaderStamp stamp = LeaderStamp.newBuilder()
                .setClockMillis(source.clockMillis())
                .setSeed(ByteString.copyFrom(source.seed()))
                .build();
        return request.toBuilder().setStamp(stamp).build().toByteArray();
    }

    // ── Every node ───────────────────────────────────────────────────────────

    /** Applies without a log index, i.e. without the replay guard. Raft itself calls the indexed form. */
    @Override
    public byte[] apply(byte[] command) {
        return issue(command).toByteArray();
    }

    /**
     * Issues the values an issue command asks for.
     *
     * <p>A command at an index this issuer has already applied is a replay and
     * changes nothing: it has no client waiting for it, and issuing again would
     * move the sequences a second time.
     */
    @Override
    public byte[] apply(long index, byte[] command) {
        synchronized (this) {
            if (index <= appliedIndex) {
                LOG.debug("issue command at index {} already applied (at {}); ignoring the replay",
                        index, appliedIndex);
                return NO_RESULT;
            }
            appliedIndex = index;
        }
        return apply(command);
    }

    private IssueResult issue(byte[] command) {
        IssueResult result = issueLocked(command);
        try {
            if (result.getStatus() == IssueResult.Status.OK) {
                listener.issued(result);
            } else {
                LOG.warn("issue command refused: {}", result.getStatus());
                listener.refused(result.getStatus());
            }
        } catch (RuntimeException e) {
            // An observer must never decide what a node applies.
            LOG.warn("issue listener failed; the issued values stand", e);
        }
        return result;
    }

    private synchronized IssueResult issueLocked(byte[] command) {
        IssueCommand request;
        try {
            request = IssueCommand.parseFrom(command);
        } catch (InvalidProtocolBufferException e) {
            return refuse(IssueResult.Status.MALFORMED);
        }
        if (!request.hasStamp() || request.getStamp().getSeed().size() != LeaderValueSource.SEED_BYTES) {
            return refuse(IssueResult.Status.NOT_STAMPED);
        }

        // Validate everything before changing anything: a refused command must
        // leave the state exactly as it found it.
        long total = Integer.toUnsignedLong(request.getUuids()) + Integer.toUnsignedLong(request.getRandoms());
        TreeMap<String, Long> demanded = new TreeMap<>();
        for (SequenceDemand demand : request.getSequencesList()) {
            long count = Integer.toUnsignedLong(demand.getCount());
            if (demand.getName().isEmpty() || count == 0) {
                return refuse(IssueResult.Status.MALFORMED);
            }
            total += count;
            demanded.merge(demand.getName(), count, Long::sum);
        }
        if (total > MAX_VALUES_PER_COMMAND) {
            return refuse(IssueResult.Status.LIMIT_EXCEEDED);
        }
        for (Map.Entry<String, Long> entry : demanded.entrySet()) {
            long last = sequences.getOrDefault(entry.getKey(), 0L);
            if (last > Long.MAX_VALUE - entry.getValue()) {
                return refuse(IssueResult.Status.LIMIT_EXCEEDED);
            }
        }

        IssueResult.Builder result = IssueResult.newBuilder().setStatus(IssueResult.Status.OK);
        LeaderStamp stamp = request.getStamp();

        if (request.getTimestamp()) {
            // Never backwards: a new leader whose clock is behind keeps issuing the
            // last value until its clock has passed it.
            lastTimestampMillis = timestampIssued
                    ? Math.max(lastTimestampMillis, stamp.getClockMillis())
                    : stamp.getClockMillis();
            timestampIssued = true;
            result.setTimestampMillis(lastTimestampMillis);
        }

        byte[] seed = stamp.getSeed().toByteArray();
        for (int i = 0; i < request.getUuids(); i++) {
            result.addUuids(ByteString.copyFrom(uuidBytes(derive(seed, KIND_UUID, i))));
        }
        for (int i = 0; i < request.getRandoms(); i++) {
            result.addRandoms(ByteBuffer.wrap(derive(seed, KIND_RANDOM, i)).getLong());
        }

        for (SequenceDemand demand : request.getSequencesList()) {
            long last = sequences.getOrDefault(demand.getName(), 0L);
            long count = Integer.toUnsignedLong(demand.getCount());
            sequences.put(demand.getName(), last + count);
            result.addSequences(SequenceGrant.newBuilder()
                    .setName(demand.getName())
                    .setFirst(last + 1)
                    .setCount(demand.getCount()));
        }
        return result.build();
    }

    private static IssueResult refuse(IssueResult.Status status) {
        return IssueResult.newBuilder().setStatus(status).build();
    }

    /** SHA-256(seed, kind, position): the same bytes on every node, different for every value. */
    private static byte[] derive(byte[] seed, byte kind, int position) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(seed);
            digest.update(kind);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(position).array());
            return digest.digest();
        } catch (NoSuchAlgorithmException e) {
            // Every Java platform is required to provide SHA-256.
            throw new IllegalStateException(e);
        }
    }

    /** The first 16 bytes, marked as a version 4 (random), variant 1 UUID. */
    private static byte[] uuidBytes(byte[] hash) {
        byte[] uuid = Arrays.copyOf(hash, 16);
        uuid[6] = (byte) ((uuid[6] & 0x0f) | 0x40);
        uuid[8] = (byte) ((uuid[8] & 0x3f) | 0x80);
        return uuid;
    }

    // ── State, for tests and diagnostics ─────────────────────────────────────

    /** @return the last timestamp issued, or {@code null} if none was */
    public synchronized Long lastTimestampMillis() {
        return timestampIssued ? lastTimestampMillis : null;
    }

    /** @return the last number issued for {@code sequence}, or 0 if none was */
    public synchronized long lastSequenceNumber(String sequence) {
        return sequences.getOrDefault(sequence, 0L);
    }

    // ── Snapshots ────────────────────────────────────────────────────────────

    @Override
    public synchronized byte[] takeSnapshot() {
        return ownState().toByteArray();
    }

    /** The state is a handful of numbers: it is serialized at once, under the Raft lock. */
    @Override
    public Supplier<byte[]> prepareCowSnapshot() {
        byte[] own = takeSnapshot();
        return () -> own;
    }

    /** Replaces the issuer's state; an empty snapshot is the state of an issuer that issued nothing. */
    @Override
    public void restoreSnapshot(byte[] snapshot) {
        IssuerSnapshot own;
        try {
            own = IssuerSnapshot.parseFrom(snapshot);
        } catch (InvalidProtocolBufferException e) {
            // A snapshot that does not parse is corruption, not a transient failure.
            throw new IllegalArgumentException("corrupt issuer snapshot", e);
        }
        synchronized (this) {
            resetOwnState(own);
        }
    }

    private IssuerSnapshot ownState() {
        IssuerSnapshot.Builder own = IssuerSnapshot.newBuilder().setAppliedIndex(appliedIndex);
        if (timestampIssued) {
            own.setLastTimestampMillis(lastTimestampMillis);
        }
        sequences.forEach((name, last) ->
                own.addSequences(SequenceState.newBuilder().setName(name).setLast(last)));
        return own.build();
    }

    private void resetOwnState(IssuerSnapshot own) {
        timestampIssued = own.hasLastTimestampMillis();
        lastTimestampMillis = own.getLastTimestampMillis();
        appliedIndex = own.getAppliedIndex();
        sequences.clear();
        for (SequenceState state : own.getSequencesList()) {
            sequences.put(state.getName(), state.getLast());
        }
    }
}
