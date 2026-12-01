/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import com.fbtberger.raft.nondeterminism.proto.IssueCommand;
import com.fbtberger.raft.nondeterminism.proto.IssueResult;
import com.fbtberger.raft.nondeterminism.proto.NondeterminismProto;
import com.fbtberger.raft.nondeterminism.proto.SequenceDemand;
import com.fbtberger.raft.nondeterminism.proto.SequenceGrant;
import com.fbtberger.raft.nondeterminism.proto.ValueKind;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.protobuf.UnknownFieldSet;
import org.slf4j.LoggerFactory;
import org.slf4j.Logger;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Completes a command before it is sent: finds the fields its {@code .proto}
 * marks with {@code (fbtberger.nondeterminism.resolve)}, obtains their values
 * from the Raft leader, and fills them in.
 *
 * <pre>
 *   NondeterminismResolver resolver = new NondeterminismResolver(raftClient::submit);
 *   byte[] result = resolver.submit(CreateOrder.newBuilder().setCustomer("acme").build());
 * </pre>
 *
 * <h2>Two steps, in this order</h2>
 * <ol>
 *   <li>One issue command for all values the command needs. The leader stamps it,
 *       the log replicates it, {@link ValueIssuerStateMachine} answers it.</li>
 *   <li>The completed command, submitted like any other.</li>
 * </ol>
 * The state machine therefore never sees an unfilled field, and no value in a
 * command was chosen by this process.
 *
 * <h2>What is filled</h2>
 * Only a marked field that is <em>unset</em>. A field with presence
 * ({@code optional}, a message) is unset when it is absent; any other field when
 * it holds its default (0, "", empty bytes). A value the caller put there stays
 * -- which is what makes a retry safe: resolve once, keep the result, send the
 * same bytes again. The one blind spot of "default means unset" is a RANDOM
 * value that happens to be 0, which a second {@code resolve} would replace.
 *
 * <p>Marked fields are found in the command itself, in set message fields, in
 * the elements of repeated message fields and in message values of map fields.
 *
 * <h2>What is refused</h2>
 * A marked field that is repeated, a map, a member of a {@code oneof}, or of a
 * type its kind does not allow, is a mistake in the {@code .proto} file. It is
 * reported with {@link IllegalArgumentException} before anything is sent.
 *
 * <p>Thread-safe; holds no state between calls.
 */
public final class NondeterminismResolver {

    private static final Logger LOG = LoggerFactory.getLogger(NondeterminismResolver.class);
    private static final String TIMESTAMP_TYPE = "google.protobuf.Timestamp";

    private final CommandSubmitter submitter;

    public NondeterminismResolver(CommandSubmitter submitter) {
        this.submitter = Objects.requireNonNull(submitter, "submitter");
    }

    /**
     * Resolves {@code command} and submits the completed command.
     *
     * @return the state machine's result for the completed command
     * @throws IllegalArgumentException if an annotation in the command's type is invalid
     * @throws ValueIssueException      if the values could not be obtained, or the
     *                                  completed command could not be committed
     */
    public byte[] submit(Message command) {
        Message completed = resolve(command);
        try {
            return submitter.submit(CommandSubmitter.APPLICATION, completed.toByteArray());
        } catch (Exception e) {
            throw new ValueIssueException("the completed command could not be committed", e);
        }
    }

    /**
     * Returns {@code command} with every unset marked field filled in. Contacts
     * the leader once, or not at all if there is nothing to fill -- in that case
     * the very same instance is returned.
     *
     * @throws IllegalArgumentException if an annotation in the command's type is invalid
     * @throws ValueIssueException      if the values could not be obtained
     */
    @SuppressWarnings("unchecked")
    public <M extends Message> M resolve(M command) {
        Objects.requireNonNull(command, "command");
        Demand demand = new Demand();
        collect(command, demand);
        if (demand.isEmpty()) {
            return command;
        }
        IssueResult issued = obtain(demand);
        Values values = new Values(issued);
        M completed = (M) fill(command, values);
        LOG.debug("resolved {}: {} uuid(s), {} random(s), {} sequence(s), timestamp={}",
                command.getDescriptorForType().getFullName(), demand.uuids, demand.randoms,
                demand.sequences.size(), demand.timestamp);
        return completed;
    }

    // ── Step 1: obtain the values ────────────────────────────────────────────

    private IssueResult obtain(Demand demand) {
        IssueCommand.Builder request = IssueCommand.newBuilder()
                .setTimestamp(demand.timestamp)
                .setUuids(demand.uuids)
                .setRandoms(demand.randoms);
        demand.sequences.forEach((name, count) ->
                request.addSequences(SequenceDemand.newBuilder().setName(name).setCount(count)));

        IssueResult result;
        try {
            result = IssueResult.parseFrom(submitter.submit(ValueIssuerStateMachine.NAME, request.build().toByteArray()));
        } catch (InvalidProtocolBufferException e) {
            throw new ValueIssueException("the cluster's answer is not an IssueResult -- do the servers "
                    + "run a fbtberger-raft version with named state machines?", e);
        } catch (Exception e) {
            throw new ValueIssueException("the issue command could not be committed -- is a "
                    + "ValueIssuerStateMachine registered as '" + ValueIssuerStateMachine.NAME
                    + "' on every server?", e);
        }
        if (result.getStatus() != IssueResult.Status.OK) {
            throw new ValueIssueException("the cluster refused to issue values: " + result.getStatus()
                    + (result.getStatus() == IssueResult.Status.NOT_STAMPED
                    ? " -- the leader did not prepare the command" : ""));
        }
        boolean complete = result.hasTimestampMillis() == demand.timestamp
                && result.getUuidsCount() == demand.uuids
                && result.getRandomsCount() == demand.randoms
                && result.getSequencesCount() == demand.sequences.size();
        if (!complete) {
            // Also what an empty answer looks like, i.e. a server that predates named
            // state machines and handed the issue command to its application.
            throw new ValueIssueException("the cluster's answer does not match the request -- do the "
                    + "servers run a fbtberger-raft version with named state machines?");
        }
        return result;
    }

    // ── Reading the annotations ──────────────────────────────────────────────

    /** Walks {@code message} and counts what its unset marked fields need. */
    private static void collect(Message message, Demand demand) {
        for (FieldDescriptor field : message.getDescriptorForType().getFields()) {
            ValueKind kind = kindOf(field);
            if (kind == ValueKind.VALUE_KIND_UNSPECIFIED) {
                for (Message child : children(message, field)) {
                    collect(child, demand);
                }
                continue;
            }
            validate(field, kind);
            if (isSet(message, field)) {
                continue;
            }
            switch (kind) {
                case TIMESTAMP -> demand.timestamp = true;
                case UUID -> demand.uuids++;
                case RANDOM -> demand.randoms++;
                case SEQUENCE -> demand.sequences.merge(sequenceName(field), 1, Integer::sum);
                default -> throw unsupported(field, kind);
            }
        }
    }

    /** Walks {@code message} in the same order as {@link #collect} and fills what it counted. */
    private static Message fill(Message message, Values values) {
        Message.Builder builder = null;
        for (FieldDescriptor field : message.getDescriptorForType().getFields()) {
            ValueKind kind = kindOf(field);
            if (kind == ValueKind.VALUE_KIND_UNSPECIFIED) {
                builder = fillChildren(message, field, values, builder);
                continue;
            }
            if (isSet(message, field)) {
                continue;
            }
            if (builder == null) {
                builder = message.toBuilder();
            }
            builder.setField(field, switch (kind) {
                case TIMESTAMP -> timestampValue(field, values.timestampMillis());
                case UUID -> uuidValue(field, values.nextUuid());
                case RANDOM -> randomValue(field, values.nextRandom());
                case SEQUENCE -> values.nextOf(sequenceName(field));
                default -> throw unsupported(field, kind);
            });
        }
        return builder == null ? message : builder.build();
    }

    private static Message.Builder fillChildren(Message message, FieldDescriptor field, Values values,
                                                Message.Builder builder) {
        if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
            return builder;
        }
        if (!field.isRepeated()) {
            if (!message.hasField(field)) {
                return builder;
            }
            Message child = (Message) message.getField(field);
            Message filled = fill(child, values);
            if (filled != child) {
                builder = builder == null ? message.toBuilder() : builder;
                builder.setField(field, filled);
            }
            return builder;
        }
        // Repeated messages and maps (a map is a repeated entry message with the
        // fields key = 1 and value = 2).
        List<?> elements = (List<?>) message.getField(field);
        List<Message> rebuilt = new ArrayList<>(elements.size());
        boolean changed = false;
        for (Object element : elements) {
            Message original = (Message) element;
            Message filled = field.isMapField() ? fillMapEntry(original, values) : fill(original, values);
            changed |= filled != original;
            rebuilt.add(filled);
        }
        if (changed) {
            builder = builder == null ? message.toBuilder() : builder;
            builder.clearField(field);
            for (Message element : rebuilt) {
                builder.addRepeatedField(field, element);
            }
        }
        return builder;
    }

    private static Message fillMapEntry(Message entry, Values values) {
        FieldDescriptor valueField = entry.getDescriptorForType().findFieldByNumber(2);
        if (valueField.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
            return entry;
        }
        Message value = (Message) entry.getField(valueField);
        Message filled = fill(value, values);
        return filled == value ? entry : entry.toBuilder().setField(valueField, filled).build();
    }

    /** The message values below an unmarked field, in the order {@link #fill} visits them. */
    private static List<Message> children(Message message, FieldDescriptor field) {
        if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
            return List.of();
        }
        if (!field.isRepeated()) {
            return message.hasField(field) ? List.of((Message) message.getField(field)) : List.of();
        }
        List<Message> children = new ArrayList<>();
        for (Object element : (List<?>) message.getField(field)) {
            Message child = (Message) element;
            if (field.isMapField()) {
                FieldDescriptor valueField = child.getDescriptorForType().findFieldByNumber(2);
                if (valueField.getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
                    return List.of();
                }
                child = (Message) child.getField(valueField);
            }
            children.add(child);
        }
        return children;
    }

    private static ValueKind kindOf(FieldDescriptor field) {
        FieldOptions options = field.getOptions();
        if (options.hasExtension(NondeterminismProto.resolve)) {
            return options.getExtension(NondeterminismProto.resolve);
        }
        // A descriptor built without our extension registry (a dynamic message)
        // keeps the option as an unknown field.
        UnknownFieldSet.Field raw = options.getUnknownFields().getField(NondeterminismProto.RESOLVE_FIELD_NUMBER);
        if (!raw.getVarintList().isEmpty()) {
            ValueKind kind = ValueKind.forNumber(raw.getVarintList().get(0).intValue());
            return kind == null ? ValueKind.VALUE_KIND_UNSPECIFIED : kind;
        }
        return ValueKind.VALUE_KIND_UNSPECIFIED;
    }

    private static String sequenceName(FieldDescriptor field) {
        FieldOptions options = field.getOptions();
        String name = options.getExtension(NondeterminismProto.sequence);
        if (name.isEmpty()) {
            UnknownFieldSet.Field raw =
                    options.getUnknownFields().getField(NondeterminismProto.SEQUENCE_FIELD_NUMBER);
            if (!raw.getLengthDelimitedList().isEmpty()) {
                name = raw.getLengthDelimitedList().get(0).toStringUtf8();
            }
        }
        return name.isEmpty() ? field.getFullName() : name;
    }

    private static boolean isSet(Message message, FieldDescriptor field) {
        if (field.hasPresence()) {
            return message.hasField(field);
        }
        return !message.getField(field).equals(field.getDefaultValue());
    }

    private static void validate(FieldDescriptor field, ValueKind kind) {
        if (field.isRepeated()) {
            throw invalid(field, "is repeated or a map; a marked field must be singular");
        }
        if (field.getRealContainingOneof() != null) {
            throw invalid(field, "is a member of a oneof; filling it would choose the oneof's case");
        }
        boolean allowed = switch (kind) {
            case TIMESTAMP -> is64BitInteger(field) || isString(field) || isTimestampMessage(field);
            case UUID -> isString(field) || isBytes(field);
            case RANDOM -> is64BitInteger(field) || is32BitInteger(field) || isBytes(field);
            case SEQUENCE -> is64BitInteger(field);
            default -> false;
        };
        if (!allowed) {
            throw invalid(field, "has type " + field.getType() + ", which " + kind + " does not allow");
        }
    }

    private static boolean is64BitInteger(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.LONG;
    }

    private static boolean is32BitInteger(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.INT;
    }

    private static boolean isString(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.STRING;
    }

    private static boolean isBytes(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.BYTE_STRING;
    }

    private static boolean isTimestampMessage(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && TIMESTAMP_TYPE.equals(field.getMessageType().getFullName());
    }

    private static IllegalArgumentException invalid(FieldDescriptor field, String why) {
        return new IllegalArgumentException("invalid (fbtberger.nondeterminism.resolve) on "
                + field.getFullName() + ": the field " + why);
    }

    private static IllegalArgumentException unsupported(FieldDescriptor field, ValueKind kind) {
        return new IllegalArgumentException("invalid (fbtberger.nondeterminism.resolve) on "
                + field.getFullName() + ": unknown kind " + kind);
    }

    // ── Step 2: writing the values in the field's own type ───────────────────

    private static Object timestampValue(FieldDescriptor field, long millis) {
        if (is64BitInteger(field)) {
            return millis;
        }
        if (isString(field)) {
            return Instant.ofEpochMilli(millis).toString();
        }
        return Timestamp.newBuilder()
                .setSeconds(Math.floorDiv(millis, 1000L))
                .setNanos((int) Math.floorMod(millis, 1000L) * 1_000_000)
                .build();
    }

    private static Object uuidValue(FieldDescriptor field, ByteString uuid) {
        if (isBytes(field)) {
            return uuid;
        }
        ByteBuffer bytes = uuid.asReadOnlyByteBuffer();
        return new UUID(bytes.getLong(), bytes.getLong()).toString();
    }

    private static Object randomValue(FieldDescriptor field, long random) {
        if (is64BitInteger(field)) {
            return random;
        }
        if (is32BitInteger(field)) {
            return (int) random;
        }
        return ByteString.copyFrom(ByteBuffer.allocate(Long.BYTES).putLong(random).array());
    }

    /** What one command needs; filled by {@link #collect}. */
    private static final class Demand {
        boolean timestamp;
        int uuids;
        int randoms;
        /** In first-seen order, which is the order of the grants in the answer. */
        final Map<String, Integer> sequences = new LinkedHashMap<>();

        boolean isEmpty() {
            return !timestamp && uuids == 0 && randoms == 0 && sequences.isEmpty();
        }
    }

    /** The issued values, handed out in the order {@link #fill} asks for them. */
    private static final class Values {
        private final IssueResult issued;
        private final Map<String, long[]> nextBySequence = new HashMap<>();
        private int uuid;
        private int random;

        Values(IssueResult issued) {
            this.issued = issued;
            for (SequenceGrant grant : issued.getSequencesList()) {
                nextBySequence.put(grant.getName(),
                        new long[] {grant.getFirst(), grant.getFirst() + Integer.toUnsignedLong(grant.getCount())});
            }
        }

        long timestampMillis() {
            return issued.getTimestampMillis();
        }

        ByteString nextUuid() {
            return issued.getUuids(uuid++);
        }

        long nextRandom() {
            return issued.getRandoms(random++);
        }

        long nextOf(String sequence) {
            long[] range = nextBySequence.get(sequence);
            if (range == null || range[0] >= range[1]) {
                throw new ValueIssueException("the cluster issued too few numbers of sequence " + sequence);
            }
            return range[0]++;
        }
    }
}
