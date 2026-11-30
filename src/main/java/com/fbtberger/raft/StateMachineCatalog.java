/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.CatalogCommand;
import com.fbtberger.raft.proto.CatalogEntryData;
import com.fbtberger.raft.proto.CatalogResult;
import com.fbtberger.raft.proto.CatalogSnapshot;
import com.fbtberger.raft.proto.CatalogStatus;
import com.fbtberger.raft.proto.RegisterStateMachine;
import com.fbtberger.raft.proto.RetireStateMachine;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The state machines a group attaches and closes while it runs. Its one domain is that
 * list; it is itself a named state machine, registered as {@value #NAME}.
 *
 * <p>A registration is a log entry. Applying it, every server asks the
 * {@link StateMachineProvider} of the entry's type for the state machine and attaches it to
 * the {@link StateMachineRegistry}. All servers do that at the same log index, so the entry
 * after it can already be a command for the new name. The list is the catalog's snapshot
 * section; restoring it attaches the same state machines again before their own sections
 * are restored.
 *
 * <p>A retired name stays in the list for good and leads to a {@link ClosedStateMachine}.
 * It is never given out again, so a late command for it can not reach another state machine.
 *
 * <h2>Checks come before the log</h2>
 * {@link #prepare(Leadership, byte[])} runs on the leader before the append and refuses a
 * command whose precondition does not hold: against the applied list, and against the
 * commands this leader has appended and not yet applied. So of two registrations of one name
 * only the first reaches the log. Apply still looks, because it must never corrupt the list;
 * what it finds wrong then is a technical error, reported in {@link CatalogResult}.
 *
 * <p>Not thread-safe by itself: everything but {@link #read} runs under the Raft lock.
 */
public final class StateMachineCatalog implements LeaderPreparation {

    /** The name the catalog is registered under. */
    public static final String NAME = "raft.catalog";

    /** Refused before the append: the command does not fit the catalog as it is or will be. */
    public static final class CatalogConflictException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public CatalogConflictException(String message) {
            super(message);
        }
    }

    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(StateMachineCatalog.class);

    private final Map<String, StateMachineProvider> providers = new HashMap<>();
    /** Sorted, so the snapshot is the same bytes on every server. */
    private final TreeMap<String, CatalogEntry> entries = new TreeMap<>();
    /** Leader only: names with a command appended under this leadership and not yet applied. */
    private final Set<String> pending = new HashSet<>();
    /** What {@link #read} hands out: replaced, never changed, after every change of the list. */
    private volatile CatalogSnapshot published = CatalogSnapshot.getDefaultInstance();
    private StateMachineRegistry registry;

    public StateMachineCatalog(List<StateMachineProvider> providers) {
        for (StateMachineProvider provider : providers) {
            if (this.providers.put(provider.type(), provider) != null) {
                throw new IllegalArgumentException(
                        "two state machine providers have the type '" + provider.type() + "'");
            }
        }
    }

    /** The registry this catalog attaches to; set once, by the registry's factory. */
    void bind(StateMachineRegistry stateMachines) {
        this.registry = stateMachines;
    }

    // ---- building commands -------------------------------------------------

    /** The command that registers a state machine of {@code type} under {@code name}. */
    public static byte[] register(String name, String type, byte[] parameters) {
        return CatalogCommand.newBuilder().setRegister(RegisterStateMachine.newBuilder()
                .setName(name).setType(type)
                .setParameters(com.google.protobuf.ByteString.copyFrom(parameters))).build().toByteArray();
    }

    /** The command that retires {@code name}; {@code redirect} may be empty. */
    public static byte[] retire(String name, String redirect) {
        return CatalogCommand.newBuilder().setRetire(RetireStateMachine.newBuilder()
                .setName(name).setRedirect(redirect)).build().toByteArray();
    }

    /** Reads what {@link #apply} returned. */
    public static CatalogResult result(byte[] applyResult) {
        try {
            return CatalogResult.parseFrom(applyResult);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("not a catalog result", e);
        }
    }

    /** Reads what {@link #read} returned: every entry, sorted by name. */
    public static List<CatalogEntry> entries(byte[] readResult) {
        try {
            List<CatalogEntry> list = new ArrayList<>();
            for (CatalogEntryData data : CatalogSnapshot.parseFrom(readResult).getEntriesList()) {
                list.add(fromData(data));
            }
            return list;
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("not a catalog listing", e);
        }
    }

    // ---- leader, before the append -----------------------------------------

    @Override
    public byte[] prepare(byte[] command) {
        throw new UnsupportedOperationException("the catalog needs to know whether the leader has caught up");
    }

    @Override
    public byte[] prepare(Leadership leadership, byte[] command) {
        if (!leadership.caughtUp()) {
            // Entries of earlier terms may still be unapplied; the list is not yet what it will be.
            throw new CatalogConflictException("this leader has not applied its first entry yet; try again");
        }
        CatalogCommand parsed = parse(command);
        String name = nameOf(parsed);
        if (pending.contains(name)) {
            throw new CatalogConflictException("another catalog command for '" + name + "' is on its way");
        }
        String problem = problemWith(parsed);
        if (problem == null && parsed.hasRegister() && !providers.containsKey(parsed.getRegister().getType())) {
            problem = "no provider for type '" + parsed.getRegister().getType() + "'; known: "
                    + new TreeMap<>(providers).keySet();
        }
        if (problem != null) {
            throw new CatalogConflictException(problem);
        }
        return command;
    }

    @Override
    public void appended(byte[] command) {
        pending.add(nameOf(parse(command)));
    }

    @Override
    public void leadershipLost() {
        pending.clear();
    }

    /** Why the command does not fit the applied list, or {@code null} if it does. */
    private String problemWith(CatalogCommand command) {
        switch (command.getCommandCase()) {
            case REGISTER -> {
                RegisterStateMachine register = command.getRegister();
                try {
                    StateMachineRegistry.validateName(register.getName());
                } catch (IllegalArgumentException e) {
                    return e.getMessage();
                }
                if (entries.containsKey(register.getName())) {
                    return "'" + register.getName() + "' is already in the catalog as "
                            + entries.get(register.getName()).status();
                }
                if (registry.knows(register.getName())) {
                    return "'" + register.getName() + "' is a state machine fixed at start";
                }
                // Whether this server has a provider for the type is not asked here: the list
                // must come out the same on every server, and a server without one stops.
                return null;
            }
            case RETIRE -> {
                CatalogEntry entry = entries.get(command.getRetire().getName());
                if (entry == null) {
                    return "'" + command.getRetire().getName() + "' is not in the catalog";
                }
                if (entry.status() != CatalogEntry.Status.ACTIVE) {
                    return "'" + entry.name() + "' is already " + entry.status();
                }
                return null;
            }
            default -> {
                return "an empty catalog command";
            }
        }
    }

    // ---- every server, at apply --------------------------------------------

    @Override
    public byte[] apply(byte[] command) {
        throw new UnsupportedOperationException("the catalog records the index of a registration");
    }

    @Override
    public byte[] apply(long index, byte[] command) {
        CatalogCommand parsed = parse(command);
        pending.remove(nameOf(parsed));
        String problem = problemWith(parsed);
        if (problem != null) {
            LOG.warn("catalog command at index {} not applied: {}", index, problem);
            return CatalogResult.newBuilder().setApplied(false).setError(problem).build().toByteArray();
        }
        switch (parsed.getCommandCase()) {
            case REGISTER -> {
                RegisterStateMachine register = parsed.getRegister();
                CatalogEntry entry = new CatalogEntry(register.getName(), register.getType(),
                        register.getParameters(), CatalogEntry.Status.ACTIVE, index, "");
                open(entry);
                entries.put(entry.name(), entry);
                LOG.info("registered state machine '{}' of type '{}' at index {}", entry.name(), entry.type(), index);
            }
            case RETIRE -> {
                CatalogEntry retired = entries.get(parsed.getRetire().getName()).retired(parsed.getRetire().getRedirect());
                close(retired);
                providers.get(retired.type()).close(retired);
                entries.put(retired.name(), retired);
                LOG.info("retired state machine '{}' at index {}", retired.name(), index);
            }
            default -> throw new IllegalStateException("unreachable: checked above");
        }
        publish();
        return CatalogResult.newBuilder().setApplied(true).build().toByteArray();
    }

    private void open(CatalogEntry entry) {
        StateMachineProvider provider = providers.get(entry.type());
        if (provider == null) {
            // Only reachable from a snapshot or a replay: this server lacks what the group has.
            throw new IllegalStateException("the catalog holds '" + entry.name() + "' of type '" + entry.type()
                    + "' and this server has no provider for that type");
        }
        StateMachine stateMachine = provider.open(entry);
        if (stateMachine == null) {
            throw new IllegalStateException("the provider for type '" + entry.type() + "' opened nothing for '"
                    + entry.name() + "'");
        }
        registry.attach(entry.name(), stateMachine);
    }

    private void close(CatalogEntry retired) {
        registry.close(retired.name(), new ClosedStateMachine(retired.name(), retired.status().name(),
                retired.redirect()));
    }

    // ---- reads --------------------------------------------------------------

    /** The whole list, whatever the query: see {@link #entries(byte[])}. */
    @Override
    public byte[] read(byte[] query) {
        return published.toByteArray();
    }

    /** How many entries have the status; for metrics and tests. */
    public long count(CatalogEntry.Status status) {
        CatalogStatus wanted = toData(status);
        return published.getEntriesList().stream().filter(e -> e.getStatus() == wanted).count();
    }

    // ---- snapshot ------------------------------------------------------------

    @Override
    public byte[] takeSnapshot() {
        return published.toByteArray();
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        CatalogSnapshot restored;
        try {
            restored = CatalogSnapshot.parseFrom(snapshot);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("the catalog's snapshot section is not readable", e);
        }
        for (CatalogEntry entry : entries.values()) {
            if (entry.status() == CatalogEntry.Status.ACTIVE) {
                providers.get(entry.type()).close(entry);
            }
        }
        entries.clear();
        pending.clear();
        registry.forgetAttachedAndClosed();
        for (CatalogEntryData data : restored.getEntriesList()) {
            CatalogEntry entry = fromData(data);
            if (entry.status() == CatalogEntry.Status.ACTIVE) {
                open(entry);
            } else {
                close(entry);
            }
            entries.put(entry.name(), entry);
        }
        publish();
    }

    private void publish() {
        CatalogSnapshot.Builder snapshot = CatalogSnapshot.newBuilder();
        for (CatalogEntry entry : entries.values()) {
            snapshot.addEntries(CatalogEntryData.newBuilder()
                    .setName(entry.name()).setType(entry.type()).setParameters(entry.parameters())
                    .setStatus(toData(entry.status())).setRegisteredAt(entry.registeredAt())
                    .setRedirect(entry.redirect()));
        }
        published = snapshot.build();
    }

    // ---- encoding -------------------------------------------------------------

    private static CatalogCommand parse(byte[] command) {
        try {
            return CatalogCommand.parseFrom(command);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("not a catalog command", e);
        }
    }

    private static String nameOf(CatalogCommand command) {
        return switch (command.getCommandCase()) {
            case REGISTER -> command.getRegister().getName();
            case RETIRE -> command.getRetire().getName();
            default -> "";
        };
    }

    private static CatalogStatus toData(CatalogEntry.Status status) {
        return status == CatalogEntry.Status.ACTIVE ? CatalogStatus.CATALOG_ACTIVE : CatalogStatus.CATALOG_RETIRED;
    }

    private static CatalogEntry fromData(CatalogEntryData data) {
        CatalogEntry.Status status = switch (data.getStatus()) {
            case CATALOG_ACTIVE -> CatalogEntry.Status.ACTIVE;
            case CATALOG_RETIRED -> CatalogEntry.Status.RETIRED;
            default -> throw new IllegalArgumentException("catalog entry '" + data.getName() + "' has no status");
        };
        return new CatalogEntry(data.getName(), data.getType(), data.getParameters(), status,
                data.getRegisteredAt(), data.getRedirect());
    }
}
