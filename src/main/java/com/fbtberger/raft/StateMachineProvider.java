/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * Creates the state machines of one type that a {@link StateMachineCatalog} attaches while
 * the cluster runs, for example one per user of an application.
 *
 * <p>Every data server of a group must have a provider for every type that is registered
 * there. A server without one cannot apply the registration and stops at it.
 */
public interface StateMachineProvider {

    /** The type this provider creates; what a registration names. */
    String type();

    /**
     * Returns the state machine for a catalog entry, creating or reopening whatever it keeps
     * on this server.
     *
     * <p>Called under the Raft lock while the registration is applied, and again whenever this
     * server rebuilds its catalog: at a restart, when the log is replayed, and when a snapshot
     * is restored. So it must look at what is there. {@link CatalogEntry#registeredAt()} tells
     * a store created for this very registration from one left behind by something else.
     *
     * <p>It runs inside apply: the group applies nothing else until it returns.
     */
    StateMachine open(CatalogEntry entry);

    /**
     * Returns the state machine for an entry whose state arrives from another group: opened as
     * by {@link #open} and holding exactly what {@code section} holds, the snapshot section the
     * state machine wrote where it was frozen.
     *
     * <p>Called under the Raft lock while the entry that finishes the import is applied, at
     * log index {@code index}, and again when that entry is replayed after a restart. A
     * provider whose state machines keep their state outside the process must override this
     * and leave a store alone that already holds the import: restoring it once more would take
     * back what was applied behind it.
     */
    default StateMachine importFrom(CatalogEntry entry, long index, byte[] section) {
        StateMachine stateMachine = open(entry);
        if (stateMachine != null) {
            stateMachine.restoreSnapshot(section);
        }
        return stateMachine;
    }

    /**
     * The entry's state machine is no longer reachable on this server: it was retired, or the
     * catalog is being replaced by a snapshot's. Release what {@link #open} acquired; what
     * happens to stored data is the provider's decision.
     */
    default void close(CatalogEntry entry) {
    }
}
