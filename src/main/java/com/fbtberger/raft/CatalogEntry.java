/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.google.protobuf.ByteString;

import java.util.Objects;

/**
 * One state machine in a {@link StateMachineCatalog}.
 *
 * @param name         the name commands and queries address it by
 * @param type         which {@link StateMachineProvider} creates it
 * @param parameters   for the provider alone, fixed at registration
 * @param status       whether it is reachable
 * @param registeredAt the log index of its registration
 * @param redirect     for a frozen or retired entry: where its state is going or lives now, or empty
 */
public record CatalogEntry(String name, String type, ByteString parameters, Status status,
                           long registeredAt, String redirect) {

    /**
     * Whether commands reach the state machine. {@code FROZEN}: its state is fixed, queries
     * are answered, commands are refused. {@code IMPORTING}: the name is reserved for state
     * that is arriving from another group; nothing is attached yet.
     */
    public enum Status { ACTIVE, RETIRED, FROZEN, IMPORTING }

    public CatalogEntry {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(parameters, "parameters");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(redirect, "redirect");
    }

    CatalogEntry retired(String redirectTo) {
        return new CatalogEntry(name, type, parameters, Status.RETIRED, registeredAt, redirectTo);
    }

    CatalogEntry frozen(String redirectTo) {
        return new CatalogEntry(name, type, parameters, Status.FROZEN, registeredAt, redirectTo);
    }

    CatalogEntry active() {
        return new CatalogEntry(name, type, parameters, Status.ACTIVE, registeredAt, "");
    }
}
