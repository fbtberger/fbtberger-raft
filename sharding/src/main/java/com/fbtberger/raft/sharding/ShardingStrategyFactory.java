/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

package com.fbtberger.raft.sharding;

import java.lang.reflect.InvocationTargetException;
import java.util.Collection;

/**
 * Builds the {@link ShardingStrategy} for a list of group ids. The group ids come from the
 * configuration of whoever needs a strategy (front-end, server, tool); the factory decides
 * the algorithm. Register a bean of this type to exchange the algorithm in a Spring context.
 */
@FunctionalInterface
public interface ShardingStrategyFactory {

    /**
     * @param groups the ids of the groups; at least one, none empty, none twice
     */
    ShardingStrategy over(Collection<String> groups);

    /** The default: rendezvous hashing ({@link RendezvousHash}). */
    static ShardingStrategyFactory rendezvous() {
        return RendezvousHash::new;
    }

    /**
     * The factory named by a class name, for code without a Spring context (operator tools).
     *
     * @param className a class implementing {@code ShardingStrategyFactory} with a public
     *                  no-argument constructor; null or blank gives {@link #rendezvous()}
     */
    static ShardingStrategyFactory named(String className) {
        if (className == null || className.isBlank()) {
            return rendezvous();
        }
        try {
            Class<?> type = Class.forName(className.trim());
            if (!ShardingStrategyFactory.class.isAssignableFrom(type)) {
                throw new IllegalArgumentException(className + " is not a " + ShardingStrategyFactory.class.getName());
            }
            return (ShardingStrategyFactory) type.getConstructor().newInstance();
        } catch (ClassNotFoundException | NoSuchMethodException | InstantiationException
                 | IllegalAccessException | InvocationTargetException e) {
            throw new IllegalArgumentException("cannot create the sharding strategy factory " + className, e);
        }
    }
}
