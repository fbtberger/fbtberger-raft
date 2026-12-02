/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

package com.fbtberger.raft.sharding;

import java.util.List;

/**
 * Decides which Raft group holds a key, for example a user. This is the exchangeable part of
 * sharding: everything that routes, gates or moves keys asks a {@code ShardingStrategy}, never
 * a particular algorithm. {@link RendezvousHash} is the default.
 *
 * <p>An implementation must be deterministic and must not depend on local state: every
 * front-end, every server and every operator tool computes the same group from the same
 * group ids, without asking anyone. Changing the strategy of a running deployment changes
 * where keys belong; the keys that land elsewhere have to be moved (rebalanced) afterwards.
 */
public interface ShardingStrategy {

    /** The ids of all groups keys can be assigned to. */
    List<String> groups();

    /**
     * @param key the key to place, never null
     * @return one of {@link #groups()}, the same for the same key and groups everywhere
     */
    String groupFor(String key);
}
