/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

package com.fbtberger.raft.sharding;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;

/**
 * Assigns a key, for example a user, to one of a set of groups by rendezvous hashing
 * (highest random weight): every group gets a score for the key, and the group with the
 * highest score has the key.
 *
 * <p>What that gives: whoever knows the same group ids computes the same assignment, with no
 * table to keep. When a group is added, only keys that now score highest for the new group
 * change, about one in <i>n</i>; when any group is removed, only the keys of that group
 * change. The order in which the groups are given does not matter.
 *
 * <p>The score is the first eight bytes of SHA-256 over the group id, a zero byte and the
 * key, so it is the same on every platform and in every version of Java. Immutable.
 *
 * <p>The default {@link ShardingStrategy}; see {@link ShardingStrategyFactory#rendezvous()}.
 */
public final class RendezvousHash implements ShardingStrategy {

    private final List<String> groups;

    /**
     * @param groups the ids of the groups; at least one, none empty, none twice
     */
    public RendezvousHash(Collection<String> groups) {
        Objects.requireNonNull(groups, "groups");
        TreeSet<String> sorted = new TreeSet<>();
        for (String group : groups) {
            if (group == null || group.isEmpty() || group.indexOf('\0') >= 0) {
                throw new IllegalArgumentException("not a group id: '" + group + "'");
            }
            if (!sorted.add(group)) {
                throw new IllegalArgumentException("group '" + group + "' is given twice");
            }
        }
        if (sorted.isEmpty()) {
            throw new IllegalArgumentException("at least one group is needed");
        }
        this.groups = List.copyOf(sorted);
    }

    /** The group ids, sorted. */
    public List<String> groups() {
        return groups;
    }

    /** The group that has the key. */
    public String groupFor(String key) {
        Objects.requireNonNull(key, "key");
        String best = null;
        long bestScore = 0;
        for (String group : groups) {
            long score = score(group, key);
            // Sorted ids and a strict comparison: of two equal scores the smaller id wins, everywhere.
            if (best == null || Long.compareUnsigned(score, bestScore) > 0) {
                best = group;
                bestScore = score;
            }
        }
        return best;
    }

    static long score(String group, String key) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(group.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(key.getBytes(StandardCharsets.UTF_8));
            return ByteBuffer.wrap(digest.digest()).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every Java platform has SHA-256", e);
        }
    }
}
