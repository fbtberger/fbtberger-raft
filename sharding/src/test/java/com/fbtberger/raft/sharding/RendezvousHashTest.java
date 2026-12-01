/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

package com.fbtberger.raft.sharding;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RendezvousHashTest {

    private static final List<String> USERS = users(10_000);

    @Test
    void theSameGroupsGiveTheSameAssignmentInAnyOrder() {
        RendezvousHash one = new RendezvousHash(List.of("g1", "g2", "g3"));
        RendezvousHash other = new RendezvousHash(List.of("g3", "g1", "g2"));

        for (String user : USERS) {
            assertThat(other.groupFor(user)).isEqualTo(one.groupFor(user));
        }
        assertThat(other.groups()).containsExactly("g1", "g2", "g3");
    }

    @Test
    void theAssignmentIsFixedByTheAlgorithmNotByTheJvm() {
        // Computed once and written down: a change of the score would move every user.
        RendezvousHash hash = new RendezvousHash(List.of("g1", "g2"));

        assertThat(RendezvousHash.score("g1", "alice")).isEqualTo(EXPECTED_SCORE_G1_ALICE);
        assertThat(hash.groupFor("alice")).isEqualTo(EXPECTED_GROUP_ALICE);
        assertThat(hash.groupFor("f81d4fae-7dec-11d0-a765-00a0c91e6bf6")).isEqualTo(EXPECTED_GROUP_UUID);
    }

    @Test
    void aSingleGroupHasEveryKey() {
        RendezvousHash hash = new RendezvousHash(List.of("g1"));

        assertThat(USERS).allSatisfy(user -> assertThat(hash.groupFor(user)).isEqualTo("g1"));
    }

    @Test
    void anAddedGroupOnlyTakesKeysAndTakesAboutItsShare() {
        RendezvousHash before = new RendezvousHash(List.of("g1", "g2"));
        RendezvousHash after = new RendezvousHash(List.of("g1", "g2", "g3"));

        int moved = 0;
        for (String user : USERS) {
            if (!after.groupFor(user).equals(before.groupFor(user))) {
                assertThat(after.groupFor(user)).isEqualTo("g3");
                moved++;
            }
        }
        assertThat(moved).isBetween(USERS.size() / 3 - 300, USERS.size() / 3 + 300);
    }

    @Test
    void aRemovedGroupOnlyGivesItsOwnKeysAwayWhicheverGroupItIs() {
        RendezvousHash before = new RendezvousHash(List.of("g1", "g2", "g3"));
        for (String removed : before.groups()) {
            List<String> rest = new ArrayList<>(before.groups());
            rest.remove(removed);
            RendezvousHash after = new RendezvousHash(rest);

            for (String user : USERS) {
                if (!before.groupFor(user).equals(removed)) {
                    assertThat(after.groupFor(user)).isEqualTo(before.groupFor(user));
                }
            }
        }
    }

    @Test
    void theKeysAreSpreadEvenly() {
        RendezvousHash hash = new RendezvousHash(List.of("g1", "g2", "g3", "g4"));
        Map<String, Integer> count = new HashMap<>();
        USERS.forEach(user -> count.merge(hash.groupFor(user), 1, Integer::sum));

        assertThat(count).hasSize(4);
        assertThat(count.values()).allSatisfy(n -> assertThat(n).isBetween(2_300, 2_700));
    }

    @Test
    void groupsThatCannotBeToldApartAreRefused() {
        assertThatThrownBy(() -> new RendezvousHash(List.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RendezvousHash(List.of("g1", "g1"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RendezvousHash(List.of("g1", ""))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RendezvousHash(List.of("g\0x"))).isInstanceOf(IllegalArgumentException.class);
    }

    private static List<String> users(int n) {
        java.util.Random random = new java.util.Random(20261130);
        List<String> users = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            users.add(new UUID(random.nextLong(), random.nextLong()).toString());
        }
        return users;
    }

    private static final long EXPECTED_SCORE_G1_ALICE = -2653249568618829996L;
    private static final String EXPECTED_GROUP_ALICE = "g1";
    private static final String EXPECTED_GROUP_UUID = "g2";
}
