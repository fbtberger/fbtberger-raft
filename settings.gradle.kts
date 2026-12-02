/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

rootProject.name = "fbtberger-raft"

// fbtberger/nondeterminism.proto as an artifact of its own (com.fbtberger:fbtberger-raft-nondeterminism-proto),
// so a service's command module can import it without the consensus library. See its build file.
include(":fbtberger-raft-nondeterminism-proto")
project(":fbtberger-raft-nondeterminism-proto").projectDir = file("nondeterminism-proto")

// Which Raft group holds a key (ShardingStrategy, rendezvous hashing) as an artifact of its own
// (com.fbtberger:fbtberger-raft-sharding), so a front-end can route without the consensus library.
include(":fbtberger-raft-sharding")
project(":fbtberger-raft-sharding").projectDir = file("sharding")
