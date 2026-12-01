# Specification: Resolving non-deterministic values before Raft apply

Version 2, 27 November 2026; moved 1 December 2026. Applies to `fbtberger-raft`:
the value issuer in package `com.fbtberger.raft.nondeterminism`, and the named
state machines and `LeaderPreparation` it builds on. Until 1 December 2026 the
value issuer lived in `fbtberger-common` (package
`com.fbtberger.common.replication.nondeterminism`).

Version 2 replaces the wrapper of version 1. The issuer no longer sits around
the application state machine and no longer recognises its commands by a
reserved prefix. It is a state machine of its own, and Raft routes each log
entry to the state machine the entry names.

## 1 Summary

A command that needs a timestamp, a UUID, a random number or a sequence number
gets those values from the Raft leader before it is submitted, so the
application state machine only ever sees finished commands. The extension lives
in `fbtberger-raft` (package `com.fbtberger.raft.nondeterminism`), beside the
named state machines and the optional leader-side hook it uses.

The words MUST, MUST NOT and MAY are requirements on the implementation.

| Decision | Consequence |
| --- | --- |
| Values are fixed on the leader only | Neither the client nor a follower chooses a value |
| The component obtains the values first, then sends the completed command | Two log entries per command that needs values |
| The leader writes issued values to the log | Issuer state is replicated and snapshotted; no value is issued twice across a leader change |
| Fields are marked by Protobuf annotations | A custom field option, no text placeholders |
| A retry after a leader change is acceptable | The only cost is issue entries in the log whose values were never used |
| A state machine deals with exactly one domain | The issuer is a separate state machine beside the application's. Raft, not a state machine, decides who applies an entry |

## 2 Problem and goals

Raft only keeps replicas identical if every server computes the same result
from the same log entry. A state machine that reads the clock, draws a random
number or asks a database for the next id inside `apply` breaks that silently.

Goals:

- A command author marks a field in the `.proto` file and never writes code to fill it.
- Every value is chosen on the leader and is part of the replicated log.
- A sequence number is never issued twice, also across leader changes, restarts and snapshots.
- Issued timestamps never go backwards, even when a new leader's clock is behind.
- A command without marked fields costs nothing extra.
- The application state machine does not know the issuer exists: it is not
  wrapped, sees no issue command, and its snapshot contains only its own state.

Non-goals:

- Results of external calls (HTTP, database lookups). The leader would have to block for them.
- Exactly-once execution of a retried command. That is the job of client sessions in `fbtberger-raft`; section 7 says how the two fit together.
- Commands that are not Protobuf messages, such as text commands. Only Protobuf messages carry annotations.

## 3 Flow

The resolver first obtains the values through the log, then sends the completed
command. Only the leader chooses a value, in message 2.

![Sequence diagram](nondeterminism-sequence.svg)

Step 1, obtain values:

1. The resolver collects the unset marked fields of the command and sends one
   issue command, a serialized `IssueCommand`, to the leader. It addresses the
   state machine named `fbt.values`.
2. The leader looks the name up in its registry. The issuer implements
   `LeaderPreparation`, so the leader calls its `prepare` before the append.
   The issuer writes the leader's clock in milliseconds and a 32-byte random
   seed into the command. This is the only place a clock or a random source is
   read.
3. The leader appends the stamped command as a `NamedCommand` entry for
   `fbt.values` and replicates it.
4. Every node hands the entry to its issuer and to no other state machine. The
   issuer computes the timestamp as the larger of the stamped clock and the
   last issued timestamp, takes the next numbers of each requested sequence,
   and derives UUIDs and random numbers from the seed with SHA-256 over seed,
   kind and position.
5. The result of `apply` on the leader is an `IssueResult`, returned to the
   resolver like any command result.

Step 2, send the command:

6. The resolver writes the values into the marked fields.
7. It submits the completed command to the application state machine (the
   empty name).
8. The leader appends it as a plain command entry and replicates it. Nothing
   is prepared: the application state machine does not implement
   `LeaderPreparation`.
9. Every node hands the entry to its application state machine. The issuer
   does not see it.
10. The caller receives the application state machine's result.

No byte sequence is reserved. An application command may contain anything; what
decides who applies an entry is the kind of the log entry and the name it
carries, never the command's content.

## 4 Protobuf annotations

A field is marked with the custom field option `resolve`; a sequence may be
named with `sequence`. Both are defined in `fbtberger/nondeterminism.proto`.

```proto
enum ValueKind {
  VALUE_KIND_UNSPECIFIED = 0;
  TIMESTAMP = 1;
  UUID = 2;
  RANDOM = 3;
  SEQUENCE = 4;
}

extend google.protobuf.FieldOptions {
  ValueKind resolve = 50701;
  string sequence = 50702;
}
```

Use in a command:

```proto
import "fbtberger/nondeterminism.proto";

message CreateOrder {
  int64 order_id = 1 [(fbtberger.nondeterminism.resolve) = SEQUENCE,
                      (fbtberger.nondeterminism.sequence) = "orders"];
  string correlation_id = 2 [(fbtberger.nondeterminism.resolve) = UUID];
  int64 created_at = 3 [(fbtberger.nondeterminism.resolve) = TIMESTAMP];
  int64 salt = 4 [(fbtberger.nondeterminism.resolve) = RANDOM];
  string customer = 5;
}
```

| Kind | Allowed field types | Value |
| --- | --- | --- |
| TIMESTAMP | 64-bit integer, `string`, `google.protobuf.Timestamp` | Milliseconds since the epoch, an ISO-8601 UTC instant, or the Timestamp message. All TIMESTAMP fields of one command get the same value. |
| UUID | `string`, `bytes` | A version 4 UUID, canonical text or 16 bytes. Each field gets its own. |
| RANDOM | 64-bit integer, 32-bit integer, `bytes` | 64 random bits, the low 32 bits, or 8 bytes. Each field gets its own. |
| SEQUENCE | 64-bit integer | The next number of the named sequence, starting at 1. Without `sequence`, the name is the field's full name, for example `shop.CreateOrder.order_id`. |

Rules for the resolver:

1. It MUST fill a marked field only if the field is unset. A field without
   presence is unset when it holds its default value (0, empty string, empty
   bytes). A value set by the caller MUST stay unchanged.
2. It MUST descend into set message fields, into the elements of repeated
   message fields and into message values of map fields.
3. It MUST reject a command with `IllegalArgumentException` when a marked field
   is repeated, is a map, is a member of a `oneof`, or has a type the kind does
   not allow. No request is sent in that case.
4. It MUST fetch all values of one command in a single request.
5. It MUST NOT contact the leader for a command that has no unset marked field.

## 5 Components

![Class diagram](nondeterminism-classes.svg)

| Component | Repository | Responsibility |
| --- | --- | --- |
| `StateMachineRegistry` | fbtberger-raft | The application state machine plus named ones. Resolves a name, and packs and unpacks one snapshot section per state machine. |
| `StateMachineRegistration` | fbtberger-raft | Spring bean type that adds one named state machine to the node. The application's stays the only `StateMachine` bean. |
| `LogEntry.named_command` | fbtberger-raft | Third kind of log entry beside `command` and `configuration`: a state machine name and the command bytes. |
| `LeaderPreparation` | fbtberger-raft | Optional interface with `prepare(byte[])`. Called on the leader only, once per submission, before the append, and only for a state machine that implements it. `StateMachine` itself has no such hook. |
| `RaftNode.submitCommand(name, command)` | fbtberger-raft | Looks up the state machine, prepares if it asks for it, appends a plain or a named entry. An unknown name fails the request and appends nothing. |
| `RaftClient.submit(name, command)` | fbtberger-raft | The same over gRPC (`SubmitRequest.state_machine`). |
| `nondeterminism.proto` | fbtberger-raft | The field options `resolve` and `sequence`, and the messages `IssueCommand`, `LeaderStamp`, `IssueResult` and `IssuerSnapshot`. |
| `ValueIssuerStateMachine` | fbtberger-raft | A state machine with one domain, registered as `fbt.values`. Stamps issue commands in `prepare`, issues values in `apply`, and snapshots its own state. It never sees an application command. |
| `LeaderValueSource` | fbtberger-raft | The leader's clock and random source. Replaceable in tests. |
| `NondeterminismResolver` | fbtberger-raft | Client side. Reads the annotations, obtains the values, fills the fields, submits the command. |
| `CommandSubmitter` | fbtberger-raft | Port with one method, `byte[] submit(String stateMachine, byte[] command)`. Bound to `RaftClient.submit` or to `RaftNode.submitCommand`. |
| `IssueListener`, `MicrometerIssueListener` | fbtberger-raft | Counters `fbtberger.nondeterminism.issued` (tag `kind`) and `fbtberger.nondeterminism.refused` (tag `status`). |
| `NondeterminismConfiguration` | fbtberger-raft | Spring configuration for a client: the resolver. |
| `ValueIssuerConfiguration`, `NondeterminismMetricsConfiguration` | fbtberger-raft | Spring configurations for a server node: the issuer as a `StateMachineRegistration`, and the Micrometer listener. |

The issue command and its answer:

```proto
message IssueCommand {
  bool timestamp = 1;
  uint32 uuids = 2;
  uint32 randoms = 3;
  repeated SequenceDemand sequences = 4;
  LeaderStamp stamp = 15;   // written by the leader only
}

message SequenceDemand { string name = 1; uint32 count = 2; }

message LeaderStamp { int64 clock_millis = 1; bytes seed = 2; }

message IssueResult {
  enum Status { OK = 0; NOT_STAMPED = 1; MALFORMED = 2; LIMIT_EXCEEDED = 3; }
  Status status = 1;
  optional int64 timestamp_millis = 2;
  repeated bytes uuids = 3;        // 16 bytes each
  repeated fixed64 randoms = 4;
  repeated SequenceGrant sequences = 5;
}

message SequenceGrant { string name = 1; int64 first = 2; uint32 count = 3; }
```

Wiring with Spring, on a server node:

```java
@Configuration
@Import({RaftNodeConfiguration.class, ValueIssuerConfiguration.class,
         NondeterminismMetricsConfiguration.class})
class OrdersNodeConfiguration {

    @Bean StateMachine stateMachine() {   // the application's, and the only StateMachine bean
        return new OrdersStateMachine();
    }
}
```

and in a client:

```java
@Configuration
@Import(NondeterminismConfiguration.class)
class OrdersClientConfiguration {

    @Bean CommandSubmitter commandSubmitter(RaftClient client) {
        return client::submit;
    }
}
```

Without Spring, a node is built with
`new StateMachineRegistry(orders, Map.of(ValueIssuerStateMachine.NAME, new ValueIssuerStateMachine()))`.

Dependencies: none beyond those `fbtberger-raft` already has (`protobuf-java`,
Micrometer, Spring context, SLF4J). In `fbtberger-common` Micrometer and Spring
were compile-only; in `fbtberger-raft` they are regular dependencies anyway.

## 6 Guarantees and failure cases

The issuer's state is the last issued timestamp, the last number of every
sequence and the log index of the last issue command it applied.

1. **Determinism.** `apply` MUST NOT read a clock or a random source. It
   computes every value from the log entry and the issuer state alone.
2. **Unique sequence numbers.** A number of a sequence is issued at most once in
   the life of the cluster. Gaps are allowed.
3. **Monotonic time.** The issued timestamp is the larger of the leader's clock
   and the last issued timestamp. It never decreases in log order.
4. **Leader-only stamp.** The leader MUST overwrite any stamp a client put into
   an issue command. A client cannot choose the clock or the seed.
5. **Snapshots.** The issuer's snapshot is its own state, a serialized
   `IssuerSnapshot`, and nothing else. Raft stores it in the section named
   `fbt.values` of the snapshot container, next to the application's section:
   the 8-byte magic `00 46 42 54 53 4D 53 01`, then per state machine a 2-byte
   name length, the name, a 4-byte length and the bytes. A node without named
   state machines keeps writing the application's snapshot alone, unchanged.
6. **Refusals are results.** A refused issue command changes no state and is
   answered identically on every node; `apply` never throws for it.
7. **Separation.** A log entry is applied by exactly one state machine. The
   issuer MUST NOT be handed an application command, and the application state
   machine MUST NOT be handed an issue command.
8. **Same names everywhere.** Every server of a cluster MUST register the
   issuer. A server that has no state machine for a committed entry's name
   fails to apply it instead of skipping it.

| Situation | Behaviour |
| --- | --- |
| Leader changes between the two steps | The issued values are committed and stay valid. The completed command goes to the new leader. |
| Leader loses its term before the issue command commits | The request fails. The resolver reports it; a new attempt gets new values. |
| The completed command is retried | It carries the same values every time. Sent through `RaftClient`, a retry inside one `submit` call keeps its session sequence number and is applied once. |
| The issue command is retried | A retry inside one `RaftClient.submit` call is answered with the values issued first. A new call issues new values; the earlier ones are unused entries in the log. |
| An issue command reaches the log without a stamp | `apply` issues nothing and answers `NOT_STAMPED` on every server. The resolver reports an error. |
| The leader has no state machine named `fbt.values` | The request fails with `UnknownStateMachineException`, nothing is appended, and the resolver reports that the issuer is not registered. |
| A server predates named state machines | It ignores the name and hands the issue command to its application state machine. The resolver detects that the answer is no `IssueResult` and reports it. Upgrade all servers first. |
| An issue command asks for more than 10,000 values | `apply` issues nothing and answers `LIMIT_EXCEEDED`. |
| A new leader's clock is behind | Timestamps stay at the last issued value until the clock passes it. |
| A leader's clock is far ahead | All later timestamps stay at that value until real time catches up. Clock synchronisation between the nodes is assumed. |
| A snapshot from before the issuer was registered is restored | It has no container and goes to the application state machine as it is. The issuer is restored from an empty snapshot and starts with nothing issued. |
| A snapshot has a section for a state machine the server does not have | The restore fails and changes nothing. The state would otherwise be dropped silently. |

The two steps are not one atomic operation. Other commands may be applied
between them, so a timestamp reflects when the values were issued, not the log
position of the completed command.

## 7 Costs, testing and open points

A command with at least one unset marked field costs one extra log entry and
one extra round trip to the leader. A command without one costs nothing. On the
leader, `prepare` runs under the Raft lock and does one Protobuf parse and one
32-byte draw from `SecureRandom`, for issue commands only. An application
command is neither parsed nor inspected on its way into the log.

Tests:

| Test class | Covers |
| --- | --- |
| `LeaderPreparationTest` (fbtberger-raft) | `prepare` runs on the leader, its result is appended and applied, a failure appends nothing, a follower never calls it, a state machine without the interface is left alone |
| `NamedStateMachineTest` (fbtberger-raft) | A plain command reaches only the application, a named one only its state machine; the log entry kinds; unknown names; queries by name; both states survive snapshot and restart |
| `StateMachineRegistryTest` (fbtberger-raft) | Names, the snapshot container byte by byte, snapshots without a container, unknown and cut-off sections |
| `ValueIssuerStateMachineTest` | Issuing, monotonic time, determinism across three replicas, replay, refusals, separation from the application, snapshots |
| `NondeterminismResolverTest` | Every kind and field type, nested, repeated and map messages, pre-filled fields, invalid annotations, error reporting, retries |
| `MicrometerIssueListenerTest` | Counters, and that a failing listener cannot change a result |
| `NondeterminismConfigurationTest` | The Spring wiring |
| `NondeterminismRaftEndToEndTest` | A real single-node `RaftNode`, including restart from a Raft snapshot |
| `NondeterminismThreeNodeFailoverTest` | Three real `RaftNode`s over in-memory gRPC: the leader is killed, the new leader counts on from the log, time holds when its clock is behind, and the killed node catches up to the same numbers |

Exactly-once:

- `fbtberger-raft` has client sessions. `RaftClient` gives every command a
  client id and a sequence number and keeps both across its retries, also for a
  named state machine. The cluster applies such a command once and answers a
  repeat with the first result, whoever is leader by then.
- A `CommandSubmitter` that is `raftClient::submit` therefore gets both steps
  applied once: the issue command and the completed command.
- A repeat still passes `LeaderPreparation.prepare` and is appended again. It
  is not applied, so the values stamped into the repeat are never issued.
- The session belongs to one `RaftClient` instance. A client process that
  restarts starts a new session, and a command it sends again counts as new.
  An application that needs more than that MUST make its command idempotent.
- A `CommandSubmitter` that calls `RaftNode.submitCommand` without a client id
  has no session.

Open points:

- Rolling upgrade: all servers need the new `fbtberger-raft` and the registered
  issuer before the first client sends an annotated command. A server that
  predates named commands reads such an entry as an empty application command.
- Sequence blocks: the resolver could fetch numbers in blocks to save log
  entries. Not part of this version.
