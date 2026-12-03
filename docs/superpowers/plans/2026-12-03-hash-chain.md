# Hash Chain, Pluggable Anchor and Inline Projections Implementation Plan (kotmod 0.5.0)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Opt-in tamper evidence for an aggregate kind (every event carries a hash link and a fingerprint of the stored state; kotmod verifies both, and an outside anchor's head if one is plugged in, whenever it loads a chained aggregate, and any mismatch fails the command before anything is written), plus inline projections written from a command's events in its own transaction.

**Architecture:** A pure `ChainLinks` encoding and a pure `ChainVerifier` sit beside `AggregateManager`. `AggregateManager` takes an optional `Chaining` config (state serializer, anchor, which events are anchored). The read phase loads the chain and verifies it; between deciding and writing it proposes the new head to the anchor with no transaction open; the write transaction stores the links and checks the state round-trips; after the commit it confirms the head. `ChainAnchor`'s functions are `suspend`, so implementers choose their own I/O. The default anchor is none.

**Tech Stack:** Kotlin, kotlinx.serialization, kotlinx.coroutines, JDBC/Postgres, JUnit 5, Testcontainers.

**Spec:** Tailscript's `~/projects/tailscript/docs/superpowers/specs/2026-12-03-post-quantum-cryptography-design.md`, section 6 (the chain, the state hash, "tampering makes the command fail", "why the anchor", "how it fits kotmod's command handling", "keeping the main app and the signer in step"). Inline projections: Tailscript's gap analysis I15 (`docs/superpowers/specs/2026-11-16-launch-gap-analysis.md`), woven in by the founder, 3 Dec 2026. This is build 1 of 7 (`~/projects/tailscript/docs/superpowers/plans/2026-12-03-post-quantum-builds.md`). Work in `~/projects/kotmod`.

## Global Constraints

- kotmod stays technical and standalone: nothing in it names Tailscript, a signer, KMS or any domain concept. The anchor is an interface; the default is none.
- Chaining is opt-in per `AggregateManager`; an `AggregateManager` built without `Chaining` behaves exactly as in 0.4.0 (every existing test passes unchanged).
- `ChainAnchor`'s functions are `suspend`. kotmod never calls the anchor inside an open database transaction.
- No anchor call and no JDBC call runs on the caller's coroutine thread: JDBC stays inside `databaseWork` (`Dispatchers.IO` when no transaction is open).
- Hash: SHA-256 (`java.security.MessageDigest`). Links and state hashes are exactly 32 bytes. The first event's previous link is 32 zero bytes.
- Never accept a race because an app runs one instance: two writers racing on a chained aggregate must never raise a false tamper alarm.
- Postgres 13+. Schema changes go in `DddSchema.ddl` and the README's upgrade section; no migration tool in kotmod.
- Version: `gradle.properties` `version=0.5.0`. Publishing to Maven Central happens only when the founder says so.

## Review Focus

1. **State that doesn't round-trip** (an `Instant` with nanoseconds stored in a microsecond column; a map reordered by the repository): the write must fail fast with a clear error at the first write, never store a fingerprint that later reads as tampering. Test: Task 4, `a state that does not round-trip fails the write and stores nothing`.
2. **Racing writers on one chained aggregate** with a real anchor stub: the loser retries and both commands end consistent, no `ChainTamperedException`. Test: Task 5, `racing writers never raise a tamper alarm`.
3. **A link proposed after the reader read the anchor** (a reader between another writer's propose and confirm): verification retries and passes. Test: Task 3, `a link proposed after the anchor was read is retried, not reported`.
4. **Events with no link on a chained kind** (an aggregate written before chaining was switched on): refused as `ChainTamperedException` with reason `UNCHAINED_EVENT`, not a NullPointerException. Test: Task 3, `an event without a link is refused`.
5. **The anchor down** at propose: the command fails with the anchor's exception and nothing is written; at confirm: the command succeeds and the next reader heals. Tests: Task 4, `a failing propose writes nothing` and `a failing confirm still accepts, and the next load confirms`.

---

### Task 1: The link encoding and the state fingerprint

**Files:**
- Create: `kotmod/src/main/kotlin/io/kotmod/chain/ChainLinks.kt`
- Test: `kotmod/src/test/kotlin/io/kotmod/chain/ChainLinksTest.kt`

**Interfaces:**
- Produces:
  - `class Link(val bytes: ByteArray)`: exactly 32 bytes (`require`), `equals`/`hashCode` by content, `toString()` lowercase hex; `Link.ZERO` (32 zero bytes).
  - `object ChainLinks { fun link(previous: Link, type: AggregateType, id: AggregateId, sequence: Long, eventId: EventId, serialized: SerializedEvent, timestampMicros: Long, stateHash: Link): Link; fun <S> stateHash(serializer: KSerializer<S>, state: S): Link }`

The link is an algorithm the signature doesn't fix, so here it is exactly:

```
link = SHA-256(
  utf8("kotmod-chain-v1") ‖ previous(32) ‖ lp(type) ‖ lp(id) ‖ u64be(sequence) ‖ lp(eventId)
  ‖ lp(serialized.type) ‖ u32be(serialized.version) ‖ lp(serialized.payload) ‖ i64be(timestampMicros) ‖ stateHash(32))
lp(s) = u32be(utf8(s).size) ‖ utf8(s)
stateHash = SHA-256(utf8(Json.encodeToString(serializer, state)))   // kotlinx default Json
```

- [ ] **Step 1: Write the failing tests**

```kotlin
@Test fun `the link is SHA-256 over the documented encoding`() {
    val expected = sha256(  // build the bytes by hand in the test with ByteBuffer, per the encoding above
        "kotmod-chain-v1".toByteArray() + ByteArray(32) + lp("Order") + lp("o-1") + u64(1) + lp("e-1") +
            lp("OrderPlaced") + u32(1) + lp("""{"item":"book"}""") + i64(1_700_000_000_000_000) + ByteArray(32) { 7 },
    )
    assertEquals(Link(expected), ChainLinks.link(Link.ZERO, AggregateType("Order"), AggregateId("o-1"), 1, EventId("e-1"),
        SerializedEvent("OrderPlaced", 1, """{"item":"book"}"""), 1_700_000_000_000_000, Link(ByteArray(32) { 7 })))
}
@Test fun `changing any field changes the link`()   // one assertion per field: previous, type, id, sequence, eventId, type, version, payload, timestamp, stateHash
@Test fun `length prefixes keep fields apart`()     // id "ab"+eventId "c" differs from id "a"+eventId "bc"
@Test fun `the state hash is SHA-256 of the state's JSON`()
@Test fun `a link must be 32 bytes`()               // assertFailsWith<IllegalArgumentException> { Link(ByteArray(31)) }
```

- [ ] **Step 2: Run them to see them fail**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.chain.ChainLinksTest'`
Expected: FAIL, unresolved `ChainLinks`.

- [ ] **Step 3: Implement `Link` and `ChainLinks` in `chain/ChainLinks.kt`**

- [ ] **Step 4: Run them to see them pass**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.chain.ChainLinksTest'`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add kotmod/src/main/kotlin/io/kotmod/chain kotmod/src/test/kotlin/io/kotmod/chain
git commit -m "Add the chain's link encoding and state fingerprint"
```

### Task 2: Storing and loading links

**Files:**
- Modify: `kotmod/src/main/kotlin/io/kotmod/Meta.kt` (`PendingEvent`)
- Modify: `kotmod/src/main/kotlin/io/kotmod/DomainBackend.kt`
- Modify: `kotmod/src/main/kotlin/io/kotmod/postgres/DddSchema.kt`, `postgres/PostgresDomainBackend.kt`
- Modify: `kotmod/src/test/kotlin/io/kotmod/support/StubPersistenceBackend.kt`
- Test: `kotmod/src/integrationTest/kotlin/io/kotmod/postgres/ChainStorageIntegrationTest.kt`

**Interfaces:**
- Consumes: `Link`, `SerializedEvent`.
- Produces:
  - `PendingEvent<E>` gains `val chained: ChainedForm? = null`, with `data class ChainedForm(val serialized: SerializedEvent, val link: Link, val stateHash: Link)`. When present, a backend stores `chained.serialized` (never re-serializing) and the two hashes.
  - `DomainPersistenceBackend.loadChain(type: AggregateType, id: AggregateId): List<StoredChainEvent>` with a default that throws `UnsupportedOperationException("this backend doesn't support chaining")`; implemented by the Postgres and stub backends. Ordered by `aggregate_sequence`.
  - `data class StoredChainEvent(val sequence: Long, val eventId: EventId, val serialized: SerializedEvent, val timestampMicros: Long, val link: Link?, val stateHash: Link?)`
  - Schema: `ddd_domain_event` gains `chain_link BYTEA` and `state_hash BYTEA`, both nullable, each `CHECK (octet_length(...) = 32)`.

- [ ] **Step 1: Write the failing integration tests**

```kotlin
@Test fun `a chained event's links and serialized form are stored as given`()   // append with chained; loadChain returns the same serialized, link, stateHash, timestampMicros
@Test fun `an unchained event loads with null links`()
@Test fun `loadChain returns the aggregate's events in sequence order only`()     // two aggregates interleaved
@Test fun `a link that isn't 32 bytes is refused by the database`()               // raw UPDATE with 31 bytes fails
```

- [ ] **Step 2: Run them to see them fail**

Run: `./gradlew :kotmod:integrationTest --tests 'io.kotmod.postgres.ChainStorageIntegrationTest'`
Expected: FAIL, unresolved `loadChain`.

- [ ] **Step 3: Implement the schema columns, `appendEvents`' use of `chained`, `loadChain` (Postgres reads `event_timestamp` as epoch microseconds), and the stub's versions**

The Postgres `loadChain` doesn't apply `visible()`: process envelopes never belong to a chained aggregate.

- [ ] **Step 4: Run them, and the whole suite, to see them pass**

Run: `./gradlew :kotmod:test :kotmod:integrationTest`
Expected: PASS, no existing test changed.

- [ ] **Step 5: Commit**

```bash
git add kotmod/src
git commit -m "Store and load each event's chain link and state hash"
```

### Task 3: The anchor and the verifier

**Files:**
- Create: `kotmod/src/main/kotlin/io/kotmod/chain/ChainAnchor.kt`, `chain/ChainVerifier.kt`
- Modify: `kotmod/src/main/kotlin/io/kotmod/Exceptions.kt` (`DddException` is sealed)
- Test: `kotmod/src/test/kotlin/io/kotmod/chain/ChainVerifierTest.kt`

**Interfaces:**
- Consumes: `Link`, `ChainLinks`, `StoredChainEvent`.
- Produces:
  ```kotlin
  data class ChainHead(val sequence: Long, val link: Link)
  data class AnchorView(val confirmed: ChainHead?, val pending: List<ChainHead>)
  interface ChainAnchor {
      suspend fun view(type: AggregateType, id: AggregateId): AnchorView
      suspend fun propose(type: AggregateType, id: AggregateId, head: ChainHead)
      suspend fun confirm(type: AggregateType, id: AggregateId, head: ChainHead)
  }
  object NoAnchor : ChainAnchor   // view returns AnchorView(null, emptyList()) and is never consulted for anchoring
  enum class TamperReason { UNCHAINED_EVENT, LINK_MISMATCH, SEQUENCE_GAP, STATE_MISMATCH, STATE_WITHOUT_EVENTS, ANCHOR_AHEAD, ANCHOR_LINK_MISMATCH, ANCHORED_EVENT_NOT_PROPOSED }
  class ChainTamperedException(type: AggregateType, id: AggregateId, val reason: TamperReason, detail: String) : DddException(...)
  internal class ChainVerifier<E : DomainEvent>(type, serialization: DataSerializationContext<E>, anchors: (E) -> Boolean, anchor: ChainAnchor, maxAnchorRereads: Int = 3)
      suspend fun verify(id: AggregateId, loadDb: suspend () -> Pair<List<StoredChainEvent>, Link?>): Verified
  data class Verified(val last: ChainHead?)   // what the next event chains from
  ```
  `loadDb` returns the stored events and the hash of the current stored state (null if no state).

The verification order is the part the signature doesn't fix:

```
repeat up to maxAnchorRereads:
  view = anchor.view(type, id)            // anchor FIRST
  (events, stateHash) = loadDb()          // database SECOND
  local checks (throw immediately, no retry):
    every event has link and stateHash          else UNCHAINED_EVENT
    sequences are 1..n with no gap              else SEQUENCE_GAP
    recomputed link == stored link, in order    else LINK_MISMATCH
    events empty  -> stateHash must be null     else STATE_WITHOUT_EVENTS
    events nonempty -> stateHash == last.stateHash  else STATE_MISMATCH
  if anchor is NoAnchor: return
  a = last event whose deserialized event satisfies anchors (or none)
  c = view.confirmed
  if c != null and (c.sequence > n)                          -> throw ANCHOR_AHEAD
  if c != null and link at c.sequence != c.link              -> throw ANCHOR_LINK_MISMATCH
  if a == null or (c != null and c.sequence >= a.sequence)   -> return
  if (a.sequence, a.link) in view.pending -> anchor.confirm(type, id, that head); return
  otherwise: retry the loop (a proposal made after our view was read)
throw ANCHORED_EVENT_NOT_PROPOSED
```

- [ ] **Step 1: Write the failing tests** (a `FakeAnchor` in `src/test/.../chain/FakeAnchor.kt` with in-memory confirmed/pending, the signer's rules: propose only past confirmed, confirm drops pending at or before)

```kotlin
@Test fun `an intact chain with no anchor verifies`()
@Test fun `an edited payload is a link mismatch`()
@Test fun `a deleted middle event is a sequence gap`()
@Test fun `an event without a link is refused`()                       // UNCHAINED_EVENT
@Test fun `edited state is a state mismatch`()
@Test fun `a chain rewritten consistently is caught only by the anchor`()  // NoAnchor passes; with anchor: ANCHOR_LINK_MISMATCH
@Test fun `a chain wound back past the anchor is caught`()              // ANCHOR_AHEAD
@Test fun `an anchored event that was never proposed is caught`()       // ANCHORED_EVENT_NOT_PROPOSED after 3 reads
@Test fun `a pending proposal matching the database is confirmed`()     // FakeAnchor.confirmed becomes it
@Test fun `unanchored events after the confirmed head need no anchor`()
@Test fun `a link proposed after the anchor was read is retried, not reported`()  // FakeAnchor whose first view() omits it
```

- [ ] **Step 2: Run them to see them fail**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.chain.ChainVerifierTest'`
Expected: FAIL, unresolved `ChainVerifier`.

- [ ] **Step 3: Implement `ChainAnchor.kt`, `ChainVerifier.kt` and `ChainTamperedException`**

`ChainTamperedException.isConflict()` is false, so `AggregateManager` never retries it. Log it at ERROR with type, id and reason (SLF4J, as elsewhere).

- [ ] **Step 4: Run them to see them pass**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.chain.*'`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add kotmod/src
git commit -m "Verify a chain locally and against a pluggable anchor"
```

### Task 4: Chained command handling

**Files:**
- Create: `kotmod/src/main/kotlin/io/kotmod/chain/Chaining.kt`
- Modify: `kotmod/src/main/kotlin/io/kotmod/AggregateManager.kt`
- Modify: `kotmod/src/testFixtures/kotlin/io/kotmod/support/TestAggregate.kt` (a `KSerializer<Order>` for the fixtures, `orderStateSerializer`)
- Test: `kotmod/src/test/kotlin/io/kotmod/AggregateManagerChainTest.kt`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces:
  ```kotlin
  class Chaining<S : Any, E : DomainEvent>(
      val stateSerializer: KSerializer<S>,
      val anchor: ChainAnchor = NoAnchor,
      val anchors: (E) -> Boolean = { true },
  )
  // AggregateManager gains: chaining: Chaining<S, E>? = null (last constructor parameter)
  suspend fun AggregateManager.verifiedState(id: AggregateId): S?   // verifies, then returns the state; for reads that decide
  class StateDoesNotRoundTripException(type, id) : DddException(...)   // in Exceptions.kt
  ```

Flow for a chained manager (unchained managers unchanged):
1. Read: `ChainVerifier.verify` with `loadDb` = `databaseWork { backend.loadChain(...) to repository.get(id)?.let(stateHash) }`; the recorded-answer path verifies too before returning state.
2. Decide unchanged. An accepted outcome with no events throws `IllegalStateException("a chained aggregate must raise an event for every accepted command")`.
3. Build each event's `ChainedForm`: serialize with `kind.eventSerialization`, timestamp truncated to microseconds (`wrapPending` sets the truncated instant for chained managers), state hash of `outcome.state`, links chained from `Verified.last`.
4. If any new event satisfies `anchors`: `anchor.propose(last anchored new head)` with no transaction open. Its exception propagates; nothing is written.
5. Write: the existing transaction, plus, after `repository.save`, `repository.get(id)` hashed must equal the computed state hash, else `StateDoesNotRoundTripException` (the transaction rolls back).
6. After the commit, if proposed: `anchor.confirm(...)`; an exception is logged at WARN and swallowed (the next load heals).
7. Called inside an outer transaction (`inOuterTransaction()`): a chained manager throws `IllegalStateException("a chained aggregate can't run inside an outer transaction")` before reading.

- [ ] **Step 1: Write the failing tests** (stub backend, stub repository, `FakeAnchor` from Task 3)

```kotlin
@Test fun `an unchained manager stores no links`()
@Test fun `each accepted event is stored with a link chained from the last`()
@Test fun `tampered state fails the next command and writes nothing`()      // version and events unchanged
@Test fun `an anchored event is proposed before the write and confirmed after`()   // FakeAnchor records order vs backend.transactionsCommitted
@Test fun `the anchor is never called inside a transaction`()               // FakeAnchor asserts backend.isInTransaction() is false
@Test fun `an unanchored event is not proposed`()
@Test fun `a failing propose writes nothing`()
@Test fun `a failing confirm still accepts, and the next load confirms`()
@Test fun `a state that does not round-trip fails the write and stores nothing`()   // StubRepository that drops a field on get
@Test fun `an accepted command with no events is refused on a chained manager`()
@Test fun `a chained manager refuses to run inside an outer transaction`()
@Test fun `verifiedState refuses tampered state`()
```

- [ ] **Step 2: Run them to see them fail**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.AggregateManagerChainTest'`
Expected: FAIL.

- [ ] **Step 3: Implement `Chaining` and the chained path in `AggregateManager`**

- [ ] **Step 4: Run all unit tests to see them pass**

Run: `./gradlew :kotmod:test`
Expected: PASS, including every 0.4.0 test unchanged.

- [ ] **Step 5: Commit**

```bash
git add kotmod/src
git commit -m "Chain, verify and anchor a chained aggregate's commands"
```

### Task 5: Tampering and races on Postgres

**Files:**
- Test: `kotmod/src/integrationTest/kotlin/io/kotmod/postgres/ChainIntegrationTest.kt`

**Interfaces:**
- Consumes: Tasks 2–4; the integration `IntegrationTest` support and the order repository used by `AggregateManagerIntegrationTest`; `FakeAnchor` (move it to `testFixtures` so both source sets use it).

- [ ] **Step 1: Write the tests**

```kotlin
@Test fun `deleting an event row by SQL fails the next command`()       // ChainTamperedException(SEQUENCE_GAP); version unchanged
@Test fun `editing a payload by SQL fails the next command`()           // LINK_MISMATCH
@Test fun `editing the state table by SQL fails the next command`()     // STATE_MISMATCH
@Test fun `winding back the last events and state by SQL is caught by the anchor`()   // ANCHOR_AHEAD
@Test fun `racing writers never raise a tamper alarm`()                 // 8 concurrent ShipOrder-style commands on Dispatchers.IO, CyclicBarrier as in AggregateManagerIntegrationTest; all end Accepted or Rejected, the chain verifies, FakeAnchor confirmed == last anchored event
@Test fun `a timestamp with nanoseconds round-trips`()                  // the stored micros link verifies on reload
```

- [ ] **Step 2: Run them**

Run: `./gradlew :kotmod:integrationTest --tests 'io.kotmod.postgres.ChainIntegrationTest'`
Expected: PASS. A failure here is a bug in Tasks 2–4: fix it there, with a unit test that pins it.

- [ ] **Step 3: Commit**

```bash
git add kotmod/src
git commit -m "Prove tampering and races against Postgres"
```

### Task 6: Inline projections

Tailscript's gap analysis I15 (founder, 1 Dec 2026; woven into this release by the founder, 3 Dec 2026): a hook, apart from the repository, that kotmod calls with an aggregate's new events in the same transaction as its save, so rows queried elsewhere (Tailscript's holds and checks) are written from the events and are never behind the decision. Not asynchronous: the founder rejected async projection for this.

**Files:**
- Create: `kotmod/src/main/kotlin/io/kotmod/InlineProjection.kt`
- Modify: `kotmod/src/main/kotlin/io/kotmod/AggregateManager.kt`
- Test: `kotmod/src/test/kotlin/io/kotmod/AggregateManagerProjectionTest.kt`, `kotmod/src/integrationTest/kotlin/io/kotmod/postgres/InlineProjectionIntegrationTest.kt`

**Interfaces:**
- Produces:
  ```kotlin
  /** Writes rows from an aggregate's new events, inside the command's write transaction, on the backend's JdbcContext. Blocking. */
  fun interface InlineProjection<E : DomainEvent> {
      fun project(id: AggregateId, events: List<PendingEvent<E>>)
  }
  // AggregateManager gains: projections: List<InlineProjection<E>> = emptyList() (before chaining)
  ```
- Order inside the write transaction: `saveMeta`, `repository.save`, the round-trip check (chained), `appendEvents`, each projection in list order, `recordCommandHandled`.

- [ ] **Step 1: Write the failing tests**

```kotlin
@Test fun `projections get the accepted events in order with their sequences`()
@Test fun `projections run inside the write transaction`()       // StubPersistenceBackend's transaction depth > 0 during project
@Test fun `a failing projection rolls the command back`()         // version, state, events unchanged; exception propagates
@Test fun `a rejected command projects nothing`()
@Test fun `a recorded answer projects nothing`()                  // same commandId twice
@Test fun `projections run for a chained manager after the round-trip check`()
// integration:
@Test fun `a projection's rows commit and roll back with the command`()   // a projection writing to a test table; a later failure in the same transaction leaves no row
```

- [ ] **Step 2: Run them to see them fail**

Run: `./gradlew :kotmod:test --tests 'io.kotmod.AggregateManagerProjectionTest'`
Expected: FAIL.

- [ ] **Step 3: Implement `InlineProjection` and call it in `AggregateManager`'s write phase**

- [ ] **Step 4: Run all tests to see them pass**

Run: `./gradlew :kotmod:test :kotmod:integrationTest`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add kotmod/src
git commit -m "Add inline projections, written in the command's transaction"
```

### Task 7: Documentation and version

**Files:**
- Modify: `README.md` (an "Inline projections" guide and a "Tamper-evident aggregates" guide under Guides, a contents entry, "Upgrading from 0.4" with the two `ALTER TABLE` statements, a "Known limitations" line: "chaining isn't supported by the SQLDelight backend or event-only aggregates")
- Modify: `gradle.properties` (`version=0.5.0`)

- [ ] **Step 1: Write the guide.** It says, in kotmod's neutral voice: what chaining catches on its own (edited or deleted rows, corruption); what only an anchor catches (a consistent rewrite, a wind-back); that the anchor is `suspend` and never called inside a transaction, so a blocking implementation wraps itself in `withContext(Dispatchers.IO)`; that a chained command can't run inside an outer transaction; that every accepted command must raise an event; that state must round-trip exactly; the cost (an extra query and rehash per load; two anchor calls per anchored command). README code blocks compile under the existing README check unless marked `<!-- not-compiled -->`.

- [ ] **Step 2: Run the whole build**

Run: `./gradlew build`
Expected: BUILD SUCCESSFUL (unit, integration and README checks).

- [ ] **Step 3: Commit**

```bash
git add README.md gradle.properties
git commit -m "Document inline projections and tamper-evident aggregates; version 0.5.0"
```

Publishing 0.5.0 to Maven Central waits for the founder.
