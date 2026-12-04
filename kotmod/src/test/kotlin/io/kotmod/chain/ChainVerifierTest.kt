package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainHeadMovedException
import io.kotmod.ChainTamperedException
import io.kotmod.CommandId
import io.kotmod.DataSerializationContext
import io.kotmod.DomainEvent
import io.kotmod.EventId
import io.kotmod.SerializedEvent
import io.kotmod.StoredChainEvent
import kotlinx.coroutines.test.runTest
import kotlin.coroutines.cancellation.CancellationException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ChainVerifierTest {
    private val type = AggregateType("Counter")
    private val id = AggregateId("c-1")

    private sealed interface CounterEvent : DomainEvent

    private data class Ticked(
        val n: Int,
    ) : CounterEvent

    private data class Sealed(
        val n: Int,
    ) : CounterEvent

    private class Serialization : DataSerializationContext<CounterEvent> {
        var deserialized = 0

        override fun serialize(event: CounterEvent): SerializedEvent =
            when (event) {
                is Ticked -> SerializedEvent("Ticked", 1, event.n.toString())
                is Sealed -> SerializedEvent("Sealed", 1, event.n.toString())
            }

        override fun deserialize(serialized: SerializedEvent): CounterEvent {
            deserialized++
            return when (serialized.type) {
                "Ticked" -> Ticked(serialized.payload.toInt())
                "Sealed" -> Sealed(serialized.payload.toInt())
                else -> error("unknown ${serialized.type}")
            }
        }
    }

    private val serialization = Serialization()

    private fun verifier(
        anchor: ChainAnchor,
        maxAnchorRereads: Int = 3,
        maxReads: Int = 10,
    ) = ChainVerifier(type, serialization, { it is Sealed }, anchor, maxAnchorRereads, maxReads)

    private fun stateAfter(sequence: Long) = Link(ByteArray(32) { sequence.toByte() })

    /** Re-links [events] from [Link.ZERO], as a careful forger would after editing them. */
    private fun relink(events: List<StoredChainEvent>): List<StoredChainEvent> {
        var previous = Link.ZERO
        return events.map { e ->
            val link = ChainLinks.link(previous, type, id, e.sequence, e.eventId, e.causationId, e.correlationId, e.serialized, e.timestampMicros, e.stateHash!!)
            previous = link
            e.copy(link = link)
        }
    }

    /**
     * A valid chain of [events], numbered from 1. Event n carries the state hash `stateAfter(states[n - 1])`, or
     * `stateAfter(n)` when [states] is not given.
     */
    private fun chain(
        vararg events: CounterEvent,
        states: List<Long>? = null,
    ): List<StoredChainEvent> =
        relink(
            events.mapIndexed { i, e ->
                val sequence = i + 1L
                val state = stateAfter(states?.get(i) ?: sequence)
                StoredChainEvent(sequence, EventId("e-$sequence"), CommandId("c-$sequence"), null, serialization.serialize(e), 1_000_000L * sequence, null, state)
            },
        )

    private fun db(events: List<StoredChainEvent>): suspend () -> Pair<List<StoredChainEvent>, Link?> =
        { events to events.lastOrNull()?.stateHash }

    private fun head(event: StoredChainEvent) = ChainHead(event.sequence, event.link!!)

    private suspend fun tamperReason(block: suspend () -> Unit): TamperReason {
        val e = assertFailsWith<ChainTamperedException> { block() }
        assertEquals(type, e.aggregateType)
        assertEquals(id, e.aggregateId)
        return e.reason
    }

    @Test
    fun `an intact chain with no anchor verifies`() =
        runTest {
            val events = chain(Ticked(1), Sealed(2), Ticked(3))

            val verified = verifier(NoAnchor).verify(id, db(events))

            assertEquals(Verified(head(events[2])), verified)
            assertEquals(0, serialization.deserialized, "no anchor, so no event is read to decide what anchors")
        }

    @Test
    fun `an aggregate with no events verifies with no head`() =
        runTest {
            assertNull(verifier(FakeAnchor()).verify(id) { emptyList<StoredChainEvent>() to null }.last)
        }

    @Test
    fun `state without events is refused`() =
        runTest {
            val reason = tamperReason { verifier(NoAnchor).verify(id) { emptyList<StoredChainEvent>() to stateAfter(1) } }

            assertEquals(TamperReason.STATE_WITHOUT_EVENTS, reason)
        }

    @Test
    fun `an edited payload is a link mismatch`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2), Ticked(3)).toMutableList()
            events[1] = events[1].copy(serialized = events[1].serialized.copy(payload = "20"))
            val anchor = FakeAnchor()

            val reason = tamperReason { verifier(anchor).verify(id, db(events)) }

            assertEquals(TamperReason.LINK_MISMATCH, reason)
            assertEquals(1, anchor.calls.size, "a local failure is reported at once, never re-read")
        }

    @Test
    fun `an edited timestamp is a link mismatch`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2)).toMutableList()
            events[0] = events[0].copy(timestampMicros = events[0].timestampMicros + 1)

            assertEquals(TamperReason.LINK_MISMATCH, tamperReason { verifier(NoAnchor).verify(id, db(events)) })
        }

    @Test
    fun `a deleted middle event is a sequence gap`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2), Ticked(3))

            val reason = tamperReason { verifier(NoAnchor).verify(id, db(events - events[1])) }

            assertEquals(TamperReason.SEQUENCE_GAP, reason)
        }

    @Test
    fun `a deleted first event is a sequence gap`() =
        runTest {
            val events = relink(chain(Ticked(1), Ticked(2)).drop(1))

            assertEquals(TamperReason.SEQUENCE_GAP, tamperReason { verifier(NoAnchor).verify(id, db(events)) })
        }

    @Test
    fun `an event without a link is refused`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2)).toMutableList()
            events[1] = events[1].copy(link = null)

            assertEquals(TamperReason.UNCHAINED_EVENT, tamperReason { verifier(NoAnchor).verify(id, db(events)) })
        }

    @Test
    fun `an event without a state hash is refused`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2)).toMutableList()
            events[0] = events[0].copy(stateHash = null)

            assertEquals(TamperReason.UNCHAINED_EVENT, tamperReason { verifier(NoAnchor).verify(id) { events to stateAfter(2) } })
        }

    @Test
    fun `edited state is a state mismatch`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2))

            val reason = tamperReason { verifier(NoAnchor).verify(id) { events to stateAfter(9) } }

            assertEquals(TamperReason.STATE_MISMATCH, reason)
        }

    @Test
    fun `a chain rewritten consistently is caught only by the anchor`() =
        runTest {
            val original = chain(Sealed(1), Sealed(2), Ticked(3), states = listOf(1, 2, 2))
            val rewritten = original.toMutableList()
            rewritten[1] = rewritten[1].copy(serialized = SerializedEvent("Sealed", 1, "200"))
            val forged = relink(rewritten)
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(original[1]))

            verifier(NoAnchor).verify(id, db(forged))
            val reason = tamperReason { verifier(anchor).verify(id, db(forged)) }

            assertEquals(TamperReason.ANCHOR_LINK_MISMATCH, reason)
        }

    @Test
    fun `a chain wound back past the anchor is caught`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2), Sealed(3))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[2]))

            val reason = tamperReason { verifier(anchor).verify(id, db(events.take(2))) }

            assertEquals(TamperReason.ANCHOR_AHEAD, reason)
        }

    @Test
    fun `an anchored event that was never proposed is caught`() =
        runTest {
            val events = chain(Sealed(1), Ticked(2), Sealed(3))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[0]))
            var loads = 0

            val reason =
                tamperReason {
                    verifier(anchor).verify(id) {
                        loads++
                        events to events.last().stateHash
                    }
                }

            assertEquals(TamperReason.ANCHORED_EVENT_NOT_PROPOSED, reason)
            assertEquals(3, anchor.calls.count { it.name == "view" })
            assertEquals(3, loads)
            assertTrue(anchor.calls.none { it.name == "confirm" })
        }

    /**
     * A database another writer keeps extending: each load first proposes the next anchored event, after the view
     * of that attempt was taken, then returns the chain with it. After [moves] new events, loads return the same chain.
     */
    private fun advancingDb(
        anchor: FakeAnchor,
        moves: Int,
    ): suspend () -> Pair<List<StoredChainEvent>, Link?> {
        var length = 0
        return {
            if (length < moves) {
                length++
                anchor.propose(type, id, head(chain(*Array(length) { Sealed(it + 1) }).last()))
            }
            val events = chain(*Array(length) { Sealed(it + 1) })
            events to events.last().stateHash
        }
    }

    @Test
    fun `a head that keeps moving under the reader is read again, not reported`() =
        runTest {
            val anchor = FakeAnchor()

            val verified = verifier(anchor, maxAnchorRereads = 3).verify(id, advancingDb(anchor, moves = 5))

            assertEquals(Verified(head(chain(*Array(5) { Sealed(it + 1) }).last())), verified)
            assertEquals(6, anchor.calls.count { it.name == "view" })
            assertEquals(5L, anchor.confirmed(type, id)?.sequence)
        }

    @Test
    fun `a head still moving at the read cap is a conflict, not tampering`() =
        runTest {
            val anchor = FakeAnchor()

            val e = assertFailsWith<ChainHeadMovedException> { verifier(anchor, maxAnchorRereads = 3, maxReads = 10).verify(id, advancingDb(anchor, moves = 100)) }

            assertEquals(10L, e.sequence)
            assertEquals(10, anchor.calls.count { it.name == "view" })
        }

    @Test
    fun `the same unproposed head after the head moved is still caught`() =
        runTest {
            val anchor = FakeAnchor()
            val moving = advancingDb(anchor, moves = 2)
            var loads = 0
            val forged = chain(Sealed(1), Sealed(2), Sealed(3))

            val reason =
                tamperReason {
                    verifier(anchor, maxAnchorRereads = 3).verify(id) {
                        loads++
                        if (loads <= 2) moving() else forged to forged.last().stateHash
                    }
                }

            assertEquals(TamperReason.ANCHORED_EVENT_NOT_PROPOSED, reason)
            assertEquals(5, loads, "two moves, then three reads of the same unproposed head")
        }

    @Test
    fun `a proposal for the same sequence with another link does not count`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2))
            val anchor = FakeAnchor()
            anchor.propose(type, id, ChainHead(2, Link(ByteArray(32) { 5 })))

            val reason = tamperReason { verifier(anchor).verify(id, db(events)) }

            assertEquals(TamperReason.ANCHORED_EVENT_NOT_PROPOSED, reason)
        }

    @Test
    fun `a pending proposal matching the database is confirmed`() =
        runTest {
            val events = chain(Sealed(1), Ticked(2), Sealed(3), Ticked(4), states = listOf(1, 2, 3, 3))
            val anchor = FakeAnchor()
            anchor.propose(type, id, head(events[0]))
            anchor.propose(type, id, head(events[2]))

            val verified = verifier(anchor).verify(id, db(events))

            assertEquals(Verified(head(events[3])), verified)
            assertEquals(head(events[2]), anchor.confirmed(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `unanchored events after the confirmed head need no anchor`() =
        runTest {
            val events = chain(Ticked(1), Sealed(2), Ticked(3), Ticked(4), states = listOf(1, 2, 2, 2))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[1]))

            val verified = verifier(anchor).verify(id, db(events))

            assertEquals(Verified(head(events[3])), verified)
            assertEquals(listOf("view"), anchor.calls.map { it.name })
            assertEquals(3, serialization.deserialized, "only the events back to the last anchored one are read")
        }

    @Test
    fun `a chain with events but no anchored event is an unanchored state change`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2), states = listOf(1, 1))
            val anchor = FakeAnchor()

            assertEquals(TamperReason.UNANCHORED_STATE_CHANGE, tamperReason { verifier(anchor).verify(id, db(events)) })
            assertEquals(listOf("view"), anchor.calls.map { it.name }, "a local failure is reported at once, never re-read")
        }

    @Test
    fun `tail state edited with its links recomputed is an unanchored state change`() =
        runTest {
            val events = chain(Sealed(1), Ticked(2), Ticked(3), states = listOf(1, 1, 1))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[0]))
            verifier(anchor).verify(id, db(events))
            val forged = relink(events.map { if (it.sequence > 1) it.copy(stateHash = stateAfter(9)) else it })

            assertEquals(TamperReason.UNANCHORED_STATE_CHANGE, tamperReason { verifier(anchor).verify(id, db(forged)) })
        }

    @Test
    fun `a fabricated unanchored event with a new state is an unanchored state change`() =
        runTest {
            val events = chain(Sealed(1))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[0]))
            val forged = relink(events + chain(Sealed(1), Ticked(2), states = listOf(1, 9))[1])

            assertEquals(TamperReason.UNANCHORED_STATE_CHANGE, tamperReason { verifier(anchor).verify(id, db(forged)) })
        }

    @Test
    fun `an anchored event retyped to an unanchored one is caught`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2))
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(events[0]))
            val forged = relink(events.map { if (it.sequence == 2L) it.copy(serialized = serialization.serialize(Ticked(2))) else it })

            assertEquals(TamperReason.UNANCHORED_STATE_CHANGE, tamperReason { verifier(anchor).verify(id, db(forged)) })
        }

    @Test
    fun `a command's unanchored events after its anchored one share its state`() =
        runTest {
            val events = chain(Ticked(1), Sealed(2), Ticked(3), states = listOf(2, 2, 2))
            val anchor = FakeAnchor()
            anchor.propose(type, id, head(events[1]))

            assertEquals(Verified(head(events[2])), verifier(anchor).verify(id, db(events)))
            assertEquals(head(events[1]), anchor.confirmed(type, id))
        }

    @Test
    fun `without an anchor unanchored state changes are not checked`() =
        runTest {
            val events = chain(Ticked(1), Ticked(2))

            assertEquals(Verified(head(events[1])), verifier(NoAnchor).verify(id, db(events)))
        }

    @Test
    fun `a link proposed after the anchor was read is retried, not reported`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2))
            val anchor = FakeAnchor()
            anchor.propose(type, id, head(events[1]))
            anchor.hideFromNextViews(head(events[1]), times = 1)

            val verified = verifier(anchor).verify(id, db(events))

            assertEquals(Verified(head(events[1])), verified)
            assertEquals(listOf("propose", "view", "view", "confirm"), anchor.calls.map { it.name })
            assertEquals(head(events[1]), anchor.confirmed(type, id))
        }

    @Test
    fun `the anchor is read before the database on every attempt`() =
        runTest {
            val events = chain(Sealed(1))
            val order = mutableListOf<String>()
            val anchor = FakeAnchor()
            anchor.onCall = { order += it }

            tamperReason {
                verifier(anchor, maxAnchorRereads = 2).verify(id) {
                    order += "db"
                    events to events.last().stateHash
                }
            }

            assertEquals(listOf("view", "db", "view", "db"), order)
        }

    @Test
    fun `the fake anchor refuses a proposal at or before its confirmed head`() =
        runTest {
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, ChainHead(3, Link(ByteArray(32) { 3 })))

            val e = assertFailsWith<ChainHeadMovedException> { anchor.propose(type, id, ChainHead(3, Link(ByteArray(32) { 4 }))) }

            assertEquals(3, e.sequence)
            anchor.propose(type, id, ChainHead(4, Link(ByteArray(32) { 4 })))
            assertEquals(listOf(ChainHead(4, Link(ByteArray(32) { 4 }))), anchor.pending(type, id))
        }

    @Test
    fun `the fake anchor confirms only a proposed head`() =
        runTest {
            val anchor = FakeAnchor()
            val proposed = ChainHead(2, Link(ByteArray(32) { 2 }))
            anchor.propose(type, id, proposed)

            anchor.confirm(type, id, ChainHead(3, Link(ByteArray(32) { 3 })))
            anchor.confirm(type, id, ChainHead(2, Link(ByteArray(32) { 9 })))

            assertNull(anchor.confirmed(type, id))
            assertEquals(listOf(proposed), anchor.pending(type, id))

            anchor.confirm(type, id, proposed)
            anchor.confirm(type, id, proposed)

            assertEquals(proposed, anchor.confirmed(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `the fake anchor never moves its confirmed head backwards`() =
        runTest {
            val anchor = FakeAnchor()
            val three = ChainHead(3, Link(ByteArray(32) { 3 }))
            val five = ChainHead(5, Link(ByteArray(32) { 5 }))
            anchor.propose(type, id, three)
            anchor.propose(type, id, five)
            anchor.confirm(type, id, five)
            anchor.propose(type, id, ChainHead(6, Link(ByteArray(32) { 6 })))

            anchor.confirm(type, id, three)

            assertEquals(five, anchor.confirmed(type, id))
            assertEquals(listOf(ChainHead(6, Link(ByteArray(32) { 6 }))), anchor.pending(type, id))
        }

    @Test
    fun `a reader's late confirm does not wind the anchor back`() =
        runTest {
            val longer = chain(Sealed(1), Ticked(2), Sealed(3), Ticked(4), Sealed(5))
            var stored = longer.take(3)
            val anchor = FakeAnchor()
            anchor.setConfirmed(type, id, head(longer[0]))
            anchor.propose(type, id, head(longer[2]))
            var writerDone = false
            anchor.onCall = { name ->
                if (name == "confirm" && !writerDone) {
                    writerDone = true
                    anchor.propose(type, id, head(longer[4]))
                    stored = longer
                    anchor.confirm(type, id, head(longer[4]))
                }
            }
            val load: suspend () -> Pair<List<StoredChainEvent>, Link?> = { stored to stored.last().stateHash }

            assertEquals(Verified(head(longer[2])), verifier(anchor).verify(id, load))
            assertEquals(head(longer[4]), anchor.confirmed(type, id))

            assertEquals(Verified(head(longer[4])), verifier(anchor).verify(id, load))
        }

    @Test
    fun `a failing healing confirm still verifies`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2))
            val anchor = FakeAnchor()
            anchor.propose(type, id, head(events[1]))
            anchor.failConfirm = IllegalStateException("anchor unavailable")

            assertEquals(Verified(head(events[1])), verifier(anchor).verify(id, db(events)))
            assertNull(anchor.confirmed(type, id))
            assertEquals(listOf(head(events[1])), anchor.pending(type, id))
        }

    @Test
    fun `cancellation during the healing confirm is not swallowed`() =
        runTest {
            val events = chain(Sealed(1))
            val anchor = FakeAnchor()
            anchor.propose(type, id, head(events[0]))
            anchor.failConfirm = CancellationException("cancelled")

            assertFailsWith<CancellationException> { verifier(anchor).verify(id, db(events)) }
        }

    @Test
    fun `of two proposals at one sequence the one matching the database is confirmed`() =
        runTest {
            val events = chain(Sealed(1), Sealed(2))
            val anchor = FakeAnchor()
            anchor.propose(type, id, ChainHead(2, Link(ByteArray(32) { 5 })))
            anchor.propose(type, id, head(events[1]))

            assertEquals(Verified(head(events[1])), verifier(anchor).verify(id, db(events)))
            assertEquals(head(events[1]), anchor.confirmed(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }
}
