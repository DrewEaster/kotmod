package io.kotmod

import io.kotmod.chain.ChainAnchor
import io.kotmod.chain.ChainHead
import io.kotmod.chain.ChainLinks
import io.kotmod.chain.Chaining
import io.kotmod.chain.FakeAnchor
import io.kotmod.chain.Link
import io.kotmod.chain.NoAnchor
import io.kotmod.chain.TamperReason
import io.kotmod.support.CancelOrder
import io.kotmod.support.CancelledOrder
import io.kotmod.support.DecideWith
import io.kotmod.support.NoOrder
import io.kotmod.support.Order
import io.kotmod.support.OrderCommand
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderPlaced
import io.kotmod.support.OrderRejection
import io.kotmod.support.OrderShipped
import io.kotmod.support.PendingOrder
import io.kotmod.support.PlaceOrder
import io.kotmod.support.ShipOrder
import io.kotmod.support.ShippedOrder
import io.kotmod.support.StubPersistenceBackend
import io.kotmod.support.StubRepository
import io.kotmod.support.orderStateSerializer
import io.kotmod.support.ship
import io.kotmod.support.testOrderKind
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.yield
import kotlin.coroutines.cancellation.CancellationException
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

class AggregateManagerChainTest {
    private val type = AggregateType("Order")
    private val id = AggregateId("o-1")
    private val kind = testOrderKind()
    private lateinit var backend: StubPersistenceBackend<OrderEvent>
    private lateinit var repo: StubRepository<Order>
    private lateinit var anchor: FakeAnchor
    private lateinit var orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>

    @BeforeTest
    fun setUp() {
        backend = StubPersistenceBackend()
        repo = StubRepository(backend)
        anchor = FakeAnchor()
        orders = chained()
    }

    private fun chained(
        anchor: ChainAnchor = this.anchor,
        anchors: (OrderEvent) -> Boolean = { true },
        repository: Repository<Order> = repo,
        projections: List<InlineProjection<OrderEvent>> = emptyList(),
    ) = AggregateManager(kind, repository, backend, NoOrder, projections = projections, chaining = Chaining(orderStateSerializer, anchor, anchors))

    private fun version() = backend.metas[StubPersistenceBackend.Key(type, id)]?.version

    private fun head(sequence: Long) = ChainHead(sequence, backend.events.single { it.metadata.sequence == sequence }.chained!!.link)

    private fun stateHash(state: Order) = ChainLinks.stateHash(orderStateSerializer, state)

    /** Asserts [actual] is [expected], or the copy of it that coroutines' stack-trace recovery makes. */
    private fun assertPropagated(
        expected: Throwable,
        actual: Throwable,
    ) = assertSame(expected, if (actual === expected) actual else actual.cause)

    private fun proposals() = anchor.calls.filter { it.name == "propose" }.map { it.head }

    /** Another writer's change: renames a pending order to "<name>+", with one event. */
    private fun rename() = DecideWith { state -> accept(PendingOrder((state as PendingOrder).name + "+"), OrderPlaced("racer")) }

    @Test
    fun `an unchained manager stores no links`() =
        runTest {
            AggregateManager(kind, repo, backend, NoOrder).handle(id, PlaceOrder("book"))

            assertNull(backend.events.single().chained)
            assertEquals(emptyList(), anchor.calls)
        }

    @Test
    fun `each accepted event is stored with a link chained from the last`() =
        runTest {
            orders.handle(id, PlaceOrder("book"))
            orders.handle(id, ShipOrder)

            var previous = Link.ZERO
            for (stored in backend.events) {
                val chained = stored.chained!!
                val timestamp = stored.metadata.timestamp
                assertEquals(0, timestamp.nanosecondsOfSecond % 1_000, "the timestamp is truncated to microseconds")
                assertEquals(kind.eventSerialization.serialize(stored.event), chained.serialized)
                val micros = timestamp.epochSeconds * 1_000_000 + timestamp.nanosecondsOfSecond / 1_000
                val expected = ChainLinks.link(
                        previous,
                        type,
                        id,
                        stored.metadata.sequence,
                        stored.metadata.eventId,
                        stored.metadata.causationId,
                        stored.metadata.correlationId,
                        chained.serialized,
                        micros,
                        chained.stateHash,
                    )
                assertEquals(expected, chained.link)
                previous = chained.link
            }
            assertEquals(listOf(stateHash(PendingOrder("book")), stateHash(ShippedOrder("book"))), backend.events.map { it.chained!!.stateHash })
        }

    @Test
    fun `tampered state fails the next command and writes nothing`() =
        runTest {
            orders.handle(id, PlaceOrder("book"))
            repo.store[id] = PendingOrder("forged")

            val failure = assertFailsWith<ChainTamperedException> { orders.handle(id, ShipOrder) }

            assertEquals(TamperReason.STATE_MISMATCH, failure.reason)
            assertEquals(1L, version())
            assertEquals(1, backend.events.size)
            assertEquals(1, backend.commands.size)
        }

    @Test
    fun `an anchored event is proposed before the write and confirmed after`() =
        runTest {
            val seen = mutableListOf<Pair<String, Int>>()
            anchor.onCall = { name -> seen += name to backend.transactionsCommitted }

            orders.handle(id, PlaceOrder("book"))

            assertEquals(listOf("view" to 0, "propose" to 0, "confirm" to 1), seen)
            assertEquals(listOf(head(1)), proposals())
            assertEquals(head(1), anchor.confirmed(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `the anchor is never called inside a transaction`() =
        runTest {
            anchor.onCall = { name -> assertFalse(backend.isInTransaction(), "$name was called inside a transaction") }

            orders.handle(id, PlaceOrder("book"))
            orders.handle(id, ShipOrder)
            orders.handle(id, CancelOrder("too late"))
            orders.verifiedState(id)

            assertTrue(anchor.calls.size >= 7)
        }

    @Test
    fun `a command that does not change state, with only unanchored events, is accepted with no propose`() =
        runTest {
            orders = chained(anchors = { it is OrderPlaced })

            orders.handle(id, PlaceOrder("book"))
            val result = orders.handle(id, DecideWith { state -> accept(state!!, OrderShipped("noted")) })

            assertEquals(CommandResult.Accepted(PendingOrder("book")), result)
            assertEquals(listOf(head(1)), proposals())
            assertEquals(head(1), anchor.confirmed(type, id))
            assertEquals(2, backend.events.size)
            assertEquals(PendingOrder("book"), orders.verifiedState(id))
        }

    @Test
    fun `a command that changes state with only unanchored events is refused`() =
        runTest {
            orders = chained(anchors = { it is OrderPlaced })
            orders.handle(id, PlaceOrder("book"))

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, ShipOrder) }

            assertEquals("a chained command that changes state must raise an anchored event", failure.message)
            assertEquals(listOf(head(1)), proposals())
            assertEquals(1L, version())
            assertEquals(1, backend.events.size)
            assertEquals(1, backend.commands.size)
            assertEquals(PendingOrder("book"), repo.store[id])
        }

    @Test
    fun `creating an aggregate with only unanchored events is refused`() =
        runTest {
            orders = chained(anchors = { it is OrderShipped })

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertEquals("a chained command that changes state must raise an anchored event", failure.message)
            assertEquals(emptyList(), proposals())
            assertNull(version())
            assertEquals(0, backend.events.size)
            assertEquals(0, backend.commands.size)
            assertEquals(0, backend.transactionsCommitted)
        }

    @Test
    fun `without an anchor a state change needs no anchored event`() =
        runTest {
            orders = chained(anchor = NoAnchor, anchors = { it is OrderPlaced })

            orders.handle(id, PlaceOrder("book"))
            orders.handle(id, ShipOrder)

            assertEquals(ShippedOrder("book"), orders.verifiedState(id))
        }

    @Test
    fun `a failing propose writes nothing`() =
        runTest {
            anchor.failPropose = IllegalStateException("anchor down")

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertEquals("anchor down", failure.message)
            assertNull(version())
            assertEquals(0, backend.events.size)
            assertEquals(0, backend.commands.size)
            assertEquals(0, backend.transactionsCommitted)
            assertNull(repo.store[id])
        }

    @Test
    fun `a propose that fails after storing is withdrawn, and its failure propagates`() =
        runTest {
            val lost = IllegalStateException("answer lost")
            anchor.failProposeAfterStoring = lost

            assertPropagated(lost, assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) })

            assertEquals(1, proposals().size)
            assertEquals(proposals(), anchor.withdrawn(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
            assertEquals(0, backend.transactionsCommitted)
        }

    @Test
    fun `a propose cancelled by its caller is still withdrawn, and the cancellation propagates`() =
        runBlocking {
            val proposing = CompletableDeferred<Unit>()
            anchor.onCall = { name ->
                when (name) {
                    "propose" -> {
                        proposing.complete(Unit)
                        awaitCancellation()
                    }
                    "withdraw" -> {
                        // An anchor that checks for cancellation, as a real network call would.
                        yield()
                        currentCoroutineContext().ensureActive()
                    }
                }
            }
            val handling = async { orders.handle(id, PlaceOrder("book")) }
            proposing.await()

            handling.cancel()

            assertFailsWith<CancellationException> { handling.await() }
            assertEquals(listOf(1L), anchor.calls.filter { it.name == "withdraw" }.map { it.head!!.sequence })
            assertEquals(0, backend.transactionsCommitted)
        }

    @Test
    fun `a failing confirm still accepts, and the next load confirms`() =
        runTest {
            anchor.failConfirm = IllegalStateException("anchor down")

            val result = orders.handle(id, PlaceOrder("book"))

            assertEquals(CommandResult.Accepted(PendingOrder("book")), result)
            assertNull(anchor.confirmed(type, id))
            assertEquals(listOf(head(1)), anchor.pending(type, id))

            anchor.failConfirm = null
            assertEquals(PendingOrder("book"), orders.verifiedState(id))
            assertEquals(head(1), anchor.confirmed(type, id))
        }

    @Test
    fun `a write that loses the version check withdraws its proposal, and the retry confirms`() =
        runTest {
            backend.conflictsToInject = 1

            val result = orders.handle(id, PlaceOrder("book"))

            assertEquals(CommandResult.Accepted(PendingOrder("book")), result)
            val (lost, won) = proposals()
            assertEquals(listOf(lost), anchor.withdrawn(type, id))
            assertEquals(head(1), won)
            assertEquals(head(1), anchor.confirmed(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `a failing projection withdraws the proposal and its failure propagates`() =
        runTest {
            val down = IllegalStateException("projection down")
            orders = chained(projections = listOf(InlineProjection { _, _ -> throw down }))

            assertPropagated(down, assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) })

            assertEquals(proposals(), anchor.withdrawn(type, id))
            assertEquals(1, proposals().size)
            assertEquals(emptyList(), anchor.pending(type, id))
            assertNull(anchor.confirmed(type, id))
            assertEquals(0, backend.transactionsCommitted)
        }

    @Test
    fun `a failing repository withdraws the proposal and its failure propagates`() =
        runTest {
            val down = IllegalStateException("repository down")
            orders =
                chained(
                    repository =
                        object : StubRepository<Order>(backend) {
                            override fun save(
                                id: AggregateId,
                                state: Order,
                            ) = throw down
                        },
                )

            assertPropagated(down, assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) })

            assertEquals(1, proposals().size)
            assertEquals(proposals(), anchor.withdrawn(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `a failing commit leaves the proposal pending, since the write may have committed`() =
        runTest {
            val lost = IllegalStateException("connection lost at commit")
            backend.failNextCommit = lost

            assertPropagated(lost, assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) })

            assertEquals(1, proposals().size)
            assertEquals(emptyList(), anchor.calls.filter { it.name == "withdraw" })
            assertEquals(proposals(), anchor.pending(type, id))
            assertNull(anchor.confirmed(type, id))
        }

    @Test
    fun `a failing withdraw never replaces the write's own failure`() =
        runTest {
            anchor.failWithdraw = IllegalStateException("anchor down")
            val down = IllegalStateException("projection down")
            orders = chained(projections = listOf(InlineProjection { _, _ -> throw down }))

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertPropagated(down, failure)
            assertEquals(0, down.suppressed.size)
            assertEquals(proposals(), anchor.pending(type, id))

            // A conflict is still retried.
            orders = chained()
            backend.conflictsToInject = 1
            assertEquals(CommandResult.Accepted(PendingOrder("book")), orders.handle(id, PlaceOrder("book")))
            assertEquals(head(1), anchor.confirmed(type, id))
        }

    @Test
    fun `an anchor's own cancellation during withdraw never stops a conflict being retried`() =
        runTest {
            // What an anchor that bounds withdraw with withTimeout throws when it times out.
            anchor.failWithdraw = CancellationException("the anchor's withdraw timed out")
            backend.conflictsToInject = 1

            assertEquals(CommandResult.Accepted(PendingOrder("book")), orders.handle(id, PlaceOrder("book")))
            assertEquals(head(1), anchor.confirmed(type, id))
        }

    @Test
    fun `a state that does not round-trip fails the write and stores nothing`() =
        runTest {
            val dropsReason =
                object : StubRepository<Order>(backend) {
                    override fun get(id: AggregateId): Order? = super.get(id)?.let { if (it is CancelledOrder) it.copy(reason = "") else it }
                }
            orders = chained(repository = dropsReason)
            orders.handle(id, PlaceOrder("book"))

            val failure = assertFailsWith<StateDoesNotRoundTripException> { orders.handle(id, CancelOrder("changed mind")) }

            assertEquals(id, failure.aggregateId)
            assertEquals(1L, version())
            assertEquals(1, backend.events.size)
            assertEquals(1, backend.commands.size)
            assertEquals(PendingOrder("book"), dropsReason.store[id])
            assertEquals(head(1), anchor.confirmed(type, id))
            assertEquals(listOf(proposals().last()), anchor.withdrawn(type, id))
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `an accepted command with no events is refused on a chained manager`() =
        runTest {
            orders.handle(id, PlaceOrder("book"))

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, DecideWith { state -> accept(state!!) }) }

            assertEquals("a chained aggregate must raise an event for every accepted command", failure.message)
            assertEquals(1L, version())
            assertEquals(1, backend.commands.size)
        }

    @Test
    fun `a chained manager refuses to run inside an outer transaction`() {
        val failure =
            assertFailsWith<IllegalStateException> {
                backend.inTransaction { runBlocking { orders.handle(id, PlaceOrder("book")) } }
            }

        assertEquals("a chained aggregate can't run inside an outer transaction", failure.message)
        assertEquals(emptyList(), anchor.calls)
        assertNull(version())
    }

    @Test
    fun `verifiedState refuses tampered state`() =
        runTest {
            orders.handle(id, PlaceOrder("book"))
            assertEquals(PendingOrder("book"), orders.verifiedState(id))
            repo.store[id] = PendingOrder("forged")

            val failure = assertFailsWith<ChainTamperedException> { orders.verifiedState(id) }

            assertEquals(TamperReason.STATE_MISMATCH, failure.reason)
        }

    @Test
    fun `verifiedState of a missing aggregate is null`() =
        runTest {
            assertNull(orders.verifiedState(id))
        }

    @Test
    fun `verifiedState needs a chained manager, outside an outer transaction`() {
        val unchained = AggregateManager(kind, repo, backend, NoOrder)

        val notChained = assertFailsWith<IllegalStateException> { runBlocking { unchained.verifiedState(id) } }
        val inside = assertFailsWith<IllegalStateException> { backend.inTransaction { runBlocking { orders.verifiedState(id) } } }

        assertEquals("verifiedState needs a chained manager", notChained.message)
        assertEquals("a chained aggregate can't run inside an outer transaction", inside.message)
    }

    @Test
    fun `a recorded answer is verified before it is returned`() =
        runTest {
            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"))
            assertEquals(CommandResult.Accepted(PendingOrder("book")), orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1")))
            repo.store[id] = PendingOrder("forged")

            assertFailsWith<ChainTamperedException> { orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1")) }
        }

    @Test
    fun `a write committed between reading the chain and the state is not tampering`() =
        runTest {
            val racer = chained()
            var armed = false
            val racing =
                object : Repository<Order> {
                    override fun get(id: AggregateId): Order? {
                        if (armed) {
                            armed = false
                            // Another writer commits after this read's chain was loaded, before its state is.
                            runBlocking { racer.handle(id, rename()) }
                        }
                        return repo.get(id)
                    }

                    override fun save(
                        id: AggregateId,
                        state: Order,
                    ) = repo.save(id, state)
                }
            orders = chained(repository = racing)
            orders.handle(id, PlaceOrder("book"))
            armed = true

            val result = orders.handle(id, ShipOrder)

            assertEquals(CommandResult.Accepted(ShippedOrder("book+")), result)
            assertFalse(armed)
            assertEquals(listOf(1L, 2L, 3L), backend.events.map { it.metadata.sequence })
            assertEquals(ShippedOrder("book+"), orders.verifiedState(id))
            assertEquals(head(3), anchor.confirmed(type, id))
        }

    @Test
    fun `a proposal refused because the head moved is retried and accepted`() =
        runTest {
            val racer = chained()
            orders.handle(id, PlaceOrder("book"))
            var armed = true
            anchor.onCall = { name ->
                if (name == "propose" && armed) {
                    armed = false
                    // Another writer commits and confirms the same sequence just before this proposal.
                    racer.handle(id, rename())
                }
            }
            var decisions = 0

            val result = orders.handle(id, DecideWith { state -> decisions++; (state as PendingOrder).ship() })

            assertEquals(CommandResult.Accepted(ShippedOrder("book+")), result)
            assertEquals(2, decisions)
            assertEquals(1, anchor.calls.count { it.name == "withdraw" }, "the refused proposal is withdrawn, a no-op")
            assertEquals(emptyList(), anchor.withdrawn(type, id))
            assertEquals(listOf(1L, 2L, 3L), backend.events.map { it.metadata.sequence })
            assertEquals(head(3), anchor.confirmed(type, id))
            assertEquals(ShippedOrder("book+"), orders.verifiedState(id))
        }

    @Test
    fun `a recorded acceptance with no event of its command is tampering`() =
        runTest {
            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"))
            backend.commands[StubPersistenceBackend.CommandKey(type, id, CommandId("forged"))] = HandledCommand.Accepted

            val failure = assertFailsWith<ChainTamperedException> { orders.handle(id, ShipOrder, commandId = CommandId("forged")) }

            assertEquals(TamperReason.COMMAND_HISTORY_MISMATCH, failure.reason)
            assertEquals(1L, version())
            assertEquals(1, backend.events.size)
        }

    @Test
    fun `a command whose record was deleted is not decided again`() =
        runTest {
            orders = chained(anchor = NoAnchor)
            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"))
            backend.commands.clear()
            var decisions = 0

            val failure =
                assertFailsWith<ChainTamperedException> {
                    orders.handle(id, DecideWith { state -> decisions++; (state as PendingOrder).ship() }, commandId = CommandId("c-1"))
                }

            assertEquals(TamperReason.COMMAND_HISTORY_MISMATCH, failure.reason)
            assertEquals(0, decisions)
            assertEquals(1L, version())
            assertEquals(1, backend.events.size)
            assertEquals(0, backend.commands.size)
        }

    @Test
    fun `each event is linked to its causation and correlation ids`() =
        runTest {
            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"), correlationId = CorrelationId("r-1"))

            val stored = backend.loadChain(type, id).single()
            assertEquals(CommandId("c-1"), stored.causationId)
            assertEquals(CorrelationId("r-1"), stored.correlationId)
            backend.events[0] = backend.events[0].let { it.copy(metadata = it.metadata.copy(correlationId = CorrelationId("r-2"))) }

            assertEquals(TamperReason.LINK_MISMATCH, assertFailsWith<ChainTamperedException> { orders.verifiedState(id) }.reason)
        }
}
