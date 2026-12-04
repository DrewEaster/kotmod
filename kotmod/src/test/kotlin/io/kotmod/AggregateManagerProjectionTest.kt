package io.kotmod

import io.kotmod.chain.Chaining
import io.kotmod.chain.FakeAnchor
import io.kotmod.support.CancelOrder
import io.kotmod.support.DecideWith
import io.kotmod.support.NoOrder
import io.kotmod.support.Order
import io.kotmod.support.OrderCommand
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderPlaced
import io.kotmod.support.OrderRejection
import io.kotmod.support.PendingOrder
import io.kotmod.support.PlaceOrder
import io.kotmod.support.ShipOrder
import io.kotmod.support.StubPersistenceBackend
import io.kotmod.support.StubRepository
import io.kotmod.support.orderStateSerializer
import io.kotmod.support.testOrderKind
import kotlinx.coroutines.test.runTest
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AggregateManagerProjectionTest {
    private val type = AggregateType("Order")
    private val id = AggregateId("o-1")
    private lateinit var backend: StubPersistenceBackend<OrderEvent>
    private lateinit var repo: StubRepository<Order>
    private val calls = mutableListOf<Pair<AggregateId, List<PendingEvent<OrderEvent>>>>()
    private val depths = mutableListOf<Boolean>()

    @BeforeTest
    fun setUp() {
        backend = StubPersistenceBackend()
        repo = StubRepository(backend)
    }

    private val recording =
        InlineProjection<OrderEvent> { aggregateId, events ->
            depths += backend.isInTransaction()
            calls += aggregateId to events
        }

    private fun manager(vararg projections: InlineProjection<OrderEvent>) =
        AggregateManager(testOrderKind(), repo, backend, NoOrder, projections = projections.toList())

    private fun version() = backend.metas[StubPersistenceBackend.Key(type, id)]?.version

    @Test
    fun `projections get the accepted events in order with their sequences`() =
        runTest {
            val orders = manager(recording)

            orders.handle(id, DecideWith { accept(PendingOrder("book"), OrderPlaced("book"), OrderPlaced("pen")) })
            orders.handle(id, ShipOrder)

            assertEquals(listOf(id, id), calls.map { it.first })
            assertEquals(listOf(listOf(1L, 2L), listOf(3L)), calls.map { call -> call.second.map { it.metadata.sequence } })
            assertEquals(listOf(OrderPlaced("book"), OrderPlaced("pen")), calls[0].second.map { it.event })
            assertEquals(backend.events, calls.flatMap { it.second })
        }

    @Test
    fun `projections run in list order`() =
        runTest {
            val seen = mutableListOf<String>()
            val orders = manager({ _, _ -> seen += "a" }, { _, _ -> seen += "b" })

            orders.handle(id, PlaceOrder("book"))

            assertEquals(listOf("a", "b"), seen)
        }

    @Test
    fun `projections run inside the write transaction`() =
        runTest {
            manager(recording).handle(id, PlaceOrder("book"))

            assertEquals(listOf(true), depths)
        }

    @Test
    fun `a failing projection rolls the command back`() =
        runTest {
            val orders = manager(InlineProjection { _, _ -> throw IllegalStateException("projection down") })

            val failure = assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertEquals("projection down", failure.message)
            assertNull(version())
            assertNull(repo.store[id])
            assertEquals(0, backend.events.size)
            assertEquals(0, backend.commands.size)
        }

    @Test
    fun `a failing projection is not retried`() =
        runTest {
            var runs = 0
            val orders = manager(InlineProjection { _, _ -> runs++; throw OptimisticConcurrencyException(type, id, 0) })

            assertFailsWith<OptimisticConcurrencyException> { orders.handle(id, PlaceOrder("book")) }.also { assertNotNull(it) }

            assertEquals(1, runs)
        }

    @Test
    fun `a rejected command projects nothing`() =
        runTest {
            val orders = manager(recording)
            orders.handle(id, PlaceOrder("book"))
            orders.handle(id, ShipOrder)
            calls.clear()

            orders.handle(id, CancelOrder("too late"))

            assertEquals(emptyList(), calls)
        }

    @Test
    fun `a recorded answer projects nothing`() =
        runTest {
            val orders = manager(recording)
            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"))
            calls.clear()

            orders.handle(id, PlaceOrder("book"), commandId = CommandId("c-1"))

            assertEquals(emptyList(), calls)
        }

    @Test
    fun `an accepted command with no events projects nothing`() =
        runTest {
            val orders = manager(recording)
            orders.handle(id, PlaceOrder("book"))
            calls.clear()

            orders.handle(id, DecideWith { state -> accept(state!!) })

            assertEquals(emptyList(), calls)
            assertEquals(2L, version())
        }

    @Test
    fun `projections run for a chained manager after the round-trip check`() =
        runTest {
            val orders =
                AggregateManager(
                    testOrderKind(),
                    repo,
                    backend,
                    NoOrder,
                    projections =
                        listOf(
                            InlineProjection { _, events ->
                                assertTrue(backend.isInTransaction())
                                assertEquals(PendingOrder("book"), repo.store[id], "the state is saved before the projection")
                                assertEquals(backend.events, events, "the events are appended before the projection")
                                assertEquals(0, backend.commands.size, "the command is recorded after the projection")
                                depths += true
                                calls += id to events
                            },
                        ),
                    chaining = Chaining(orderStateSerializer, FakeAnchor()),
                )

            orders.handle(id, PlaceOrder("book"))

            assertEquals(1, calls.size)
            assertNotNull(calls.single().second.single().chained, "chained events carry their chained form")
            assertEquals(1, backend.commands.size)
        }

    @Test
    fun `a failing projection rolls a chained command back`() =
        runTest {
            val orders =
                AggregateManager(
                    testOrderKind(),
                    repo,
                    backend,
                    NoOrder,
                    projections = listOf(InlineProjection { _, _ -> throw IllegalStateException("projection down") }),
                    chaining = Chaining(orderStateSerializer, FakeAnchor()),
                )

            assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertNull(version())
            assertNull(repo.store[id])
            assertEquals(0, backend.events.size)
        }
}
