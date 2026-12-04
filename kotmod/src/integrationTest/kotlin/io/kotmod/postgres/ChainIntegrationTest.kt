package io.kotmod.postgres

import io.kotmod.AggregateId
import io.kotmod.AggregateManager
import io.kotmod.AggregateType
import io.kotmod.ChainTamperedException
import io.kotmod.ChainedForm
import io.kotmod.CommandId
import io.kotmod.CommandResult
import io.kotmod.EventId
import io.kotmod.EventMetadata
import io.kotmod.PendingEvent
import io.kotmod.accept
import io.kotmod.chain.ChainHead
import io.kotmod.chain.ChainLinks
import io.kotmod.chain.Chaining
import io.kotmod.chain.FakeAnchor
import io.kotmod.chain.Link
import io.kotmod.chain.TamperReason
import io.kotmod.chain.epochMicros
import io.kotmod.postgres.support.IntegrationTest
import io.kotmod.postgres.support.OrderTable
import io.kotmod.postgres.support.orderEventSerialization
import io.kotmod.support.DecideWith
import io.kotmod.support.NoOrder
import io.kotmod.support.Order
import io.kotmod.support.OrderCommand
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderPlaced
import io.kotmod.support.OrderRejection
import io.kotmod.support.PendingOrder
import io.kotmod.support.PlaceOrder
import io.kotmod.support.orderStateSerializer
import io.kotmod.support.testOrderKind
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Instant

class ChainIntegrationTest : IntegrationTest() {
    private val type = AggregateType("Order")
    private val id = AggregateId("o-1")
    private val backend get() = PostgresDomainPersistenceBackend(jdbc, orderEventSerialization())
    private lateinit var anchor: FakeAnchor
    private lateinit var orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>

    @BeforeEach
    fun setUp() {
        OrderTable.reset(dataSource)
        anchor = FakeAnchor()
        orders = chained()
    }

    private fun chained(maxConflictRetries: Int = 5) =
        AggregateManager(
            testOrderKind(),
            OrderTable(jdbc),
            backend,
            NoOrder,
            maxConflictRetries = maxConflictRetries,
            chaining = Chaining(orderStateSerializer, anchor),
        )

    /** Renames a pending order to "<name>+", with one event; acceptable again and again. [before] runs first. */
    private fun rename(before: () -> Unit = {}) =
        DecideWith { state ->
            before()
            accept(PendingOrder((state as PendingOrder).name + "+"), OrderPlaced("renamed"))
        }

    private fun execute(sql: String) = dataSource.connection.use { conn -> conn.createStatement().use { it.executeUpdate(sql) } }

    private fun version(): Long =
        dataSource.connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT aggregate_version FROM ddd_aggregate_root WHERE aggregate_id = '${id.value}'").use { rs ->
                    rs.next()
                    rs.getLong(1)
                }
            }
        }

    /** Places the order and renames it twice: three events, each anchored and confirmed. */
    private suspend fun threeEvents() {
        orders.handle(id, PlaceOrder("book"))
        orders.handle(id, rename())
        orders.handle(id, rename())
        assertEquals(3L, version())
    }

    private suspend fun assertNextCommandFails(
        reason: TamperReason,
        expectedVersion: Long,
    ) {
        val failure = assertFailsWith<ChainTamperedException> { orders.handle(id, rename()) }
        assertEquals(reason, failure.reason)
        assertEquals(expectedVersion, version(), "nothing was written")
    }

    @Test
    fun `deleting an event row by SQL fails the next command`() =
        runBlocking {
            threeEvents()

            execute("DELETE FROM ddd_domain_event WHERE aggregate_sequence = 2")

            assertNextCommandFails(TamperReason.SEQUENCE_GAP, expectedVersion = 3)
        }

    @Test
    fun `editing a payload by SQL fails the next command`() =
        runBlocking {
            threeEvents()

            execute("""UPDATE ddd_domain_event SET event_payload = '{"name":"forged"}' WHERE aggregate_sequence = 1""")

            assertNextCommandFails(TamperReason.LINK_MISMATCH, expectedVersion = 3)
        }

    @Test
    fun `editing the state table by SQL fails the next command`() =
        runBlocking {
            threeEvents()

            execute("UPDATE handle_test_order SET name = 'forged'")

            assertNextCommandFails(TamperReason.STATE_MISMATCH, expectedVersion = 3)
        }

    @Test
    fun `winding back the last events and state by SQL is caught by the anchor`() =
        runBlocking {
            threeEvents()

            // A valid shorter chain: the events, state and bookkeeping exactly as they were after the first command.
            execute("DELETE FROM ddd_domain_event WHERE aggregate_sequence > 1")
            execute("UPDATE handle_test_order SET name = 'book'")
            execute("UPDATE ddd_aggregate_root SET aggregate_version = 1, last_sequence = 1")

            assertNextCommandFails(TamperReason.ANCHOR_AHEAD, expectedVersion = 1)
        }

    @Test
    fun `a command recorded as accepted by SQL with no event of its own fails`() =
        runBlocking {
            threeEvents()

            execute("INSERT INTO ddd_command_history (aggregate_type, aggregate_id, command_id) VALUES ('Order', 'o-1', 'forged')")

            val failure = assertFailsWith<ChainTamperedException> { orders.handle(id, rename(), commandId = CommandId("forged")) }
            assertEquals(TamperReason.COMMAND_HISTORY_MISMATCH, failure.reason)
            assertEquals(3L, version(), "nothing was written")
        }

    @Test
    fun `racing writers never raise a tamper alarm`() =
        runBlocking {
            val parties = 8
            orders.handle(id, PlaceOrder("book"))
            // Every failed attempt means another racer committed since it read, so parties - 1 retries are enough.
            val racers = chained(maxConflictRetries = parties - 1)
            val barrier = CyclicBarrier(parties)
            val decisions = AtomicInteger()
            // Only the first decisions wait, so all the racers decide on the same snapshot.
            val meet = { if (decisions.incrementAndGet() <= parties) barrier.await(10, TimeUnit.SECONDS) }

            val results =
                (1..parties)
                    .map { n -> async(Dispatchers.IO) { racers.handle(id, rename(meet), commandId = CommandId("race-$n")) } }
                    .awaitAll()

            results.forEach { assertTrue(it is CommandResult.Accepted || it is CommandResult.Rejected, "unexpected result $it") }
            assertEquals(parties, results.count { it is CommandResult.Accepted })
            assertTrue(decisions.get() >= 2 * parties - 1, "all but one racer lost a race and decided again, ${decisions.get()} decisions")
            val stored = backend.loadChain(type, id)
            assertEquals(parties + 1, stored.size)
            assertEquals(PendingOrder("book" + "+".repeat(parties)), chained().verifiedState(id))
            val last = stored.last()
            assertEquals(ChainHead(last.sequence, last.link!!), anchor.confirmed(type, id))
            // Every proposal the anchor accepted and that didn't commit was withdrawn by the writer that lost (it may
            // already have been dropped by the winner's confirm, which makes the withdraw a no-op). The other withdraws
            // are of proposals the anchor refused, and no committed head was ever withdrawn.
            val committed = stored.map { ChainHead(it.sequence, it.link!!) }
            val proposed = anchor.proposed(type, id)
            val lost = proposed - committed.toSet()
            val withdrawCalls = anchor.calls.filter { it.name == "withdraw" }.map { it.head }
            assertTrue(withdrawCalls.none { it in committed }, "a committed head was withdrawn")
            assertTrue(withdrawCalls.containsAll(lost), "a lost proposal was not withdrawn")
            assertTrue((withdrawCalls - lost.toSet()).none { it in proposed }, "every other withdraw is of a refused proposal")
            assertEquals(emptyList(), anchor.pending(type, id))
        }

    @Test
    fun `a timestamp with nanoseconds round-trips`() =
        runBlocking {
            val timestamp = Instant.parse("2026-10-06T10:00:00.123456789Z")
            val state = PendingOrder("book")
            val serialized = orderEventSerialization().serialize(OrderPlaced("book"))
            val stateHash = ChainLinks.stateHash(orderStateSerializer, state)
            val micros = epochMicros(timestamp.epochSeconds, timestamp.nanosecondsOfSecond)
            val link = ChainLinks.link(Link.ZERO, type, id, 1, EventId("e-1"), CommandId("c-1"), null, serialized, micros, stateHash)
            jdbc.inTransaction {
                backend.saveMeta(type, id, expectedVersion = null, eventCount = 1)
                OrderTable(jdbc).save(id, state)
                backend.appendEvents(
                    listOf(
                        PendingEvent(
                            EventMetadata(EventId("e-1"), type, id, CommandId("c-1"), null, timestamp, 1),
                            OrderPlaced("book"),
                            ChainedForm(serialized, link, stateHash),
                        ),
                    ),
                )
            }
            anchor.setConfirmed(type, id, ChainHead(1, link))

            assertEquals(micros, backend.loadChain(type, id).single().timestampMicros)
            assertEquals(state, orders.verifiedState(id))
        }
}
