package io.kotmod.postgres

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainedForm
import io.kotmod.CommandId
import io.kotmod.CorrelationId
import io.kotmod.EventId
import io.kotmod.EventMetadata
import io.kotmod.PendingEvent
import io.kotmod.SerializedEvent
import io.kotmod.chain.Link
import io.kotmod.postgres.support.IntegrationTest
import io.kotmod.postgres.support.orderEventSerialization
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderPlaced
import java.sql.SQLException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.time.Instant

class ChainStorageIntegrationTest : IntegrationTest() {
    private val backend get() = PostgresDomainPersistenceBackend(jdbc, orderEventSerialization())
    private val order = AggregateType("Order")

    private fun link(fill: Int) = Link(ByteArray(32) { fill.toByte() })

    private fun pending(
        aggregate: String,
        sequence: Long,
        chained: ChainedForm? = null,
        correlationId: CorrelationId? = null,
        timestamp: Instant = Instant.parse("2026-10-06T10:00:00.123456Z"),
    ): PendingEvent<OrderEvent> = PendingEvent(
        EventMetadata(EventId("$aggregate-$sequence"), order, AggregateId(aggregate), CommandId("cmd-$aggregate-$sequence"), correlationId, timestamp, sequence),
        OrderPlaced("book"),
        chained,
    )

    @Test
    fun `a chained event's links and serialized form are stored as given`() {
        val given = SerializedEvent("Hand", 7, """{"as":"given"}""")
        backend.appendEvents(listOf(pending("o-1", 1, ChainedForm(given, link(1), link(2)), CorrelationId("r-1"))))

        val stored = backend.loadChain(order, AggregateId("o-1")).single()

        assertEquals(1L, stored.sequence)
        assertEquals(EventId("o-1-1"), stored.eventId)
        assertEquals(CommandId("cmd-o-1-1"), stored.causationId)
        assertEquals(CorrelationId("r-1"), stored.correlationId)
        assertEquals(given, stored.serialized)
        assertEquals(link(1), stored.link)
        assertEquals(link(2), stored.stateHash)
        assertEquals(1_791_280_800_123_456L, stored.timestampMicros)
    }

    @Test
    fun `an unchained event loads with null links`() {
        backend.appendEvents(listOf(pending("o-1", 1)))

        val stored = backend.loadChain(order, AggregateId("o-1")).single()

        assertNull(stored.link)
        assertNull(stored.stateHash)
        assertNull(stored.correlationId)
        assertEquals(orderEventSerialization().serialize(OrderPlaced("book")), stored.serialized)
    }

    @Test
    fun `loadChain returns the aggregate's events in sequence order only`() {
        backend.appendEvents(listOf(pending("o-1", 2), pending("o-2", 1), pending("o-1", 1), pending("o-2", 2), pending("o-1", 3)))

        assertEquals(listOf(1L, 2L, 3L), backend.loadChain(order, AggregateId("o-1")).map { it.sequence })
        assertEquals(listOf(1L, 2L), backend.loadChain(order, AggregateId("o-2")).map { it.sequence })
    }

    @Test
    fun `a link that isn't 32 bytes is refused by the database`() {
        backend.appendEvents(listOf(pending("o-1", 1)))

        assertFailsWith<SQLException> {
            dataSource.connection.use { conn ->
                conn.prepareStatement("UPDATE ddd_domain_event SET chain_link = ?").use { ps ->
                    ps.setBytes(1, ByteArray(31))
                    ps.executeUpdate()
                }
            }
        }
    }
}
