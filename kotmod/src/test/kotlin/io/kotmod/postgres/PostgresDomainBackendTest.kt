package io.kotmod.postgres

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainedForm
import io.kotmod.CommandId
import io.kotmod.EventId
import io.kotmod.EventMetadata
import io.kotmod.PendingEvent
import io.kotmod.chain.Link
import io.kotmod.jdbc.JdbcContext
import io.kotmod.postgres.support.orderEventSerialization
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderPlaced
import io.mockk.every
import io.mockk.mockk
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.OffsetDateTime
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Instant

class PostgresDomainBackendTest {
    private val timestamp = Instant.parse("2026-10-06T10:00:00.123456789Z")

    /** Appends [event] through a mocked connection and returns the value bound to `event_timestamp`. */
    private fun boundTimestamp(event: PendingEvent<OrderEvent>): OffsetDateTime {
        val bound = mutableMapOf<Int, Any?>()
        val statement = mockk<PreparedStatement>(relaxed = true)
        every { statement.setObject(any<Int>(), any()) } answers { bound[firstArg()] = secondArg() }
        val connection = mockk<Connection>(relaxed = true)
        every { connection.prepareStatement(any<String>()) } returns statement
        val jdbc =
            object : JdbcContext {
                override fun <R> withConnection(block: (Connection) -> R): R = block(connection)

                override fun <R> inTransaction(block: () -> R): R = block()

                override fun isInTransaction(): Boolean = true
            }

        PostgresDomainPersistenceBackend(jdbc, orderEventSerialization()).appendEvents(listOf(event))

        return bound[10] as OffsetDateTime
    }

    private fun event(chained: ChainedForm?) =
        PendingEvent<OrderEvent>(
            EventMetadata(EventId("e-1"), AggregateType("Order"), AggregateId("o-1"), CommandId("c-1"), null, timestamp, 1),
            OrderPlaced("book"),
            chained,
        )

    @Test
    fun `a chained event's timestamp is truncated to microseconds, as its link hashes it, not rounded by the database`() {
        val chained = ChainedForm(orderEventSerialization().serialize(OrderPlaced("book")), Link(ByteArray(32)), Link(ByteArray(32)))

        assertEquals(123_456_000, boundTimestamp(event(chained)).nano)
    }

    @Test
    fun `an unchained event's timestamp is bound as given`() {
        assertEquals(123_456_789, boundTimestamp(event(null)).nano)
    }
}
