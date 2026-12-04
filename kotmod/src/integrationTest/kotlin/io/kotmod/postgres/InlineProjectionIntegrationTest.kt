package io.kotmod.postgres

import io.kotmod.AggregateId
import io.kotmod.AggregateManager
import io.kotmod.InlineProjection
import io.kotmod.postgres.support.IntegrationTest
import io.kotmod.postgres.support.OrderTable
import io.kotmod.postgres.support.orderEventSerialization
import io.kotmod.support.NoOrder
import io.kotmod.support.Order
import io.kotmod.support.OrderCommand
import io.kotmod.support.OrderEvent
import io.kotmod.support.OrderRejection
import io.kotmod.support.PlaceOrder
import io.kotmod.support.testOrderKind
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class InlineProjectionIntegrationTest : IntegrationTest() {
    private val id = AggregateId("o-1")

    @BeforeEach
    fun setUp() {
        OrderTable.reset(dataSource)
        dataSource.connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.execute("CREATE TABLE IF NOT EXISTS projection_test_row (aggregate_id TEXT NOT NULL, sequence BIGINT NOT NULL)")
                stmt.execute("TRUNCATE projection_test_row")
            }
        }
    }

    /** Writes one row per event, through the backend's own [jdbc] so the rows join the command's transaction. */
    private val rowWriter =
        InlineProjection<OrderEvent> { aggregateId, events ->
            jdbc.withConnection { conn ->
                conn.prepareStatement("INSERT INTO projection_test_row (aggregate_id, sequence) VALUES (?, ?)").use { ps ->
                    for (event in events) {
                        ps.setString(1, aggregateId.value)
                        ps.setLong(2, event.metadata.sequence)
                        ps.executeUpdate()
                    }
                }
            }
        }

    private fun manager(vararg projections: InlineProjection<OrderEvent>): AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection> =
        AggregateManager(
            testOrderKind(),
            OrderTable(jdbc),
            PostgresDomainPersistenceBackend(jdbc, orderEventSerialization()),
            NoOrder,
            projections = projections.toList(),
        )

    private fun count(sql: String): Int =
        dataSource.connection.use { conn -> conn.createStatement().use { it.executeQuery(sql).use { rs -> rs.next(); rs.getInt(1) } } }

    @Test
    fun `a projection's rows commit with the command`() =
        runBlocking {
            manager(rowWriter).handle(id, PlaceOrder("book"))

            assertEquals(1, count("SELECT count(*) FROM projection_test_row WHERE aggregate_id = 'o-1' AND sequence = 1"))
            assertEquals(1, count("SELECT count(*) FROM ddd_domain_event"))
        }

    @Test
    fun `a projection's rows roll back with the command when a later projection fails`() =
        runBlocking {
            val orders = manager(rowWriter, InlineProjection { _, _ -> throw IllegalStateException("later failure") })

            assertFailsWith<IllegalStateException> { orders.handle(id, PlaceOrder("book")) }

            assertEquals(0, count("SELECT count(*) FROM projection_test_row"))
            assertEquals(0, count("SELECT count(*) FROM ddd_domain_event"))
            assertEquals(0, count("SELECT count(*) FROM ddd_command_history"))
            assertEquals(0, count("SELECT count(*) FROM handle_test_order"))
        }
}
