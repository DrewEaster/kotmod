package io.kotmod.postgres.support

import io.kotmod.AggregateId
import io.kotmod.Repository
import io.kotmod.jdbc.JdbcContext
import io.kotmod.support.Order
import io.kotmod.support.PendingOrder
import io.kotmod.support.ShippedOrder
import javax.sql.DataSource

/** Stores pending and shipped orders in `handle_test_order`, one row per order, for managers run against Postgres. */
class OrderTable(
    private val jdbc: JdbcContext,
) : Repository<Order> {
    override fun get(id: AggregateId): Order? =
        jdbc.withConnection { conn ->
            conn.prepareStatement("SELECT status, name FROM handle_test_order WHERE id = ?").use { ps ->
                ps.setString(1, id.value)
                ps.executeQuery().use { rs ->
                    if (!rs.next()) null else if (rs.getString(1) == "PENDING") PendingOrder(rs.getString(2)) else ShippedOrder(rs.getString(2))
                }
            }
        }

    override fun save(
        id: AggregateId,
        state: Order,
    ) {
        val (status, name) =
            when (state) {
                is PendingOrder -> "PENDING" to state.name
                is ShippedOrder -> "SHIPPED" to state.name
                else -> error("unsupported state $state")
            }
        jdbc.withConnection { conn ->
            conn
                .prepareStatement(
                    "INSERT INTO handle_test_order (id, status, name) VALUES (?, ?, ?) " +
                        "ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, name = EXCLUDED.name",
                ).use { ps ->
                    ps.setString(1, id.value)
                    ps.setString(2, status)
                    ps.setString(3, name)
                    ps.executeUpdate()
                }
        }
    }

    companion object {
        /** Creates `handle_test_order` if it's missing and empties it. */
        fun reset(dataSource: DataSource) {
            dataSource.connection.use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("CREATE TABLE IF NOT EXISTS handle_test_order (id TEXT PRIMARY KEY, status TEXT NOT NULL, name TEXT NOT NULL)")
                    stmt.execute("TRUNCATE handle_test_order")
                }
            }
        }
    }
}
