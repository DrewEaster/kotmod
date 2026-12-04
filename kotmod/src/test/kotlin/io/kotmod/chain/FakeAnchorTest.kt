package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class FakeAnchorTest {
    private val type = AggregateType("Order")
    private val id = AggregateId("o-1")
    private val anchor = FakeAnchor()

    private fun head(
        sequence: Long,
        byte: Int,
    ) = ChainHead(sequence, Link(ByteArray(32) { byte.toByte() }))

    @Test
    fun `withdraw removes only that exact pending proposal, once`() =
        runTest {
            anchor.propose(type, id, head(1, 1))
            anchor.propose(type, id, head(1, 2))

            anchor.withdraw(type, id, head(1, 1))
            anchor.withdraw(type, id, head(1, 1))

            assertEquals(listOf(head(1, 2)), anchor.pending(type, id))
            assertEquals(listOf(head(1, 1)), anchor.withdrawn(type, id))
        }

    @Test
    fun `withdrawing an unknown or a confirmed head does nothing`() =
        runTest {
            anchor.propose(type, id, head(1, 1))
            anchor.confirm(type, id, head(1, 1))
            anchor.propose(type, id, head(2, 1))

            anchor.withdraw(type, id, head(1, 1))
            anchor.withdraw(type, id, head(2, 9))
            anchor.withdraw(type, id, head(3, 1))

            assertEquals(head(1, 1), anchor.confirmed(type, id))
            assertEquals(listOf(head(2, 1)), anchor.pending(type, id))
            assertEquals(emptyList(), anchor.withdrawn(type, id))
        }
}
