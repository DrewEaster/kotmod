package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.CommandId
import io.kotmod.CorrelationId
import io.kotmod.EventId
import io.kotmod.SerializedEvent
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import java.nio.ByteBuffer
import java.security.MessageDigest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals

class ChainLinksTest {
    @Serializable
    private data class Counter(
        val count: Int,
        val name: String,
    )

    private fun sha256(bytes: ByteArray): ByteArray = MessageDigest.getInstance("SHA-256").digest(bytes)

    private fun lp(s: String): ByteArray {
        val b = s.toByteArray(Charsets.UTF_8)
        return u32(b.size) + b
    }

    private fun u32(v: Int): ByteArray = ByteBuffer.allocate(4).putInt(v).array()

    private fun u64(v: Long): ByteArray = ByteBuffer.allocate(8).putLong(v).array()

    private fun i64(v: Long): ByteArray = u64(v)

    private val seven = Link(ByteArray(32) { 7 })
    private val other = Link(ByteArray(32) { 9 })

    private fun base(
        previous: Link = Link.ZERO,
        type: String = "Order",
        id: String = "o-1",
        sequence: Long = 1,
        eventId: String = "e-1",
        causationId: String = "c-1",
        correlationId: String? = null,
        eventType: String = "OrderPlaced",
        version: Int = 1,
        payload: String = """{"item":"book"}""",
        timestamp: Long = 1_700_000_000_000_000,
        stateHash: Link = seven,
    ): Link =
        ChainLinks.link(
            previous,
            AggregateType(type),
            AggregateId(id),
            sequence,
            EventId(eventId),
            CommandId(causationId),
            correlationId?.let(::CorrelationId),
            SerializedEvent(eventType, version, payload),
            timestamp,
            stateHash,
        )

    @Test
    fun `the link is SHA-256 over the documented encoding`() {
        val expected =
            sha256(
                "kotmod-chain-v1".toByteArray() + ByteArray(32) + lp("Order") + lp("o-1") + u64(1) + lp("e-1") +
                    lp("c-1") + byteArrayOf(0) +
                    lp("OrderPlaced") + u32(1) + lp("""{"item":"book"}""") + i64(1_700_000_000_000_000) +
                    ByteArray(32) { 7 },
            )
        assertEquals(Link(expected), base())
    }

    @Test
    fun `a correlation id is encoded after a marker byte`() {
        val expected =
            sha256(
                "kotmod-chain-v1".toByteArray() + ByteArray(32) + lp("Order") + lp("o-1") + u64(1) + lp("e-1") +
                    lp("c-1") + byteArrayOf(1) + lp("r-1") +
                    lp("OrderPlaced") + u32(1) + lp("""{"item":"book"}""") + i64(1_700_000_000_000_000) +
                    ByteArray(32) { 7 },
            )
        assertEquals(Link(expected), base(correlationId = "r-1"))
    }

    @Test
    fun `changing any field changes the link`() {
        val original = base()
        assertNotEquals(original, base(previous = other))
        assertNotEquals(original, base(type = "Orderx"))
        assertNotEquals(original, base(id = "o-2"))
        assertNotEquals(original, base(sequence = 2))
        assertNotEquals(original, base(eventId = "e-2"))
        assertNotEquals(original, base(causationId = "c-2"))
        assertNotEquals(original, base(correlationId = "r-1"))
        assertNotEquals(base(correlationId = "r-1"), base(correlationId = "r-2"))
        assertNotEquals(original, base(eventType = "OrderShipped"))
        assertNotEquals(original, base(version = 2))
        assertNotEquals(original, base(payload = """{"item":"pen"}"""))
        assertNotEquals(original, base(timestamp = 1_700_000_000_000_001))
        assertNotEquals(original, base(stateHash = other))
    }

    @Test
    fun `length prefixes keep fields apart`() {
        assertNotEquals(base(id = "ab", eventId = "c"), base(id = "a", eventId = "bc"))
    }

    @Serializable
    private data class Inner(
        val zeta: Int,
        val alpha: String,
    )

    @Serializable
    private data class Outer(
        val name: String,
        val inner: Inner,
        val counts: List<Int>,
        val missing: String?,
        val Upper: Boolean,
    )

    @Test
    fun `the state hash is SHA-256 of the state's canonical JSON`() {
        val state = Outer("café \"q\"", Inner(1, "x"), listOf(3, 1, 2), null, true)
        // Keys sorted at every level by UTF-16 code unit ("Upper" before lowercase), arrays in order, no whitespace.
        val canonical = """{"Upper":true,"counts":[3,1,2],"inner":{"alpha":"x","zeta":1},"missing":null,"name":"café \"q\""}"""

        assertEquals(Link(sha256(canonical.toByteArray(Charsets.UTF_8))), ChainLinks.stateHash(Outer.serializer(), state))
        assertNotEquals(ChainLinks.stateHash(Counter.serializer(), Counter(3, "a")), ChainLinks.stateHash(Counter.serializer(), Counter(4, "a")))
        assertEquals(Link(sha256("\"a\"".toByteArray())), ChainLinks.stateHash(String.serializer(), "a"))
    }

    @Test
    fun `a link must be 32 bytes`() {
        assertFailsWith<IllegalArgumentException> { Link(ByteArray(31)) }
        assertFailsWith<IllegalArgumentException> { Link(ByteArray(33)) }
    }

    @Test
    fun `links compare by content and print as lowercase hex`() {
        assertEquals(Link(ByteArray(32)), Link.ZERO)
        assertEquals(Link(ByteArray(32)).hashCode(), Link.ZERO.hashCode())
        assertEquals("00".repeat(32), Link.ZERO.toString())
        assertEquals("0a".repeat(32), Link(ByteArray(32) { 10 }).toString())
        assertEquals("ff".repeat(32), Link(ByteArray(32) { -1 }).toString())
    }

    @Test
    fun `a link keeps its own copy of the bytes`() {
        val given = ByteArray(32) { 1 }
        val link = Link(given)
        given[0] = 99
        assertEquals(Link(ByteArray(32) { 1 }), link)

        link.toByteArray()[0] = 99
        assertEquals(Link(ByteArray(32) { 1 }), link)

        Link.ZERO.toByteArray()[0] = 99
        assertEquals("00".repeat(32), Link.ZERO.toString())
    }

    @Test
    fun `a link round-trips through hex`() {
        val link = Link(ByteArray(32) { (it * 7).toByte() })

        assertEquals(link, Link.fromHex(link.toString()))
        assertEquals(link, Link.fromHex(link.toString().uppercase()))
        assertEquals(Link.ZERO, Link.fromHex("00".repeat(32)))
    }

    @Test
    fun `bad hex is refused`() {
        assertFailsWith<IllegalArgumentException> { Link.fromHex("00".repeat(31)) }
        assertFailsWith<IllegalArgumentException> { Link.fromHex("00".repeat(33)) }
        assertFailsWith<IllegalArgumentException> { Link.fromHex("0g" + "00".repeat(31)) }
        assertFailsWith<IllegalArgumentException> { Link.fromHex(" 0" + "00".repeat(31)) }
        assertFailsWith<IllegalArgumentException> { Link.fromHex("") }
    }
}
