package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.EventId
import io.kotmod.SerializedEvent
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import java.nio.ByteBuffer
import java.security.MessageDigest

/** One 32-byte SHA-256 value in a hash chain: a link, or a state fingerprint. Compares and hashes by content. */
class Link(
    val bytes: ByteArray,
) {
    init {
        require(bytes.size == SIZE) { "A Link must be exactly $SIZE bytes, was ${bytes.size}" }
    }

    override fun equals(other: Any?): Boolean = other is Link && bytes.contentEquals(other.bytes)

    override fun hashCode(): Int = bytes.contentHashCode()

    /** The link as lowercase hex. */
    override fun toString(): String = bytes.joinToString("") { "%02x".format(it) }

    companion object {
        private const val SIZE = 32

        /** The previous link of an aggregate's first event: 32 zero bytes. */
        val ZERO: Link = Link(ByteArray(SIZE))
    }
}

/**
 * The encoding of chain links and the state fingerprint.
 *
 * ```
 * link = SHA-256(utf8("kotmod-chain-v1") ‖ previous(32) ‖ lp(type) ‖ lp(id) ‖ u64be(sequence) ‖ lp(eventId)
 *   ‖ lp(serialized.type) ‖ u32be(serialized.version) ‖ lp(serialized.payload) ‖ i64be(timestampMicros) ‖ stateHash(32))
 * lp(s) = u32be(utf8(s).size) ‖ utf8(s)
 * ```
 */
object ChainLinks {
    private const val DOMAIN = "kotmod-chain-v1"

    /** Computes the link that follows [previous] for one event, committing to everything that identifies it. */
    fun link(
        previous: Link,
        type: AggregateType,
        id: AggregateId,
        sequence: Long,
        eventId: EventId,
        serialized: SerializedEvent,
        timestampMicros: Long,
        stateHash: Link,
    ): Link {
        val digest = MessageDigest.getInstance("SHA-256")
        digest.update(DOMAIN.toByteArray(Charsets.UTF_8))
        digest.update(previous.bytes)
        digest.lengthPrefixed(type.value)
        digest.lengthPrefixed(id.value)
        digest.update(ByteBuffer.allocate(8).putLong(sequence).array())
        digest.lengthPrefixed(eventId.value)
        digest.lengthPrefixed(serialized.type)
        digest.update(ByteBuffer.allocate(4).putInt(serialized.version).array())
        digest.lengthPrefixed(serialized.payload)
        digest.update(ByteBuffer.allocate(8).putLong(timestampMicros).array())
        digest.update(stateHash.bytes)
        return Link(digest.digest())
    }

    /** The fingerprint of [state]: SHA-256 of its JSON under kotlinx's default [Json]. */
    fun <S> stateHash(
        serializer: KSerializer<S>,
        state: S,
    ): Link = Link(MessageDigest.getInstance("SHA-256").digest(Json.encodeToString(serializer, state).toByteArray(Charsets.UTF_8)))

    private fun MessageDigest.lengthPrefixed(s: String) {
        val bytes = s.toByteArray(Charsets.UTF_8)
        update(ByteBuffer.allocate(4).putInt(bytes.size).array())
        update(bytes)
    }
}

/**
 * Epoch microseconds of the instant [epochSecond] + [nano] nanoseconds, exact (overflow throws). The one conversion
 * used both when a chained event's link is computed and when its stored timestamp is read back, so the two always
 * agree; Postgres stores timestamps at microsecond precision.
 */
internal fun epochMicros(
    epochSecond: Long,
    nano: Int,
): Long = Math.addExact(Math.multiplyExact(epochSecond, 1_000_000L), (nano / 1_000).toLong())
