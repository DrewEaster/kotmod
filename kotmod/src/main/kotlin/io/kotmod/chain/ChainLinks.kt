package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.CommandId
import io.kotmod.CorrelationId
import io.kotmod.EventId
import io.kotmod.SerializedEvent
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.HexFormat

/**
 * One 32-byte SHA-256 value in a hash chain: a link, or a state fingerprint. Compares and hashes by content.
 * Immutable: it keeps its own copy of the bytes it is given and hands out copies.
 */
class Link(
    bytes: ByteArray,
) {
    private val content: ByteArray = bytes.copyOf()

    init {
        require(content.size == SIZE) { "A Link must be exactly $SIZE bytes, was ${content.size}" }
    }

    /** A copy of the link's 32 bytes. */
    fun toByteArray(): ByteArray = content.copyOf()

    /** Feeds the link's bytes to [digest] without copying them. */
    internal fun updateDigest(digest: MessageDigest) = digest.update(content)

    override fun equals(other: Any?): Boolean = other is Link && content.contentEquals(other.content)

    override fun hashCode(): Int = content.contentHashCode()

    /** The link as lowercase hex. */
    override fun toString(): String = HEX.formatHex(content)

    companion object {
        private const val SIZE = 32
        private val HEX = HexFormat.of()

        /** The previous link of an aggregate's first event: 32 zero bytes. */
        val ZERO: Link = Link(ByteArray(SIZE))

        /**
         * Reads a link from [hex], 64 hex digits in lowercase or uppercase.
         *
         * @throws IllegalArgumentException if [hex] is not 64 hex digits.
         */
        fun fromHex(hex: String): Link {
            require(hex.length == SIZE * 2) { "A Link must be ${SIZE * 2} hex digits, was ${hex.length} characters" }
            return Link(HEX.parseHex(hex))
        }
    }
}

/**
 * The encoding of chain links and the state fingerprint.
 *
 * ```
 * link = SHA-256(utf8("kotmod-chain-v1") ‖ previous(32) ‖ lp(type) ‖ lp(id) ‖ u64be(sequence) ‖ lp(eventId)
 *   ‖ lp(causationId) ‖ correlation
 *   ‖ lp(serialized.type) ‖ u32be(serialized.version) ‖ lp(serialized.payload) ‖ i64be(timestampMicros) ‖ stateHash(32))
 * correlation = u8(0) when there is no correlation id, else u8(1) ‖ lp(correlationId)
 * lp(s) = u32be(utf8(s).size) ‖ utf8(s)
 * ```
 *
 * The causation id is the id of the command that raised the event, so the chain also commits to which commands
 * were accepted.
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
        causationId: CommandId,
        correlationId: CorrelationId?,
        serialized: SerializedEvent,
        timestampMicros: Long,
        stateHash: Link,
    ): Link {
        val digest = MessageDigest.getInstance("SHA-256")
        digest.update(DOMAIN.toByteArray(Charsets.UTF_8))
        previous.updateDigest(digest)
        digest.lengthPrefixed(type.value)
        digest.lengthPrefixed(id.value)
        digest.update(ByteBuffer.allocate(8).putLong(sequence).array())
        digest.lengthPrefixed(eventId.value)
        digest.lengthPrefixed(causationId.value)
        if (correlationId == null) {
            digest.update(0.toByte())
        } else {
            digest.update(1.toByte())
            digest.lengthPrefixed(correlationId.value)
        }
        digest.lengthPrefixed(serialized.type)
        digest.update(ByteBuffer.allocate(4).putInt(serialized.version).array())
        digest.lengthPrefixed(serialized.payload)
        digest.update(ByteBuffer.allocate(8).putLong(timestampMicros).array())
        stateHash.updateDigest(digest)
        return Link(digest.digest())
    }

    /**
     * The fingerprint of [state]: SHA-256 of its canonical JSON, in UTF-8. The state is encoded to a JSON element
     * with kotlinx's default [Json], then written with every object's keys sorted (at every level, by UTF-16 code
     * unit, as [String.compareTo] orders them), arrays in order, primitives exactly as kotlinx writes them, and no
     * whitespace. The order of the state class's properties therefore doesn't matter.
     */
    fun <S> stateHash(
        serializer: KSerializer<S>,
        state: S,
    ): Link {
        val canonical = Json.encodeToString(JsonElement.serializer(), sortKeys(Json.encodeToJsonElement(serializer, state)))
        return Link(MessageDigest.getInstance("SHA-256").digest(canonical.toByteArray(Charsets.UTF_8)))
    }

    /** [element] with every object's keys in [String.compareTo] order, at every level. */
    private fun sortKeys(element: JsonElement): JsonElement =
        when (element) {
            is JsonObject -> JsonObject(element.entries.associateTo(sortedMapOf()) { (key, value) -> key to sortKeys(value) })
            is JsonArray -> JsonArray(element.map(::sortKeys))
            is JsonPrimitive -> element
        }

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
