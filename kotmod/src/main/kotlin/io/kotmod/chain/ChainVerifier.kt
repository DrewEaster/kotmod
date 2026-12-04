package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainTamperedException
import io.kotmod.DataSerializationContext
import io.kotmod.DomainEvent
import io.kotmod.StoredChainEvent
import org.slf4j.LoggerFactory
import kotlin.coroutines.cancellation.CancellationException

private val log = LoggerFactory.getLogger("io.kotmod.chain.ChainVerifier")

/**
 * The result of a successful verification.
 *
 * @property last the head of the last stored event, which the next event chains from; null when there are none.
 */
internal data class Verified(
    val last: ChainHead?,
)

/**
 * Checks an aggregate's stored chain against itself and against [anchor].
 *
 * Each attempt reads the anchor first and the database second, so a head the anchor confirmed is always in the
 * database read after it. Local failures are reported at once. Only an anchoring event past the confirmed head with
 * no matching proposal is re-read, since its proposal may have been made after the anchor was read; after
 * [maxAnchorRereads] attempts it is reported.
 *
 * @param anchors whether an event's head must be held by the anchor.
 */
internal class ChainVerifier<E : DomainEvent>(
    private val type: AggregateType,
    private val serialization: DataSerializationContext<E>,
    private val anchors: (E) -> Boolean,
    private val anchor: ChainAnchor,
    private val maxAnchorRereads: Int = 3,
) {
    init {
        require(maxAnchorRereads >= 1) { "maxAnchorRereads must be at least 1, was $maxAnchorRereads" }
    }

    /**
     * Verifies the chain of [id]. [loadDb] returns the stored events in sequence order and the hash of the stored
     * state (null when there is none).
     *
     * @throws ChainTamperedException when the chain fails a check.
     */
    suspend fun verify(
        id: AggregateId,
        loadDb: suspend () -> Pair<List<StoredChainEvent>, Link?>,
    ): Verified {
        repeat(maxAnchorRereads) {
            val view = anchor.view(type, id)
            val (events, stateHash) = loadDb()
            val last = checkLocally(id, events, stateHash)
            if (anchor === NoAnchor) return Verified(last)

            val confirmed = view.confirmed
            if (confirmed != null) {
                if (confirmed.sequence > events.size) {
                    tampered(id, TamperReason.ANCHOR_AHEAD, "confirmed head ${confirmed.sequence} is past the last event ${events.size}")
                }
                if (confirmed.sequence < 1 || events[(confirmed.sequence - 1).toInt()].link != confirmed.link) {
                    tampered(id, TamperReason.ANCHOR_LINK_MISMATCH, "the link at ${confirmed.sequence} is not the confirmed link")
                }
            }

            val anchored = lastAnchoredAfter(events, confirmed?.sequence ?: 0) ?: return Verified(last)
            val head = ChainHead(anchored.sequence, anchored.link!!)
            if (head in view.pending) {
                confirmBestEffort(id, head)
                return Verified(last)
            }
        }
        tampered(id, TamperReason.ANCHORED_EVENT_NOT_PROPOSED, "no proposal matches the last anchoring event after $maxAnchorRereads reads")
    }

    /**
     * Confirms a proposal the database already holds. The chain is verified by then, so a failure is only logged:
     * the proposal stays pending and the next reader confirms it.
     */
    private suspend fun confirmBestEffort(
        id: AggregateId,
        head: ChainHead,
    ) {
        try {
            anchor.confirm(type, id, head)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Confirming the chain head {} of {}/{} failed; the next read confirms it", head.sequence, type.value, id.value, e)
        }
    }

    /** Runs the checks that need only the database; returns the last event's head. */
    private fun checkLocally(
        id: AggregateId,
        events: List<StoredChainEvent>,
        stateHash: Link?,
    ): ChainHead? {
        events.firstOrNull { it.link == null || it.stateHash == null }?.let {
            tampered(id, TamperReason.UNCHAINED_EVENT, "event ${it.sequence} has no link or no state hash")
        }
        events.forEachIndexed { i, e ->
            if (e.sequence != i + 1L) tampered(id, TamperReason.SEQUENCE_GAP, "expected event ${i + 1}, found ${e.sequence}")
        }
        var previous = Link.ZERO
        for (e in events) {
            val expected = ChainLinks.link(previous, type, id, e.sequence, e.eventId, e.serialized, e.timestampMicros, e.stateHash!!)
            if (expected != e.link) tampered(id, TamperReason.LINK_MISMATCH, "the link of event ${e.sequence} does not match its content")
            previous = expected
        }
        val last = events.lastOrNull()
        if (last == null) {
            if (stateHash != null) tampered(id, TamperReason.STATE_WITHOUT_EVENTS, "state is stored but there are no events")
            return null
        }
        if (stateHash != last.stateHash) tampered(id, TamperReason.STATE_MISMATCH, "the stored state does not match event ${last.sequence}")
        return ChainHead(last.sequence, last.link!!)
    }

    /** The last event after [after] whose deserialized form anchors, reading only those events. */
    private fun lastAnchoredAfter(
        events: List<StoredChainEvent>,
        after: Long,
    ): StoredChainEvent? = events.asReversed().asSequence().takeWhile { it.sequence > after }.firstOrNull { anchors(serialization.deserialize(it.serialized)) }

    private fun tampered(
        id: AggregateId,
        reason: TamperReason,
        detail: String,
    ): Nothing {
        log.error("Chain of {}/{} failed verification: {} ({})", type.value, id.value, reason, detail)
        throw ChainTamperedException(type, id, reason, detail)
    }
}
