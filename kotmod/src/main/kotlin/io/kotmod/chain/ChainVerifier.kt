package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainHeadMovedException
import io.kotmod.ChainTamperedException
import io.kotmod.CommandId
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
 * database read after it. Local failures are reported at once. With an anchor, the local checks include that every
 * state change is held by an anchored event ([TamperReason.UNANCHORED_STATE_CHANGE]). Only an anchoring event past the confirmed head with
 * no matching proposal is read again, since its proposal may have been made after the anchor was read. It is
 * reported only when [maxAnchorRereads] attempts in a row find the same unmatched head (sequence and link): while
 * that head changes from one attempt to the next, other writers are making progress, so the count starts again.
 * If the head is still moving after [maxReads] attempts in all, the reader gives up with [ChainHeadMovedException],
 * a conflict that `handle` retries, never a tamper alarm.
 *
 * @param anchors whether an event's head must be held by the anchor.
 * @param maxAnchorRereads how many attempts in a row must find the same unmatched head before it is reported.
 * @param maxReads the most attempts in all, however the head moves; at least [maxAnchorRereads].
 */
internal class ChainVerifier<E : DomainEvent>(
    private val type: AggregateType,
    private val serialization: DataSerializationContext<E>,
    private val anchors: (E) -> Boolean,
    private val anchor: ChainAnchor,
    private val maxAnchorRereads: Int = 3,
    private val maxReads: Int = 10,
) {
    init {
        require(maxAnchorRereads >= 1) { "maxAnchorRereads must be at least 1, was $maxAnchorRereads" }
        require(maxReads >= maxAnchorRereads) { "maxReads must be at least maxAnchorRereads ($maxAnchorRereads), was $maxReads" }
    }

    /**
     * Verifies the chain of [id]. [loadDb] returns the stored events in sequence order and the hash of the stored
     * state (null when there is none).
     *
     * @throws ChainTamperedException when the chain fails a check.
     * @throws ChainHeadMovedException when the chain's head is still moving after [maxReads] attempts.
     */
    suspend fun verify(
        id: AggregateId,
        loadDb: suspend () -> Pair<List<StoredChainEvent>, Link?>,
    ): Verified {
        var unmatched: ChainHead? = null
        var sameUnmatched = 0
        repeat(maxReads) {
            // The anchor first, the database second: a head confirmed in this view is in the database read after it.
            val view = anchor.view(type, id)
            val (events, stateHash) = loadDb()
            val last = checkLocally(id, events, stateHash)
            if (anchor === NoAnchor) return Verified(last)
            val lastAnchored = lastAnchored(events)
            checkAnchoredState(id, events, lastAnchored)

            val confirmed = view.confirmed
            if (confirmed != null) {
                if (confirmed.sequence > events.size) {
                    tampered(id, TamperReason.ANCHOR_AHEAD, "confirmed head ${confirmed.sequence} is past the last event ${events.size}")
                }
                if (confirmed.sequence < 1 || events[(confirmed.sequence - 1).toInt()].link != confirmed.link) {
                    tampered(id, TamperReason.ANCHOR_LINK_MISMATCH, "the link at ${confirmed.sequence} is not the confirmed link")
                }
            }

            val anchored = lastAnchored?.takeIf { it.sequence > (confirmed?.sequence ?: 0) } ?: return Verified(last)
            val head = ChainHead(anchored.sequence, anchored.link!!)
            if (head in view.pending) {
                confirmBestEffort(id, head)
                return Verified(last)
            }
            // Its proposal may have come after this view. A different head than last time means another writer
            // moved the chain on, so only the same head seen again counts toward the verdict.
            sameUnmatched = if (head == unmatched) sameUnmatched + 1 else 1
            unmatched = head
            if (sameUnmatched >= maxAnchorRereads) {
                tampered(id, TamperReason.ANCHORED_EVENT_NOT_PROPOSED, "no proposal matches anchoring event ${head.sequence} after $maxAnchorRereads reads")
            }
        }
        throw ChainHeadMovedException(type, id, unmatched!!.sequence)
    }

    /**
     * Checks the command history of [commandId] against [events], a chain [verify] has verified and read in the same
     * snapshot as [accepted]: a command recorded as accepted raised at least one event in the chain, and a command
     * that isn't recorded raised none. A recorded rejection is not checked; the chain holds nothing of it.
     *
     * @param accepted whether the command is recorded as accepted; `false` when nothing is recorded for it.
     * @throws ChainTamperedException with [TamperReason.COMMAND_HISTORY_MISMATCH] when they disagree.
     */
    fun checkCommandHistory(
        id: AggregateId,
        events: List<StoredChainEvent>,
        commandId: CommandId,
        accepted: Boolean,
    ) {
        val raised = events.any { it.causationId == commandId }
        if (accepted && !raised) {
            tampered(id, TamperReason.COMMAND_HISTORY_MISMATCH, "command ${commandId.value} is recorded as accepted but raised no event in the chain")
        }
        if (!accepted && raised) {
            tampered(id, TamperReason.COMMAND_HISTORY_MISMATCH, "command ${commandId.value} raised events in the chain but is not recorded")
        }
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
            val expected = ChainLinks.link(previous, type, id, e.sequence, e.eventId, e.causationId, e.correlationId, e.serialized, e.timestampMicros, e.stateHash!!)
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

    /** The last event whose deserialized form anchors, reading only the events from the end back to it. */
    private fun lastAnchored(events: List<StoredChainEvent>): StoredChainEvent? =
        events.asReversed().firstOrNull { anchors(serialization.deserialize(it.serialized)) }

    /**
     * With an anchor, every state change is held by an anchored event: each event after [lastAnchored] carries its
     * state hash (a command's events share the command's state hash, and a command that changes the state raises an
     * anchored event), and there is an anchored event as soon as there are events. Otherwise someone could edit the
     * state and relink the unanchored events after the anchor's reach.
     */
    private fun checkAnchoredState(
        id: AggregateId,
        events: List<StoredChainEvent>,
        lastAnchored: StoredChainEvent?,
    ) {
        if (events.isEmpty()) return
        if (lastAnchored == null) tampered(id, TamperReason.UNANCHORED_STATE_CHANGE, "there are events but none is anchored")
        events.firstOrNull { it.sequence > lastAnchored.sequence && it.stateHash != lastAnchored.stateHash }?.let {
            tampered(id, TamperReason.UNANCHORED_STATE_CHANGE, "event ${it.sequence} changes the state after the last anchored event ${lastAnchored.sequence}")
        }
    }

    private fun tampered(
        id: AggregateId,
        reason: TamperReason,
        detail: String,
    ): Nothing {
        log.error("Chain of {}/{} failed verification: {} ({})", type.value, id.value, reason, detail)
        throw ChainTamperedException(type, id, reason, detail)
    }
}
