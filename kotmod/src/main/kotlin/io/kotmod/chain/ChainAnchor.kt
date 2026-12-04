package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType

/** One point in an aggregate's chain: the event at [sequence] and its [link]. */
data class ChainHead(
    val sequence: Long,
    val link: Link,
)

/**
 * What a [ChainAnchor] holds for one aggregate.
 *
 * @property confirmed the latest head the anchor has confirmed, or null if none.
 * @property pending heads proposed past [confirmed] but not yet confirmed. Several can share a sequence: a writer
 *   that lost a race leaves its proposal behind.
 */
data class AnchorView(
    val confirmed: ChainHead?,
    val pending: List<ChainHead>,
)

/**
 * A record of chain heads kept outside the database, so that a chain rewritten consistently inside the database
 * is still caught. A writer proposes the head of an anchoring event before it commits, and confirms it after, or
 * withdraws it when the write definitely did not commit; a reader confirms a pending proposal it finds in the database.
 *
 * kotmod calls these functions outside any database transaction. An implementation that blocks moves its own
 * work off the caller's thread (for example with `withContext(Dispatchers.IO)`).
 *
 * An implementation must meet these requirements; the chain's guarantees rest on them:
 * 1. A [view] that starts after a [propose] has returned includes that proposal, or a confirmed head at or past
 *    it. It reads from a source that isn't behind (not, for example, a lagging replica).
 * 2. [propose] returns only once the proposal is durably stored. It throws [io.kotmod.ChainHeadMovedException]
 *    only when the confirmed head is at or past the proposal's sequence; any other failure is another exception
 *    (the command fails and nothing is written).
 * 3. Pending proposals are never evicted or replaced, except by a [confirm] at or past their sequence or by a
 *    [withdraw] of that exact head. If the implementation bounds them and the bound is reached, it refuses the new
 *    proposal with an exception.
 * 4. [confirm] is monotonic and idempotent, and only makes a proposed (pending) head the confirmed one. At or before
 *    the confirmed head it is a no-op, apart from dropping the pending proposals at or before it.
 * 5. [view] runs on every chained load, [confirm] may run on a load (to heal a lost confirm) and [withdraw] runs
 *    when a write fails, so all three are bounded in time.
 * 6. [withdraw] never removes or changes a confirmed head.
 *
 * Migration hazards: plugging an anchor into aggregates that already have anchored events, or widening
 * [Chaining.anchors], makes those aggregates fail with [TamperReason.ANCHORED_EVENT_NOT_PROPOSED] unless the anchor
 * is seeded with their heads first; an aggregate whose stored history changed state with no anchored event after
 * it fails with [TamperReason.UNANCHORED_STATE_CHANGE] whatever the anchor holds. And an instance that can't
 * deserialize a newer event type can't verify an aggregate that holds one (a rolling deploy that adds an event type).
 */
interface ChainAnchor {
    /** Returns the confirmed head and the pending proposals for [type]/[id]. */
    suspend fun view(
        type: AggregateType,
        id: AggregateId,
    ): AnchorView

    /**
     * Records [head] as pending for [type]/[id], durably, before it returns; it never replaces another pending
     * proposal.
     *
     * Implementations throw [io.kotmod.ChainHeadMovedException] when, and only when, the anchor already holds a
     * confirmed head at or past `head.sequence`.
     */
    suspend fun propose(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    )

    /**
     * Makes [head] the confirmed head of [type]/[id] and drops every pending proposal at or before its sequence.
     *
     * Confirming is monotonic and idempotent: confirming at or before the current confirmed sequence leaves the
     * confirmed head unchanged (implementations must never move it backwards), but still drops the pending
     * proposals at or before `head.sequence`. A late confirm, from a writer or a reader that lost a race, is
     * therefore harmless. Only a proposed (pending) head is ever made the confirmed one.
     */
    suspend fun confirm(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    )

    /**
     * Removes [head] from the pending proposals of [type]/[id]. kotmod calls it only for a proposal whose write it
     * knows did not commit, including one whose [propose] threw (it may have been stored); a write whose outcome is
     * unknown (the commit itself failed) leaves its proposal pending.
     *
     * A no-op when [head] isn't pending: unknown, already withdrawn, or at or before the confirmed head. It is
     * idempotent and never touches the confirmed head.
     *
     * Implementations should keep a record of withdrawn proposals rather than forget them. Then a pending proposal
     * that is never confirmed, never withdrawn, and has no event in the database is unexplained (a crash between
     * propose and the end of the commit, or an anchored event deleted from the database before its confirm), and
     * the anchor's owner can alert on it.
     */
    suspend fun withdraw(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    )
}

/**
 * No anchor: chains are checked only against themselves. A chain rewritten consistently inside the database is
 * not caught. [view] holds nothing; [propose], [confirm] and [withdraw] do nothing.
 */
object NoAnchor : ChainAnchor {
    override suspend fun view(
        type: AggregateType,
        id: AggregateId,
    ): AnchorView = AnchorView(null, emptyList())

    override suspend fun propose(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) = Unit

    override suspend fun confirm(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) = Unit

    override suspend fun withdraw(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) = Unit
}

/** Why a chain failed verification. See [io.kotmod.ChainTamperedException]. */
enum class TamperReason {
    /** A stored event has no link or no state hash. */
    UNCHAINED_EVENT,

    /** A stored link differs from the one recomputed from the stored event. */
    LINK_MISMATCH,

    /** The stored sequences are not 1, 2, … with no gap. */
    SEQUENCE_GAP,

    /** The stored state's hash differs from the state hash of the last event. */
    STATE_MISMATCH,

    /** State is stored for an aggregate with no events. */
    STATE_WITHOUT_EVENTS,

    /** The anchor's confirmed head is past the last stored event. */
    ANCHOR_AHEAD,

    /** The stored link at the anchor's confirmed sequence differs from the confirmed link. */
    ANCHOR_LINK_MISMATCH,

    /** The last anchoring event is past the confirmed head, and the anchor holds no matching proposal for it. */
    ANCHORED_EVENT_NOT_PROPOSED,

    /**
     * With an anchor, an event after the last anchored event carries a different state hash from it, or there are
     * events and none of them is anchored: the state changed with nothing proposed to the anchor.
     */
    UNANCHORED_STATE_CHANGE,

    /**
     * The command history disagrees with the chain: a command recorded as accepted has no event in the chain, or
     * a command with events in the chain is not recorded.
     */
    COMMAND_HISTORY_MISMATCH,
}
