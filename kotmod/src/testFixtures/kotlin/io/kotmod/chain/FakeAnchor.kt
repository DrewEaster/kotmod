package io.kotmod.chain

import io.kotmod.AggregateId
import io.kotmod.AggregateType
import io.kotmod.ChainHeadMovedException

/**
 * An in-memory [ChainAnchor] that follows an anchor's rules: [propose] only past the confirmed head (else
 * [ChainHeadMovedException]); several proposals for one sequence can be pending at once; [confirm] makes only a
 * pending proposal the confirmed head, moves it forward only, and drops every pending proposal at or before the
 * confirmed sequence; [withdraw] removes only that exact pending proposal, and keeps a record of it.
 *
 * It records every call in [calls], every accepted proposal in [proposed] and every withdrawn one in [withdrawn],
 * runs [onCall] at the start of every call, can be told to fail [propose], [confirm] or [withdraw], and can hide a
 * pending proposal from the next few [view] results.
 *
 * It is safe to call from several threads at once: its state is read and changed only while holding its lock, and
 * [onCall] runs outside the lock so a hook may suspend.
 */
class FakeAnchor : ChainAnchor {
    /** One call made to the anchor; [head] is null for `view`. */
    data class Call(
        val name: String,
        val type: AggregateType,
        val id: AggregateId,
        val head: ChainHead?,
    )

    private data class Key(
        val type: AggregateType,
        val id: AggregateId,
    )

    private val confirmedHeads = mutableMapOf<Key, ChainHead>()
    private val pendingHeads = mutableMapOf<Key, MutableList<ChainHead>>()
    private val proposedHeads = mutableMapOf<Key, MutableList<ChainHead>>()
    private val withdrawnHeads = mutableMapOf<Key, MutableList<ChainHead>>()
    private val hidden = mutableMapOf<ChainHead, Int>()
    private val recorded = mutableListOf<Call>()

    /** Run at the start of every call, before anything else; receives the call's name. */
    @Volatile
    var onCall: suspend (name: String) -> Unit = {}

    /** When set, [propose] throws it instead of recording the proposal. */
    @Volatile
    var failPropose: Throwable? = null

    /** When set, [propose] stores the proposal and then throws it, as if the answer were lost. */
    @Volatile
    var failProposeAfterStoring: Throwable? = null

    /** When set, [confirm] throws it instead of confirming. */
    @Volatile
    var failConfirm: Throwable? = null

    /** When set, [withdraw] throws it instead of withdrawing. */
    @Volatile
    var failWithdraw: Throwable? = null

    /** Every call made so far, in order. */
    val calls: List<Call> get() = synchronized(this) { recorded.toList() }

    /** The confirmed head of [type]/[id], if any. */
    fun confirmed(
        type: AggregateType,
        id: AggregateId,
    ): ChainHead? = synchronized(this) { confirmedHeads[Key(type, id)] }

    /** The pending proposals of [type]/[id], in the order they were made. */
    fun pending(
        type: AggregateType,
        id: AggregateId,
    ): List<ChainHead> = synchronized(this) { pendingHeads[Key(type, id)].orEmpty().toList() }

    /** Every proposal of [type]/[id] the anchor accepted, in the order they were made. */
    fun proposed(
        type: AggregateType,
        id: AggregateId,
    ): List<ChainHead> = synchronized(this) { proposedHeads[Key(type, id)].orEmpty().toList() }

    /** The proposals of [type]/[id] that were withdrawn while pending, in the order they were withdrawn. */
    fun withdrawn(
        type: AggregateType,
        id: AggregateId,
    ): List<ChainHead> = synchronized(this) { withdrawnHeads[Key(type, id)].orEmpty().toList() }

    /** Sets the confirmed head directly, without the rules (to set up a test). */
    fun setConfirmed(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead?,
    ) = synchronized(this) {
        if (head == null) confirmedHeads.remove(Key(type, id)) else confirmedHeads[Key(type, id)] = head
    }

    /** Leaves [head] out of the pending list of the next [times] [view] results, as if it were proposed just after. */
    fun hideFromNextViews(
        head: ChainHead,
        times: Int,
    ) = synchronized(this) { hidden[head] = times }

    override suspend fun view(
        type: AggregateType,
        id: AggregateId,
    ): AnchorView {
        onCall("view")
        return synchronized(this) {
            recorded += Call("view", type, id, null)
            val pending =
                pendingHeads[Key(type, id)].orEmpty().filter { head ->
                    val left = hidden[head] ?: 0
                    if (left > 0) hidden[head] = left - 1
                    left == 0
                }
            AnchorView(confirmedHeads[Key(type, id)], pending)
        }
    }

    override suspend fun propose(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) {
        onCall("propose")
        synchronized(this) {
            recorded += Call("propose", type, id, head)
            failPropose?.let { throw it }
            val confirmed = confirmedHeads[Key(type, id)]
            if (confirmed != null && head.sequence <= confirmed.sequence) throw ChainHeadMovedException(type, id, head.sequence)
            pendingHeads.getOrPut(Key(type, id)) { mutableListOf() } += head
            proposedHeads.getOrPut(Key(type, id)) { mutableListOf() } += head
            failProposeAfterStoring?.let { throw it }
        }
    }

    override suspend fun confirm(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) {
        onCall("confirm")
        synchronized(this) {
            recorded += Call("confirm", type, id, head)
            failConfirm?.let { throw it }
            val current = confirmedHeads[Key(type, id)]
            val pending = pendingHeads[Key(type, id)].orEmpty()
            if (current == null || head.sequence > current.sequence) {
                // Only a proposed head is ever confirmed; anything else is ignored, and the proposals are kept.
                if (head !in pending) return
                confirmedHeads[Key(type, id)] = head
            }
            pendingHeads[Key(type, id)]?.removeAll { it.sequence <= head.sequence }
        }
    }

    override suspend fun withdraw(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) {
        onCall("withdraw")
        synchronized(this) {
            recorded += Call("withdraw", type, id, head)
            failWithdraw?.let { throw it }
            // Only that exact pending proposal is removed; an unknown, withdrawn or confirmed head is left as it is.
            if (pendingHeads[Key(type, id)]?.remove(head) == true) withdrawnHeads.getOrPut(Key(type, id)) { mutableListOf() } += head
        }
    }
}
