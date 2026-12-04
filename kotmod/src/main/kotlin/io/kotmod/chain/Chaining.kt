package io.kotmod.chain

import io.kotmod.DomainEvent
import kotlinx.serialization.KSerializer

/**
 * Turns on the hash chain for an [io.kotmod.AggregateManager]: every event it writes carries a link to the one
 * before and a fingerprint of the state after it, and every read verifies the chain before deciding.
 *
 * @param stateSerializer serializes the aggregate's state for its fingerprint. The state must read back from the
 *   [io.kotmod.Repository] exactly as it was saved, or the write fails.
 * @param anchor keeps chain heads outside the database; [NoAnchor] checks chains only against themselves.
 * @param anchors whether an event's head is proposed to and confirmed by [anchor]. With an anchor other than
 *   [NoAnchor], every accepted command that changes the state (creating the aggregate included) must raise at least
 *   one event this accepts, so an unanchored event can only follow an anchored one of the same command, or belong to
 *   a command that leaves the state as it was.
 */
class Chaining<S : Any, E : DomainEvent>(
    val stateSerializer: KSerializer<S>,
    val anchor: ChainAnchor = NoAnchor,
    val anchors: (E) -> Boolean = { true },
)
