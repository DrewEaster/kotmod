package io.kotmod

import io.kotmod.chain.ChainHead
import io.kotmod.chain.ChainLinks
import io.kotmod.chain.ChainVerifier
import io.kotmod.chain.Chaining
import io.kotmod.chain.Link
import io.kotmod.chain.NoAnchor
import io.kotmod.chain.Verified
import io.kotmod.chain.epochMicros
import io.kotmod.jdbc.KotmodTransaction
import io.kotmod.jdbc.databaseWork
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.time.temporal.ChronoUnit
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.toKotlinInstant

private val log = LoggerFactory.getLogger(AggregateManager::class.java)

/**
 * Runs commands against aggregates of one [AggregateType] whose state is stored by a [Repository].
 *
 * [handle] is the only way to change an aggregate. Each command runs in three phases:
 * 1. **Read:** if the command id has already been handled, return the recorded answer (the current state if
 *    it was accepted, the same rejection if it was rejected). Otherwise load the aggregate's version and state.
 * 2. **Decide:** the aggregate's current state decides the command with [AggregateState.handle], or [initial] does
 *    when the aggregate doesn't exist yet. It accepts the command (new state and events) or rejects it with one of
 *    the aggregate's rejection types. No database work happens in this phase.
 * 3. **Write:** in one transaction, either advance the aggregate's version (optimistic concurrency), save the
 *    new state, append the events and record the command as accepted; or record the rejection.
 *
 * If the write loses a race with another writer, [handle] starts again from the read, up to
 * [maxConflictRetries] times, except inside an outer transaction, where the conflict propagates.
 *
 * With [chaining], the aggregate's events form a hash chain:
 * - **Read** also loads the stored chain and verifies it, against itself and against the [Chaining.anchor], before
 *   deciding or returning a recorded answer ([ChainTamperedException] if it fails). The version, events, state and
 *   the command id's record are read as one snapshot: if the version moves while they're read, they're read again.
 *   A command recorded as accepted must have raised an event in the chain, and one with events in the chain must be
 *   recorded ([io.kotmod.chain.TamperReason.COMMAND_HISTORY_MISMATCH]).
 * - **Decide** must raise at least one event for every accepted command. With an anchor other than
 *   [io.kotmod.chain.NoAnchor], an accepted command whose new state's fingerprint differs from the current one (or
 *   that creates the aggregate) must raise at least one event that [Chaining.anchors] ([IllegalStateException]
 *   otherwise, before anything is proposed or written).
 * - **Write** links each new event to the one before and to the new state's fingerprint. Before the transaction, the
 *   head of the last new event that [Chaining.anchors] is proposed to the anchor; inside it, the saved state must
 *   read back with the same fingerprint ([StateDoesNotRoundTripException]); after it, the head is confirmed. If the
 *   propose fails, or the transaction fails before its commit is issued, the head is withdrawn instead; if the commit
 *   itself fails, the head stays pending, since the write may have committed.
 *
 * A chained manager never runs inside an outer transaction, so the anchor is never called with a transaction open.
 * [verifiedState] reads a chained aggregate's state, verified, for reads that decide something.
 *
 * Each of the [projections] is called in the write transaction, after the events are appended and before the command
 * is recorded; if one throws, the command is rolled back and the exception propagates, unretried.
 *
 * Events appended here are later picked up by [io.kotmod.reaction.EventReactor] and
 * [io.kotmod.contract.PublicEventContract].
 *
 * @param S the aggregate's state type.
 * @param C the aggregate's command type.
 * @param E the aggregate's domain event type.
 * @param R the aggregate's rejection type.
 * @param initial decides commands for an aggregate that doesn't exist yet.
 * @param kind names the aggregate type and how its commands, events and rejections are serialized.
 * @param projections write query rows from each accepted command's new events, in the write transaction, in list
 *   order (see [InlineProjection]); none by default.
 * @param chaining turns on the hash chain; `null` (the default) stores events without links.
 */
class AggregateManager<S : AggregateState<S, C, E, R>, C : Any, E : DomainEvent, R : Any>(
    internal val kind: AggregateKind<C, E, R>,
    private val repository: Repository<S>,
    private val backend: DomainPersistenceBackend<E>,
    private val initial: InitialState<S, C, E, R>,
    private val maxConflictRetries: Int = 5,
    private val projections: List<InlineProjection<E>> = emptyList(),
    private val chaining: Chaining<S, E>? = null,
) {
    private val aggregateType: AggregateType get() = kind.type

    private val verifier: ChainVerifier<E>? =
        chaining?.let { ChainVerifier(kind.type, kind.eventSerialization, it.anchors, it.anchor) }

    init {
        require(maxConflictRetries >= 0) { "maxConflictRetries must not be negative" }
    }

    /**
     * Handles [command] for aggregate [id] and returns whether it was accepted (with the new state) or rejected
     * (with the rejection).
     *
     * If [commandId] has already been handled for [id], the recorded answer is returned without deciding again:
     * the current state if it was accepted, or the same rejection if it was rejected. A random command id is
     * used when none is given, which makes the call non-idempotent. [correlationId] is stored with every event.
     *
     * @throws OptimisticConcurrencyException (or the last conflict exception, such as
     *   [AggregateAlreadyExistsException] or [CommandAlreadyRecordedException]) when the write keeps losing races
     *   and the retries run out, or immediately when called inside an outer transaction.
     * @throws AggregateNotFoundException if a recorded accepted answer refers to an aggregate whose state is gone.
     * @throws RejectionDeserializationException if the recorded rejection can't be read back.
     * @throws ChainTamperedException on a chained manager, if the aggregate's chain fails verification.
     * @throws StateDoesNotRoundTripException on a chained manager, if the saved state reads back differently.
     * @throws IllegalStateException on a chained manager, inside an outer transaction, when an accepted command
     *   raises no events, or, with an anchor, when an accepted command changes the state and raises no anchored
     *   event.
     */
    suspend fun handle(
        id: AggregateId,
        command: C,
        commandId: CommandId? = null,
        correlationId: CorrelationId? = null,
    ): CommandResult<S, R> {
        val resolvedCommandId = commandId ?: CommandId(randomId())
        if (chaining != null) check(!inOuterTransaction()) { OUTER_TRANSACTION }
        val retries = if (inOuterTransaction()) 0 else maxConflictRetries
        var attempt = 0
        while (true) {
            try {
                if (chaining != null) return handleChainedOnce(chaining, id, command, resolvedCommandId, correlationId)
                return handleOnce(id, command, resolvedCommandId, correlationId)
            } catch (e: DecisionFailed) {
                // Not this handle's own write conflict (it may come from a nested handle): never retried.
                throw e.original
            } catch (e: DddException) {
                if (!e.isConflict() || attempt >= retries) throw e
                attempt++
            }
        }
    }

    private suspend fun inOuterTransaction(): Boolean =
        currentCoroutineContext()[KotmodTransaction] != null || backend.isInTransaction()

    /** Carries an exception out of the decide phase past the conflict retry in [handle]. */
    private class DecisionFailed(
        val original: DddException,
    ) : RuntimeException(original)

    private fun DddException.isConflict(): Boolean =
        this is OptimisticConcurrencyException ||
            this is AggregateAlreadyExistsException ||
            this is CommandAlreadyRecordedException ||
            this is ChainHeadMovedException

    private suspend fun handleOnce(
        id: AggregateId,
        command: C,
        commandId: CommandId,
        correlationId: CorrelationId?,
    ): CommandResult<S, R> {
        // Phase 1: Read — the recorded answer, or the current version and state
        val read =
            databaseWork(backend::isInTransaction) {
                when (val handled = backend.findHandledCommand(aggregateType, id, commandId)) {
                    HandledCommand.Accepted -> Read.Answered<S, R>(CommandResult.Accepted(requireState(id)))
                    is HandledCommand.Rejected -> Read.Answered<S, R>(CommandResult.Rejected(decodeRejection(id, commandId, handled)))
                    null -> {
                        val meta = backend.loadMeta(aggregateType, id)
                        Read.Undecided<S, R>(meta, if (meta == null) null else requireState(id))
                    }
                }
            }
        val undecided =
            when (read) {
                is Read.Answered -> return read.result
                is Read.Undecided -> read
            }

        // Phase 2: Decide — pure, no database work
        val outcome =
            try {
                val state = undecided.state
                if (state != null) state.handle(command) else initial.handle(command)
            } catch (e: DddException) {
                throw DecisionFailed(e)
            }

        // Phase 3: Write — tight transaction
        databaseWork(backend::isInTransaction) {
            backend.inTransaction {
                when (outcome) {
                    is Outcome.Accept -> {
                        val lastSequence =
                            backend.saveMeta(aggregateType, id, expectedVersion = undecided.meta?.version, eventCount = outcome.events.size)
                        repository.save(id, outcome.state)
                        if (outcome.events.isNotEmpty()) {
                            val pending =
                                wrapPending(
                                    id = id,
                                    causationId = commandId,
                                    correlationId = correlationId,
                                    events = outcome.events,
                                    firstSequence = lastSequence - outcome.events.size + 1,
                                )
                            backend.appendEvents(pending)
                            project(id, pending)
                        }
                        backend.recordCommandHandled(aggregateType, id, commandId)
                    }
                    is Outcome.Reject -> recordRejection(id, commandId, outcome.rejection)
                }
            }
        }
        return when (outcome) {
            is Outcome.Accept -> CommandResult.Accepted(outcome.state)
            is Outcome.Reject -> CommandResult.Rejected(outcome.rejection)
        }
    }

    /**
     * Returns the state of chained aggregate [id] after verifying its chain, or `null` if it doesn't exist. Use it for
     * reads that decide something; it may confirm a pending head with the anchor.
     *
     * @throws ChainTamperedException if the aggregate's chain fails verification.
     * @throws OptimisticConcurrencyException if the aggregate keeps changing while it's read.
     * @throws ChainHeadMovedException if the chain keeps gaining anchored events while it's verified.
     * @throws IllegalStateException on a manager without chaining, or inside an outer transaction.
     */
    suspend fun verifiedState(id: AggregateId): S? {
        check(chaining != null) { "verifiedState needs a chained manager" }
        check(!inOuterTransaction()) { OUTER_TRANSACTION }
        return readVerified(chaining, id).second.state
    }

    private suspend fun handleChainedOnce(
        chaining: Chaining<S, E>,
        id: AggregateId,
        command: C,
        commandId: CommandId,
        correlationId: CorrelationId?,
    ): CommandResult<S, R> {
        // Phase 1: Read — the recorded answer or the current snapshot, verified either way
        val (verified, snapshot) = readVerified(chaining, id, commandId)
        when (val handled = snapshot.handled) {
            HandledCommand.Accepted -> {
                verifier!!.checkCommandHistory(id, snapshot.events, commandId, accepted = true)
                return CommandResult.Accepted(snapshot.state ?: throw AggregateNotFoundException(aggregateType, id))
            }
            is HandledCommand.Rejected -> return CommandResult.Rejected(decodeRejection(id, commandId, handled))
            null -> verifier!!.checkCommandHistory(id, snapshot.events, commandId, accepted = false)
        }
        if (snapshot.meta != null && snapshot.state == null) throw AggregateNotFoundException(aggregateType, id)

        // Phase 2: Decide — pure, no database work
        val outcome =
            try {
                val state = snapshot.state
                if (state != null) state.handle(command) else initial.handle(command)
            } catch (e: DddException) {
                throw DecisionFailed(e)
            }

        when (outcome) {
            is Outcome.Reject -> {
                databaseWork(backend::isInTransaction) {
                    backend.inTransaction { recordRejection(id, commandId, outcome.rejection) }
                }
                return CommandResult.Rejected(outcome.rejection)
            }
            is Outcome.Accept -> {
                check(outcome.events.isNotEmpty()) { "a chained aggregate must raise an event for every accepted command" }
                val write = chainWrite(chaining, id, commandId, correlationId, verified.last, outcome)
                if (chaining.anchor !== NoAnchor && write.anchoredHead == null) {
                    // Every state change must reach the anchor; the verifier refuses a chain where one doesn't.
                    val current = snapshot.state?.let { ChainLinks.stateHash(chaining.stateSerializer, it) }
                    check(write.stateHash == current) { "a chained command that changes state must raise an anchored event" }
                }

                // Propose before the write, with no transaction open; a failure propagates and nothing is written. The
                // proposal may have been stored before the failure, so it is withdrawn (a no-op if it wasn't).
                write.anchoredHead?.let { head ->
                    try {
                        chaining.anchor.propose(aggregateType, id, head)
                    } catch (e: Throwable) {
                        withdrawBestEffort(chaining, id, head)
                        throw e
                    }
                }

                // Phase 3: Write — tight transaction
                // A failure raised by the body means the commit was never issued, so the proposal is withdrawn. A
                // failure after the body returned (the commit itself, or a cancellation) leaves the outcome unknown:
                // the write may have committed, so its proposal is left pending.
                var bodyFailed = false
                try {
                    databaseWork(backend::isInTransaction) {
                        backend.inTransaction {
                            try {
                                writeChained(chaining, id, commandId, snapshot.meta, outcome.state, write)
                            } catch (e: Throwable) {
                                bodyFailed = true
                                throw e
                            }
                        }
                    }
                } catch (e: Throwable) {
                    if (bodyFailed) write.anchoredHead?.let { withdrawBestEffort(chaining, id, it) }
                    throw e
                }

                write.anchoredHead?.let { confirmBestEffort(chaining, id, it) }
                return CommandResult.Accepted(outcome.state)
            }
        }
    }

    /** The chained events of one accepted command, built before the write so their head can be proposed first. */
    private class ChainWrite<E : DomainEvent>(
        val events: List<PendingEvent<E>>,
        val firstSequence: Long,
        val stateHash: Link,
        val anchoredHead: ChainHead?,
    )

    private fun chainWrite(
        chaining: Chaining<S, E>,
        id: AggregateId,
        commandId: CommandId,
        correlationId: CorrelationId?,
        last: ChainHead?,
        outcome: Outcome.Accept<S, E>,
    ): ChainWrite<E> {
        val firstSequence = (last?.sequence ?: 0) + 1
        val stateHash = ChainLinks.stateHash(chaining.stateSerializer, outcome.state)
        var previous = last?.link ?: Link.ZERO
        val events =
            wrapPending(id, commandId, correlationId, outcome.events, firstSequence).map { pending ->
                val serialized = kind.eventSerialization.serialize(pending.event)
                val metadata = pending.metadata
                val link =
                    ChainLinks.link(
                        previous,
                        aggregateType,
                        id,
                        metadata.sequence,
                        metadata.eventId,
                        metadata.causationId,
                        metadata.correlationId,
                        serialized,
                        metadata.timestamp.let { epochMicros(it.epochSeconds, it.nanosecondsOfSecond) },
                        stateHash,
                    )
                previous = link
                pending.copy(chained = ChainedForm(serialized, link, stateHash))
            }
        val anchoredHead =
            events.lastOrNull { chaining.anchors(it.event) }?.let { ChainHead(it.metadata.sequence, it.chained!!.link) }
        return ChainWrite(events, firstSequence, stateHash, anchoredHead)
    }

    /** Writes one accepted command of a chained aggregate; runs inside the write transaction. */
    private fun writeChained(
        chaining: Chaining<S, E>,
        id: AggregateId,
        commandId: CommandId,
        meta: AggregateMeta?,
        state: S,
        write: ChainWrite<E>,
    ) {
        val eventCount = write.events.size
        val lastSequence = backend.saveMeta(aggregateType, id, expectedVersion = meta?.version, eventCount = eventCount)
        check(lastSequence - eventCount + 1 == write.firstSequence) {
            "the chain of ${aggregateType.value}/${id.value} continues at ${write.firstSequence}, but its events would start at ${lastSequence - eventCount + 1}"
        }
        repository.save(id, state)
        val readBack = repository.get(id)
        if (readBack == null || ChainLinks.stateHash(chaining.stateSerializer, readBack) != write.stateHash) {
            throw StateDoesNotRoundTripException(aggregateType, id)
        }
        backend.appendEvents(write.events)
        project(id, write.events)
        backend.recordCommandHandled(aggregateType, id, commandId)
    }

    /** Calls the projections, in list order, with the events just appended; runs inside the write transaction. */
    private fun project(
        id: AggregateId,
        events: List<PendingEvent<E>>,
    ) {
        try {
            for (projection in projections) projection.project(id, events)
        } catch (e: DddException) {
            // Not this handle's own write conflict (a projection may run a nested handle): never retried.
            throw DecisionFailed(e)
        }
    }

    /** Confirms a head after its write committed. A failure leaves it pending; the next verified read confirms it. */
    private suspend fun confirmBestEffort(
        chaining: Chaining<S, E>,
        id: AggregateId,
        head: ChainHead,
    ) {
        try {
            chaining.anchor.confirm(aggregateType, id, head)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log.warn("Confirming the chain head {} of {}/{} failed; the next read confirms it", head.sequence, aggregateType.value, id.value, e)
        }
    }

    /**
     * Withdraws a head whose write did not commit. A failure leaves it pending, where nothing matches it in the
     * database; the caller's own failure propagates either way.
     */
    private suspend fun withdrawBestEffort(
        chaining: Chaining<S, E>,
        id: AggregateId,
        head: ChainHead,
    ) {
        try {
            // Runs even when the caller was cancelled (a timeout during propose, say); the anchor bounds it in time.
            withContext(NonCancellable) { chaining.anchor.withdraw(aggregateType, id, head) }
        } catch (e: Exception) {
            // Under NonCancellable a CancellationException is the anchor's own (its timeout, say), not the caller's:
            // logged like any failure, so it never replaces the caller's exception.
            log.warn("Withdrawing the chain head {} of {}/{} failed; it stays pending", head.sequence, aggregateType.value, id.value, e)
        }
    }

    /**
     * One consistent read of a chained aggregate: its bookkeeping, stored chain and state, and what is recorded for
     * one command id ([handled], `null` when nothing is or no command id was given), as of the same commit.
     */
    private class Snapshot<S>(
        val meta: AggregateMeta?,
        val events: List<StoredChainEvent>,
        val state: S?,
        val handled: HandledCommand?,
    )

    /**
     * Reads a snapshot, with what is recorded for [commandId] if given, and verifies it; returns the verified head
     * and the snapshot it was verified against.
     */
    private suspend fun readVerified(
        chaining: Chaining<S, E>,
        id: AggregateId,
        commandId: CommandId? = null,
    ): Pair<Verified, Snapshot<S>> {
        var snapshot: Snapshot<S>? = null
        val verified =
            verifier!!.verify(id) {
                val read = databaseWork(backend::isInTransaction) { readSnapshot(id, commandId) }
                snapshot = read
                read.events to read.state?.let { ChainLinks.stateHash(chaining.stateSerializer, it) }
            }
        return verified to snapshot!!
    }

    /**
     * Reads the version, the chain, the state, what is recorded for [commandId] (if given) and the version again. A
     * chained write changes the chain, the state and the accepted commands with the version in one transaction, so an
     * unchanged version means every read saw the same commit. If a writer commits in between, reads again, up to
     * [MAX_SNAPSHOT_READS] times in all.
     */
    private fun readSnapshot(
        id: AggregateId,
        commandId: CommandId?,
    ): Snapshot<S> {
        var expectedVersion: Long? = null
        repeat(MAX_SNAPSHOT_READS) {
            val before = backend.loadMeta(aggregateType, id)
            val events = backend.loadChain(aggregateType, id)
            val state = repository.get(id)
            val handled = commandId?.let { backend.findHandledCommand(aggregateType, id, it) }
            val after = backend.loadMeta(aggregateType, id)
            if (before?.version == after?.version) return Snapshot(before, events, state, handled)
            expectedVersion = before?.version
        }
        throw OptimisticConcurrencyException(aggregateType, id, expectedVersion = expectedVersion ?: 0)
    }

    private fun recordRejection(
        id: AggregateId,
        commandId: CommandId,
        rejection: R,
    ) = backend.recordCommandRejected(
        aggregateType,
        id,
        commandId,
        // rejection_type is VARCHAR(255) and only informational: truncate rather than fail the insert.
        rejectionType = rejection::class.java.name.take(MAX_REJECTION_TYPE_LENGTH),
        payload = Json.encodeToString(kind.rejectionSerializer, rejection),
    )

    private companion object {
        const val MAX_REJECTION_TYPE_LENGTH = 255
        const val MAX_SNAPSHOT_READS = 3
        const val OUTER_TRANSACTION = "a chained aggregate can't run inside an outer transaction"
    }

    private fun requireState(id: AggregateId): S = repository.get(id) ?: throw AggregateNotFoundException(aggregateType, id)

    private fun decodeRejection(
        id: AggregateId,
        commandId: CommandId,
        handled: HandledCommand.Rejected,
    ): R =
        try {
            Json.decodeFromString(kind.rejectionSerializer, handled.payload)
        } catch (e: IllegalArgumentException) {
            // kotlinx.serialization's SerializationException is an IllegalArgumentException.
            throw RejectionDeserializationException(aggregateType, id, commandId, handled.type, e)
        }

    private sealed interface Read<S, R> {
        class Answered<S, R>(
            val result: CommandResult<S, R>,
        ) : Read<S, R>

        class Undecided<S, R>(
            val meta: AggregateMeta?,
            val state: S?,
        ) : Read<S, R>
    }

    private fun wrapPending(
        id: AggregateId,
        causationId: CommandId,
        correlationId: CorrelationId?,
        events: List<E>,
        firstSequence: Long,
    ): List<PendingEvent<E>> {
        // A chained event's timestamp is hashed, so it is cut to what Postgres stores: microseconds.
        val now =
            java.time.Instant
                .now()
                .let { if (chaining != null) it.truncatedTo(ChronoUnit.MICROS) else it }
                .toKotlinInstant()
        return events.mapIndexed { index, event ->
            PendingEvent(
                metadata =
                    EventMetadata(
                        eventId = EventId(randomId()),
                        aggregateType = aggregateType,
                        aggregateId = id,
                        causationId = causationId,
                        correlationId = correlationId,
                        timestamp = now,
                        sequence = firstSequence + index,
                    ),
                event = event,
            )
        }
    }
}
