package io.kotmod

import io.kotmod.chain.Link

/**
 * Storage used by [AggregateManager] and [EventProducer] for everything except aggregate state:
 * aggregate versions, domain events and the history of handled commands. All methods are called
 * inside the caller's transaction. [io.kotmod.postgres.PostgresDomainPersistenceBackend] is the
 * Postgres implementation.
 */
interface DomainPersistenceBackend<E : DomainEvent> {
    /**
     * Runs [block] in a transaction, joining one already open on this thread. [AggregateManager] and
     * [EventProducer] make all of a command's writes inside it.
     */
    fun <R> inTransaction(block: () -> R): R

    /**
     * Returns whether a transaction is open on the current thread, so a command called from inside one (for
     * example the app's own SQLDelight transaction) joins it instead of opening its own.
     */
    fun isInTransaction(): Boolean = false

    /** Returns the bookkeeping for aggregate [type]/[id], or `null` if it does not exist. */
    fun loadMeta(
        type: AggregateType,
        id: AggregateId,
    ): AggregateMeta?

    /**
     * Records a change to aggregate [type]/[id] that raised [eventCount] events, and returns the aggregate's
     * new last event sequence number (the events are numbered `result - eventCount + 1 … result`). With
     * [expectedVersion] `null` the aggregate is created (throwing [AggregateAlreadyExistsException] if it
     * exists); otherwise its version is advanced from [expectedVersion] (throwing
     * [OptimisticConcurrencyException] if the stored version differs).
     */
    fun saveMeta(
        type: AggregateType,
        id: AggregateId,
        expectedVersion: Long?,
        eventCount: Int,
    ): Long

    /** Appends [events] to the event log in order. */
    fun appendEvents(events: List<PendingEvent<E>>)

    /**
     * Returns every event of aggregate [type]/[id] in sequence order, as stored, for verifying its hash chain.
     * Backends that don't support chaining keep the default, which throws.
     */
    fun loadChain(
        type: AggregateType,
        id: AggregateId,
    ): List<StoredChainEvent> = throw UnsupportedOperationException("this backend doesn't support chaining")

    /** Returns what was recorded for [commandId] on aggregate [type]/[id], or `null` if nothing was. */
    fun findHandledCommand(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
    ): HandledCommand?

    /**
     * Records that [commandId] was accepted by aggregate [type]/[id]. Throws [CommandAlreadyRecordedException] if
     * the command id is already recorded for that aggregate.
     */
    fun recordCommandHandled(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
    )

    /**
     * Records that [commandId] was rejected by aggregate [type]/[id]: [rejectionType] names the rejection's class and
     * [payload] is its JSON. Throws [CommandAlreadyRecordedException] if the command id is already recorded for that
     * aggregate.
     */
    fun recordCommandRejected(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
        rejectionType: String,
        payload: String,
    )
}

/** What [DomainPersistenceBackend.findHandledCommand] knows about a command id. */
sealed interface HandledCommand {
    /** The command was accepted. */
    data object Accepted : HandledCommand

    /** The command was rejected; [type] names the rejection's class and [payload] is its JSON. */
    data class Rejected(
        val type: String,
        val payload: String,
    ) : HandledCommand
}

/**
 * A domain event as read back from the event log, still in serialized form.
 *
 * @property position where the event sits in the log; consumers resume after it.
 * @property attributes extra columns a backend chose to expose with the event.
 */
data class PersistedEvent(
    val position: EventLogPosition,
    val metadata: EventMetadata,
    val serialized: SerializedEvent,
    val attributes: Map<String, String> = emptyMap(),
)

/**
 * An event of one aggregate as stored, for verifying its hash chain: its [causationId] (the command that raised it)
 * and [correlationId], the exact [serialized] form, the event's [timestampMicros] (epoch microseconds), and the
 * [link] and [stateHash] stored with it, `null` for an event written without chaining.
 */
data class StoredChainEvent(
    val sequence: Long,
    val eventId: EventId,
    val causationId: CommandId,
    val correlationId: CorrelationId?,
    val serialized: SerializedEvent,
    val timestampMicros: Long,
    val link: Link?,
    val stateHash: Link?,
)

/** Reads the event log in order, for consumers such as [io.kotmod.reaction.EventReactor] and [io.kotmod.contract.PublicEventContract]. */
interface DomainEventPollingBackend {
    /**
     * Returns up to [limit] events after [position], in log order, from transactions that have finished.
     * Events from transactions still in progress (and anything after them) are held back until those
     * transactions end, so no event is ever skipped.
     */
    fun readEventsAfter(
        position: EventLogPosition,
        limit: Int,
    ): List<PersistedEvent>

    /**
     * Checks whether [event], just read at [position], can be handled without breaking its aggregate's
     * sequence order. Backends that always read in sequence order keep the default, [SequenceCheck.InOrder].
     *
     * - [SequenceCheck.InOrder]: no other event of the aggregate is out of place; handle [event].
     * - [SequenceCheck.AlreadyHandled]: a later event of the aggregate was already read, and pulled this one
     *   forward; skip it.
     * - [SequenceCheck.HandleEarlierFirst]: earlier events of the aggregate sit later in the log; handle them
     *   (in sequence order) and then [event].
     * - [SequenceCheck.WaitForEarlier]: an earlier event is committed but not yet readable; stop the batch
     *   and retry on the next poll.
     */
    fun checkSequence(
        event: PersistedEvent,
        position: EventLogPosition,
    ): SequenceCheck = SequenceCheck.InOrder
}

/** The outcome of [DomainEventPollingBackend.checkSequence]. */
sealed interface SequenceCheck {
    data object InOrder : SequenceCheck

    data object AlreadyHandled : SequenceCheck

    data class HandleEarlierFirst(val earlier: List<PersistedEvent>) : SequenceCheck

    data object WaitForEarlier : SequenceCheck
}
