package io.kotmod.support

import io.kotmod.AggregateAlreadyExistsException
import io.kotmod.AggregateId
import io.kotmod.AggregateMeta
import io.kotmod.AggregateType
import io.kotmod.CommandAlreadyRecordedException
import io.kotmod.CommandId
import io.kotmod.HandledCommand
import io.kotmod.DomainPersistenceBackend
import io.kotmod.DomainEvent
import io.kotmod.OptimisticConcurrencyException
import io.kotmod.PendingEvent
import io.kotmod.SerializedEvent
import io.kotmod.StoredChainEvent
import kotlin.time.toKotlinInstant

class StubPersistenceBackend<E : DomainEvent> : DomainPersistenceBackend<E> {
    data class Key(
        val type: AggregateType,
        val id: AggregateId,
    )

    data class CommandKey(
        val type: AggregateType,
        val id: AggregateId,
        val commandId: CommandId,
    )

    val metas = mutableMapOf<Key, AggregateMeta>()
    val events = mutableListOf<PendingEvent<E>>()
    val commands = mutableMapOf<CommandKey, HandledCommand>()

    private var transactionDepth = 0
    var transactionsCommitted = 0
        private set
    val writesOutsideTransaction = mutableListOf<String>()

    /** The next this-many `saveMeta` calls throw [OptimisticConcurrencyException], to simulate a concurrent writer. */
    var conflictsToInject = 0

    /** When set, the next outermost commit throws it after its body has returned, and rolls back. */
    var failNextCommit: Throwable? = null

    private val participants = mutableListOf<() -> () -> Unit>()

    /**
     * Enlists another store in this backend's transactions: [snapshot] runs when the outermost transaction opens
     * and returns how to restore that snapshot, which runs if the transaction fails.
     */
    fun enlist(snapshot: () -> () -> Unit) {
        participants += snapshot
    }

    override fun <R> inTransaction(block: () -> R): R {
        transactionDepth++
        val restores = if (transactionDepth == 1) listOf(snapshot()) + participants.map { it() } else emptyList()
        try {
            val result = block()
            if (transactionDepth == 1) {
                failNextCommit?.let {
                    failNextCommit = null
                    throw it
                }
                transactionsCommitted++
            }
            return result
        } catch (e: Throwable) {
            // Roll back like a database: the outermost transaction's failure undoes everything it wrote.
            restores.forEach { it() }
            throw e
        } finally {
            transactionDepth--
        }
    }

    private fun snapshot(): () -> Unit {
        val metas = this.metas.toMap()
        val events = this.events.toList()
        val commands = this.commands.toMap()
        val lastSequences = this.lastSequences.toMap()
        return {
            this.metas.clear()
            this.metas.putAll(metas)
            this.events.clear()
            this.events.addAll(events)
            this.commands.clear()
            this.commands.putAll(commands)
            this.lastSequences.clear()
            this.lastSequences.putAll(lastSequences)
        }
    }

    override fun isInTransaction(): Boolean = transactionDepth > 0

    private fun recordWrite(name: String) {
        if (transactionDepth == 0) writesOutsideTransaction += name
    }

    override fun loadMeta(
        type: AggregateType,
        id: AggregateId,
    ): AggregateMeta? = metas[Key(type, id)]

    private val lastSequences = mutableMapOf<Key, Long>()

    override fun saveMeta(
        type: AggregateType,
        id: AggregateId,
        expectedVersion: Long?,
        eventCount: Int,
    ): Long {
        recordWrite("saveMeta")
        if (conflictsToInject > 0) {
            conflictsToInject--
            throw OptimisticConcurrencyException(type, id, expectedVersion ?: 0)
        }
        val key = Key(type, id)
        val now =
            java.time.Instant
                .now()
                .toKotlinInstant()
        if (expectedVersion == null) {
            if (metas.containsKey(key)) throw AggregateAlreadyExistsException(type, id)
            metas[key] = AggregateMeta(version = 1, createdAt = now, updatedAt = now)
        } else {
            val current = metas[key]
            if (current == null || current.version != expectedVersion) {
                throw OptimisticConcurrencyException(type, id, expectedVersion)
            }
            metas[key] = current.copy(version = expectedVersion + 1, updatedAt = now)
        }
        val last = (lastSequences[key] ?: 0L) + eventCount
        lastSequences[key] = last
        return last
    }

    override fun appendEvents(events: List<PendingEvent<E>>) {
        recordWrite("appendEvents")
        this.events.addAll(events)
    }

    override fun loadChain(
        type: AggregateType,
        id: AggregateId,
    ): List<StoredChainEvent> =
        events
            .filter { it.metadata.aggregateType == type && it.metadata.aggregateId == id }
            .sortedBy { it.metadata.sequence }
            .map {
                val timestamp = it.metadata.timestamp
                StoredChainEvent(
                    sequence = it.metadata.sequence,
                    eventId = it.metadata.eventId,
                    causationId = it.metadata.causationId,
                    correlationId = it.metadata.correlationId,
                    serialized = it.chained?.serialized ?: SerializedEvent(it.event::class.simpleName!!, 1, it.event.toString()),
                    timestampMicros = timestamp.epochSeconds * 1_000_000 + timestamp.nanosecondsOfSecond / 1_000,
                    link = it.chained?.link,
                    stateHash = it.chained?.stateHash,
                )
            }

    override fun findHandledCommand(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
    ): HandledCommand? = commands[CommandKey(type, id, commandId)]

    override fun recordCommandHandled(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
    ) = record(type, id, commandId, HandledCommand.Accepted, "recordCommandHandled")

    override fun recordCommandRejected(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
        rejectionType: String,
        payload: String,
    ) = record(type, id, commandId, HandledCommand.Rejected(rejectionType, payload), "recordCommandRejected")

    private fun record(
        type: AggregateType,
        id: AggregateId,
        commandId: CommandId,
        handled: HandledCommand,
        name: String,
    ) {
        recordWrite(name)
        val key = CommandKey(type, id, commandId)
        if (key in commands) throw CommandAlreadyRecordedException(type, id, commandId)
        commands[key] = handled
    }
}
