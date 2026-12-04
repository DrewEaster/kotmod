package io.kotmod

/** Base class for all exceptions thrown by the library. */
sealed class DddException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)

/**
 * Thrown when an aggregate's bookkeeping exists, or one of its commands was accepted, but its [Repository] has no
 * state for it: the state was deleted or saved somewhere else.
 */
class AggregateNotFoundException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
) : DddException("Aggregate not found: ${aggregateType.value}/${aggregateId.value}")

/** Thrown when creating an aggregate whose type and id are already taken. */
class AggregateAlreadyExistsException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
) : DddException("Aggregate already exists: ${aggregateType.value}/${aggregateId.value}")

/**
 * Thrown when an aggregate was changed by someone else between being read and being written: its stored version
 * no longer matches [expectedVersion]. [AggregateManager.handle] retries automatically; you only see this when its
 * retries run out, or inside an outer transaction.
 */
class OptimisticConcurrencyException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
    val expectedVersion: Long,
) : DddException("Optimistic concurrency conflict on ${aggregateType.value}/${aggregateId.value} (expected version $expectedVersion)")

/**
 * Thrown by a [DomainPersistenceBackend] when [commandId] is already recorded for an aggregate, which happens when
 * two writers handle the same command id at the same time. [AggregateManager.handle] retries, and the retry
 * returns the recorded answer.
 */
class CommandAlreadyRecordedException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
    val commandId: CommandId,
) : DddException("Command ${commandId.value} is already recorded for ${aggregateType.value}/${aggregateId.value}")

/**
 * Thrown by [AggregateManager.handle] when a command id was rejected earlier but the recorded rejection can no
 * longer be read, usually because its class was renamed or reshaped. Keep old names with `@SerialName`.
 */
class RejectionDeserializationException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
    val commandId: CommandId,
    val rejectionType: String,
    cause: Throwable,
) : DddException(
        "Recorded rejection $rejectionType for command ${commandId.value} on ${aggregateType.value}/${aggregateId.value} " +
            "can't be read; keep renamed rejection classes readable with @SerialName",
        cause,
    )

/**
 * Thrown when an aggregate's stored hash chain fails verification: an event, the state or the chain's head was
 * changed, removed or wound back outside kotmod. Never retried. [reason] says which check failed.
 */
class ChainTamperedException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
    val reason: io.kotmod.chain.TamperReason,
    detail: String,
) : DddException("Chain of ${aggregateType.value}/${aggregateId.value} failed verification: $reason ($detail)")

/**
 * The chain's head moved under a writer or a reader of a chained aggregate: another writer won the race.
 * [AggregateManager.handle] retries it like an optimistic-concurrency conflict; it is never a tamper alarm.
 *
 * Thrown by a [io.kotmod.chain.ChainAnchor]'s `propose` when the anchor already holds a confirmed head at or past
 * [sequence], and by a chained [AggregateManager]'s verified read when the stored chain kept gaining anchored events
 * faster than their proposals showed in the anchor; [sequence] is then the last such event's sequence.
 */
class ChainHeadMovedException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
    val sequence: Long,
) : DddException("The chain head of ${aggregateType.value}/${aggregateId.value} moved on at or past $sequence")

/**
 * Thrown by a chained [AggregateManager] when the state it saved reads back from the [Repository] differently,
 * so the state's fingerprint would not match the chain. The write rolls back. Never retried: the repository or the
 * state's serializer drops or changes something.
 */
class StateDoesNotRoundTripException(
    val aggregateType: AggregateType,
    val aggregateId: AggregateId,
) : DddException("The state of ${aggregateType.value}/${aggregateId.value} does not read back as it was saved")
