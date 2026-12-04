package io.kotmod

/**
 * Writes rows from an aggregate's new events, in the same transaction as the command that raised them, so those
 * rows are never behind the aggregate's state and events.
 *
 * An [AggregateManager] calls each of its projections, in list order, once per accepted command that raised events,
 * after the events are appended and before the command is recorded as handled. A command that is rejected, already
 * handled or raises no events projects nothing. Write through the same [io.kotmod.jdbc.JdbcContext] as the backend, so
 * the rows join the transaction. This is not asynchronous: [project] is blocking and runs on the backend's
 * transaction thread, so keep it short and don't call anything slow or remote.
 *
 * An exception from [project] propagates unchanged and rolls the whole command back, including the other
 * projections' rows. It is not a conflict, so the command is not retried. A projection has to be safe to run again
 * for a command that is retried after a conflict, since each attempt runs it in a new transaction.
 *
 * @param E the domain event type.
 */
fun interface InlineProjection<E : DomainEvent> {
    /**
     * Writes rows for [events], the new events of aggregate [id], in sequence order; never empty. On a chained
     * manager they carry their [PendingEvent.chained] form.
     */
    fun project(
        id: AggregateId,
        events: List<PendingEvent<E>>,
    )
}
