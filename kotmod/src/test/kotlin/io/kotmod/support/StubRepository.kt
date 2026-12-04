package io.kotmod.support

import io.kotmod.AggregateId
import io.kotmod.Repository

/** An in-memory repository; given a [backend], its writes roll back with the backend's transactions. */
open class StubRepository<S : Any>(
    backend: StubPersistenceBackend<*>? = null,
) : Repository<S> {
    val store = mutableMapOf<AggregateId, S>()

    init {
        backend?.enlist {
            val saved = store.toMap()
            val restore = {
                store.clear()
                store.putAll(saved)
            }
            restore
        }
    }

    override fun get(id: AggregateId): S? = store[id]

    override fun save(
        id: AggregateId,
        state: S,
    ) {
        store[id] = state
    }
}
