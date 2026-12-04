package io.kotmod.readme

// Keep in sync with README.md (Guides). These must compile; QuickstartTest runs the quickstart.

import com.github.kagkarlsson.scheduler.Scheduler
import com.github.kagkarlsson.scheduler.task.TaskInstanceId
import io.kotmod.AggregateAlreadyExistsException
import io.kotmod.AggregateId
import io.kotmod.AggregateKind
import io.kotmod.AggregateManager
import io.kotmod.AggregateType
import io.kotmod.ChainHeadMovedException
import io.kotmod.ChainTamperedException
import io.kotmod.InlineProjection
import io.kotmod.PendingEvent
import io.kotmod.chain.AnchorView
import io.kotmod.chain.ChainAnchor
import io.kotmod.chain.ChainHead
import io.kotmod.chain.Chaining
import io.kotmod.CommandAlreadyRecordedException
import io.kotmod.CommandId
import io.kotmod.CommandResult
import io.kotmod.DataSerializationContext
import io.kotmod.DomainEvent
import io.kotmod.EventId
import io.kotmod.EventProducer
import io.kotmod.OptimisticConcurrencyException
import io.kotmod.PersistedEvent
import io.kotmod.PublicDomainEvent
import io.kotmod.Repository
import io.kotmod.contract.PublicEventContract
import io.kotmod.event.reaction.OnGiveUp
import io.kotmod.event.reaction.ReactionOrdering
import io.kotmod.jdbc.JdbcContext
import io.kotmod.jdbc.transaction
import io.kotmod.postgres.PostgresDomainPersistenceBackend
import io.kotmod.postgres.PostgresDomainPollingBackend
import io.kotmod.postgres.PostgresLeaderElection
import io.kotmod.postgres.PostgresOffsetManager
import io.kotmod.process.ProcessInitialState
import io.kotmod.process.ProcessManager
import io.kotmod.process.ProcessOutcome
import io.kotmod.process.ProcessState
import io.kotmod.process.ignore
import io.kotmod.process.schedule
import io.kotmod.process.target
import io.kotmod.process.transition
import io.kotmod.reaction.EventReactor
import io.kotmod.reaction.ReactionContext
import io.kotmod.reaction.EventPolicy
import io.kotmod.reaction.ReactionOperations
import io.kotmod.scheduling.TaskScheduler
import io.kotmod.scheduling.dbscheduler.DbSchedulerTaskScheduler
import io.kotmod.serialization.jsonDataSerializationContext
import io.kotmod.serialization.toEventSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.sql.DriverManager
import javax.sql.DataSource
import kotlin.time.Duration.Companion.days
import kotlin.time.Instant

// Guide: Aggregates and commands

suspend fun cancelOrder(
    orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    orderId: AggregateId,
    reason: String,
    requestId: String,
): String =
    when (val result = orders.handle(orderId, CancelOrder(reason), commandId = CommandId(requestId))) {
        is CommandResult.Accepted -> "Cancelled"
        is CommandResult.Rejected ->
            when (result.rejection) {
                OrderAlreadyShipped -> "Too late: the order has shipped"
                CancellationReasonMissing -> "Please give a reason"
                else -> "Can't cancel: ${result.rejection}"
            }
    }

suspend fun shipAndInvoice(
    jdbc: JdbcContext,
    orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    invoices: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    orderId: AggregateId,
) {
    jdbc.transaction {
        // A rejection is a value: throw to roll the whole transaction back.
        val shipped = orders.handle(orderId, ShipOrder)
        if (shipped is CommandResult.Rejected) throw IllegalStateException("Can't ship: ${shipped.rejection}")
        val invoiced = invoices.handle(AggregateId("invoice-${orderId.value}"), PlaceOrder("invoice"))
        if (invoiced is CommandResult.Rejected) throw IllegalStateException("Can't invoice: ${invoiced.rejection}")
    }
}

suspend fun <T> retryTransaction(
    jdbc: JdbcContext,
    attempts: Int = 3,
    block: suspend () -> T,
): T {
    repeat(attempts - 1) {
        try {
            return jdbc.transaction { block() }
        } catch (e: OptimisticConcurrencyException) {
            // Another writer got there first: run the whole transaction again.
        } catch (e: AggregateAlreadyExistsException) {
        } catch (e: CommandAlreadyRecordedException) {
        }
    }
    return jdbc.transaction { block() }
}

// Guide: Event-only aggregates

@Serializable
sealed interface AuditEvent : DomainEvent

@Serializable
data class OrderViewed(
    val viewer: String,
) : AuditEvent

fun auditLog(jdbc: JdbcContext): EventProducer<AuditEvent> =
    EventProducer(
        aggregateType = AggregateType("OrderAuditLog"),
        backend =
            PostgresDomainPersistenceBackend(
                jdbc,
                jsonDataSerializationContext<AuditEvent> { +OrderViewed.serializer().toEventSerializer() },
            ),
    )

suspend fun recordView(
    auditLog: EventProducer<AuditEvent>,
    orderId: AggregateId,
    viewer: String,
    requestId: String,
) {
    auditLog.emit(orderId, listOf(OrderViewed(viewer)), commandId = CommandId(requestId))
}

// Guide: Inline projections

class OrderStatusRows(
    private val jdbc: JdbcContext,
) : InlineProjection<OrderEvent> {
    override fun project(
        id: AggregateId,
        events: List<PendingEvent<OrderEvent>>,
    ) {
        val last = events.last()
        val status =
            when (last.event) {
                is OrderPlaced -> "placed"
                is OrderShipped -> "shipped"
                is OrderCancelled -> "cancelled"
            }
        jdbc.withConnection { conn ->
            conn
                .prepareStatement(
                    "INSERT INTO order_status (id, status, sequence) VALUES (?, ?, ?) " +
                        "ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, sequence = EXCLUDED.sequence",
                ).use { ps ->
                    ps.setString(1, id.value)
                    ps.setString(2, status)
                    ps.setLong(3, last.metadata.sequence)
                    ps.executeUpdate()
                }
        }
    }
}

fun ordersWithStatusRows(jdbc: JdbcContext) =
    AggregateManager(
        kind = Orders,
        repository = OrderRepository(jdbc),
        backend = PostgresDomainPersistenceBackend(jdbc, Orders.eventSerialization),
        initial = NoOrder,
        projections = listOf(OrderStatusRows(jdbc)),
    )

// Guide: Tamper-evident aggregates

/** The anchor's own store: another service or a separate database. */
interface HeadStore {
    suspend fun load(key: String): AnchorView

    /** Durably adds a pending head; refuses when the confirmed head is already at or past it. */
    suspend fun addPending(
        key: String,
        head: ChainHead,
    ): Boolean

    /** Makes a pending head past the confirmed one confirmed (never back), and drops pending heads at or before it. */
    suspend fun confirmForward(
        key: String,
        head: ChainHead,
    )

    /** Moves a pending head to a record of withdrawn ones; does nothing if it isn't pending. */
    suspend fun withdrawPending(
        key: String,
        head: ChainHead,
    )
}

class StoreAnchor(
    private val store: HeadStore,
) : ChainAnchor {
    override suspend fun view(
        type: AggregateType,
        id: AggregateId,
    ): AnchorView = store.load("${type.value}/${id.value}")

    override suspend fun propose(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) {
        if (!store.addPending("${type.value}/${id.value}", head)) {
            throw ChainHeadMovedException(type, id, head.sequence)
        }
    }

    override suspend fun confirm(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) = store.confirmForward("${type.value}/${id.value}", head)

    override suspend fun withdraw(
        type: AggregateType,
        id: AggregateId,
        head: ChainHead,
    ) = store.withdrawPending("${type.value}/${id.value}", head)
}

fun chainedOrders(
    jdbc: JdbcContext,
    store: HeadStore,
) = AggregateManager(
    kind = Orders,
    repository = OrderRepository(jdbc),
    backend = PostgresDomainPersistenceBackend(jdbc, Orders.eventSerialization),
    initial = NoOrder,
    chaining =
        Chaining(
            stateSerializer = Order.serializer(),
            anchor = StoreAnchor(store),
        ),
)

suspend fun shippedOrderForSure(
    orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    orderId: AggregateId,
): Order? =
    try {
        orders.verifiedState(orderId)
    } catch (e: ChainTamperedException) {
        println("Order ${e.aggregateId.value} failed verification: ${e.reason}")
        throw e
    }

// Guide: Event serialization and schema migrations

val orderEventSerialization =
    jsonDataSerializationContext<OrderEvent> {
        +OrderPlaced.serializer().toEventSerializer()
        // OrderShipped used to be called OrderDispatched, in another package.
        +OrderShipped.serializer().toEventSerializer(initialClassName = "com.example.orders.OrderDispatched") {
            migrateClassName(OrderShipped::class.qualifiedName!!)
        }
        // OrderCancelled gained a `reason` field; older events get a default.
        +OrderCancelled.serializer().toEventSerializer {
            migrateFormat { json -> JsonObject(json + ("reason" to JsonPrimitive("not recorded"))) }
        }
    }

// Guide: Event policies

// Not shown in the README: a minimal customer aggregate kind for the SalesFeed example.

@Serializable
sealed interface CustomerCommand

@Serializable
data class RegisterCustomer(
    val email: String,
) : CustomerCommand

@Serializable
sealed interface CustomerEvent : DomainEvent

@Serializable
data class CustomerRegistered(
    val email: String,
) : CustomerEvent

@Serializable
sealed interface CustomerRejection

@Serializable
data object CustomerAlreadyRegistered : CustomerRejection

object Customers : AggregateKind<CustomerCommand, CustomerEvent, CustomerRejection>(
    type = AggregateType("Customer"),
    commandSerializer = CustomerCommand.serializer(),
    eventSerialization =
        jsonDataSerializationContext<CustomerEvent> {
            +CustomerRegistered.serializer().toEventSerializer()
        },
    rejectionSerializer = CustomerRejection.serializer(),
)

@Serializable
sealed interface SalesFeedPost

@Serializable
data class NewCustomer(
    val customerId: String,
    val email: String,
) : SalesFeedPost

@Serializable
data class NewOrder(
    val orderId: String,
    val item: String,
) : SalesFeedPost

class SalesFeed(
    private val post: suspend (message: String) -> Unit,
) : EventPolicy<SalesFeedPost>(
        name = "sales-feed",
        triggers = SalesFeedPost.serializer(),
    ) {
    init {
        on(Customers) { event, metadata ->
            when (event) {
                is CustomerRegistered -> trigger(NewCustomer(metadata.aggregateId.value, event.email))
            }
        }
        on(Orders) { event, metadata ->
            if (event is OrderPlaced) trigger(NewOrder(metadata.aggregateId.value, event.item))
        }
    }

    override suspend fun handle(
        trigger: SalesFeedPost,
        context: ReactionContext,
    ) = when (trigger) {
        is NewCustomer -> post("New customer: ${trigger.email}")
        is NewOrder -> post("New order ${trigger.orderId}: ${trigger.item}")
    }
}

@Serializable
data class SendReviewReminder(
    val orderId: String,
)

class ReviewReminders :
    EventPolicy<SendReviewReminder>(
        name = "review-reminders",
        triggers = SendReviewReminder.serializer(),
    ) {
    init {
        on(Orders) { event, metadata ->
            if (event is OrderShipped) {
                trigger(SendReviewReminder(metadata.aggregateId.value), notBefore = metadata.timestamp + 7.days)
            }
        }
    }

    override suspend fun handle(
        trigger: SendReviewReminder,
        context: ReactionContext,
    ) {
        println("Asking for a review of order ${trigger.orderId}")
    }
}

// Guide: Running event policies on db-scheduler

fun startReactions(
    dataSource: DataSource,
    jdbc: JdbcContext,
    election: PostgresLeaderElection,
): Pair<EventReactor, Scheduler> {
    val scheduler = DbSchedulerTaskScheduler()
    val reactor = EventReactor(jdbc, scheduler, isLeader = election::isLeader)
    reactor.register(OrderNotifications(::sendConfirmation))
    reactor.register(ReviewReminders())
    reactor.register(OrderStatusProjection(jdbc))
    val dbScheduler =
        Scheduler
            .create(dataSource, *scheduler.tasks.toTypedArray())
            .threads(10)
            .enableImmediateExecution()
            .build()
    scheduler.bind(dbScheduler)
    reactor.start()
    dbScheduler.start()
    return reactor to dbScheduler
}

fun cancelPendingConfirmation(
    dbScheduler: Scheduler,
    eventId: EventId,
) {
    dbScheduler.cancel(TaskInstanceId.of("order-notifications", "order-notifications/${eventId.value}/0"))
}

// Guide: Ordered event policies

@Serializable
sealed interface OrderStatusChange

@Serializable
data class StatusChanged(
    val orderId: String,
    val status: String,
    val sequence: Long,
) : OrderStatusChange

class OrderStatusProjection(
    private val jdbc: JdbcContext,
) : EventPolicy<OrderStatusChange>(
        name = "order-status-projection",
        triggers = OrderStatusChange.serializer(),
    ) {
    init {
        on(Orders) { event, metadata ->
            val status =
                when (event) {
                    is OrderPlaced -> "placed"
                    is OrderShipped -> "shipped"
                    is OrderCancelled -> "cancelled"
                }
            trigger(StatusChanged(metadata.aggregateId.value, status, metadata.sequence))
        }
    }

    override val ordering = ReactionOrdering.PerAggregate(onGiveUp = OnGiveUp.BlockAggregate)

    override suspend fun handle(
        trigger: OrderStatusChange,
        context: ReactionContext,
    ) = when (trigger) {
        is StatusChanged -> saveStatus(trigger)
    }

    // Writes only if the stored status came from an earlier event, so a stale re-run can't overwrite a newer one.
    private fun saveStatus(change: StatusChanged) {
        jdbc.withConnection { conn ->
            conn
                .prepareStatement(
                    "INSERT INTO order_status (id, status, sequence) VALUES (?, ?, ?) " +
                        "ON CONFLICT (id) DO UPDATE SET status = EXCLUDED.status, sequence = EXCLUDED.sequence " +
                        "WHERE order_status.sequence < EXCLUDED.sequence",
                ).use { ps ->
                    ps.setString(1, change.orderId)
                    ps.setString(2, change.status)
                    ps.setLong(3, change.sequence)
                    ps.executeUpdate()
                }
        }
    }
}

suspend fun retryBlockedProjection(
    jdbc: JdbcContext,
    scheduler: TaskScheduler,
) {
    val operations = ReactionOperations(jdbc, scheduler)
    for (blocked in operations.blockedReactions("order-status-projection")) {
        println("${blocked.key} is held back by ${blocked.reactionId.value} at sequence ${blocked.sequence}")
        operations.retryBlocked("order-status-projection", blocked.reactionId)
    }
}

// Guide: Publishing events to other contexts

@Serializable
sealed interface OrderPublicEvent : PublicDomainEvent

@Serializable
data class OrderPlacedV1(
    val item: String,
) : OrderPublicEvent

fun orderContract(
    jdbc: JdbcContext,
    offsets: PostgresOffsetManager,
): PublicEventContract<OrderEvent, OrderPublicEvent> =
    PublicEventContract(
        backend = PostgresDomainPollingBackend(jdbc),
        serialization = Orders.eventSerialization,
        internalToPublic = { event ->
            when (event) {
                is OrderPlaced -> OrderPlacedV1(event.item)
                else -> null
            }
        },
        getPosition = { offsets.getPosition("order-contract") },
        savePosition = { offsets.savePosition("order-contract", it) },
        isLeader = { true },
        aggregateTypes = setOf(Orders.type),
    )

// Guide: Consuming another context's events

@Serializable
sealed interface BillingTrigger

@Serializable
data class ChargeCustomer(
    val orderId: String,
) : BillingTrigger

interface PaymentGateway {
    suspend fun charge(
        orderId: String,
        idempotencyKey: String,
    )
}

class CustomerBilling(
    orderEvents: PublicEventContract<*, OrderPublicEvent>,
    private val gateway: PaymentGateway,
) : EventPolicy<BillingTrigger>(
        name = "customer-billing",
        triggers = BillingTrigger.serializer(),
    ) {
    init {
        on(orderEvents) { event, metadata ->
            when (event) {
                is OrderPlacedV1 -> trigger(ChargeCustomer(metadata.aggregateId.value))
            }
        }
    }

    override suspend fun handle(
        trigger: BillingTrigger,
        context: ReactionContext,
    ) = when (trigger) {
        is ChargeCustomer -> gateway.charge(trigger.orderId, idempotencyKey = context.reactionId)
    }
}

fun startBilling(
    dataSource: DataSource,
    jdbc: JdbcContext,
    orderEvents: PublicEventContract<*, OrderPublicEvent>,
    gateway: PaymentGateway,
): Scheduler {
    val scheduler = DbSchedulerTaskScheduler()
    val reactor = EventReactor(jdbc, scheduler, isLeader = { true }, name = "billing-reactor")
    reactor.register(CustomerBilling(orderEvents, gateway))
    val dbScheduler = Scheduler.create(dataSource, *scheduler.tasks.toTypedArray()).enableImmediateExecution().build()
    scheduler.bind(dbScheduler)
    reactor.start()
    dbScheduler.start()
    return dbScheduler
}

// Running in production

fun leaderElection(
    url: String,
    user: String,
    password: String,
): PostgresLeaderElection {
    val election = PostgresLeaderElection({ DriverManager.getConnection(url, user, password) }, "order-service")
    election.start()
    return election
}

fun reactorWithLeaderElection(
    jdbc: JdbcContext,
    scheduler: TaskScheduler,
    election: PostgresLeaderElection,
): EventReactor = EventReactor(jdbc, scheduler, isLeader = election::isLeader)

// Guide: Process managers

@Serializable
sealed interface DispatchDeadlineInput

@Serializable
data class OrderWasPlaced(
    val orderId: String,
    val placedAt: Instant,
) : DispatchDeadlineInput

@Serializable
data object OrderWasShipped : DispatchDeadlineInput

@Serializable
data object OrderWasCancelled : DispatchDeadlineInput

@Serializable
data object DeadlinePassed : DispatchDeadlineInput

@Serializable
data class CancellationRefused(
    val rejection: OrderRejection,
) : DispatchDeadlineInput

@Serializable
sealed interface DispatchDeadlineEvent : DomainEvent

@Serializable
data class DispatchDeadlineMissed(
    val orderId: String,
) : DispatchDeadlineEvent

typealias DispatchDeadlineOutcome = ProcessOutcome<DispatchDeadline, DispatchDeadlineEvent, DispatchDeadlineInput>

sealed interface DispatchDeadline : ProcessState<DispatchDeadline, DispatchDeadlineInput, DispatchDeadlineEvent>

object NoDispatchDeadline : ProcessInitialState<DispatchDeadline, DispatchDeadlineInput, DispatchDeadlineEvent> {
    override suspend fun handle(input: DispatchDeadlineInput): DispatchDeadlineOutcome =
        when (input) {
            is OrderWasPlaced ->
                transition(
                    AwaitingDispatch(input.orderId),
                    schedule = listOf(schedule(DeadlinePassed, at = input.placedAt + 2.days)),
                )
            OrderWasShipped, OrderWasCancelled, DeadlinePassed, is CancellationRefused -> ignore()
        }
}

data class AwaitingDispatch(
    val orderId: String,
) : DispatchDeadline {
    override suspend fun handle(input: DispatchDeadlineInput): DispatchDeadlineOutcome =
        when (input) {
            OrderWasShipped -> transition(Dispatched)
            OrderWasCancelled -> transition(Abandoned)
            DeadlinePassed ->
                transition(
                    Missed,
                    events = listOf(DispatchDeadlineMissed(orderId)),
                    commands = listOf(Orders.command(AggregateId(orderId), CancelOrder("not shipped within 2 days"))),
                )
            is OrderWasPlaced, is CancellationRefused -> ignore()
        }
}

data object Dispatched : DispatchDeadline {
    override suspend fun handle(input: DispatchDeadlineInput): DispatchDeadlineOutcome = ignore()
}

data object Abandoned : DispatchDeadline {
    override suspend fun handle(input: DispatchDeadlineInput): DispatchDeadlineOutcome = ignore()
}

data object Missed : DispatchDeadline {
    // A cancellation refused because the order has shipped: it shipped before the process heard about it.
    override suspend fun handle(input: DispatchDeadlineInput): DispatchDeadlineOutcome =
        when (input) {
            is CancellationRefused ->
                when (input.rejection) {
                    OrderAlreadyShipped -> transition(Dispatched)
                    else -> ignore()
                }
            OrderWasShipped, OrderWasCancelled, DeadlinePassed, is OrderWasPlaced -> ignore()
        }
}

fun translateOrderEvent(
    event: PersistedEvent,
    serialization: DataSerializationContext<OrderEvent>,
): Pair<AggregateId, DispatchDeadlineInput>? {
    if (event.metadata.aggregateType != Orders.type) return null
    val deadline = AggregateId("deadline-${event.metadata.aggregateId.value}")
    return when (serialization.deserialize(event.serialized)) {
        is OrderPlaced -> deadline to OrderWasPlaced(event.metadata.aggregateId.value, event.metadata.timestamp)
        is OrderShipped -> deadline to OrderWasShipped
        is OrderCancelled -> deadline to OrderWasCancelled
    }
}

fun dispatchDeadlines(
    jdbc: JdbcContext,
    serialization: DataSerializationContext<OrderEvent>,
    orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    deadlines: Repository<DispatchDeadline>,
    deadlineEvents: DataSerializationContext<DispatchDeadlineEvent>,
    scheduler: TaskScheduler,
): ProcessManager<DispatchDeadline, DispatchDeadlineInput, DispatchDeadlineEvent> {
    val offsets = PostgresOffsetManager(jdbc)
    return ProcessManager(
        type = AggregateType("DispatchDeadline"),
        repository = deadlines,
        jdbc = jdbc,
        initial = NoDispatchDeadline,
        inputSerializer = DispatchDeadlineInput.serializer(),
        inputOrdering = ReactionOrdering.PerAggregate(),
        eventSerialization = deadlineEvents,
        translate = { event -> translateOrderEvent(event, serialization) },
        targets = listOf(target(orders) { _, rejection -> CancellationRefused(rejection) }),
        scheduler = scheduler,
        getPosition = { offsets.getPosition("dispatch-deadlines") },
        savePosition = { offsets.savePosition("dispatch-deadlines", it) },
        isLeader = { true },
    )
}

fun startDispatchDeadlines(
    dataSource: DataSource,
    jdbc: JdbcContext,
    serialization: DataSerializationContext<OrderEvent>,
    orders: AggregateManager<Order, OrderCommand, OrderEvent, OrderRejection>,
    deadlines: Repository<DispatchDeadline>,
    deadlineEvents: DataSerializationContext<DispatchDeadlineEvent>,
): Scheduler {
    val scheduler = DbSchedulerTaskScheduler()
    val process = dispatchDeadlines(jdbc, serialization, orders, deadlines, deadlineEvents, scheduler)
    val dbScheduler = Scheduler.create(dataSource, *scheduler.tasks.toTypedArray()).enableImmediateExecution().build()
    scheduler.bind(dbScheduler)
    process.start()
    dbScheduler.start()
    return dbScheduler
}

// Guide: When timeouts go stale

@Serializable
sealed interface PaymentReminderInput

@Serializable
data class InvoiceIssued(
    val invoiceId: String,
    val dueAt: Instant,
) : PaymentReminderInput

@Serializable
data class DueDateMoved(
    val until: Instant,
) : PaymentReminderInput

@Serializable
data object InvoicePaid : PaymentReminderInput

@Serializable
data class PaymentOverdue(
    val dueAt: Instant,
) : PaymentReminderInput

@Serializable
sealed interface PaymentReminderEvent : DomainEvent

@Serializable
data class InvoiceWentOverdue(
    val invoiceId: String,
) : PaymentReminderEvent

typealias PaymentReminderOutcome = ProcessOutcome<PaymentReminder, PaymentReminderEvent, PaymentReminderInput>

sealed interface PaymentReminder : ProcessState<PaymentReminder, PaymentReminderInput, PaymentReminderEvent>

object NoPaymentReminder : ProcessInitialState<PaymentReminder, PaymentReminderInput, PaymentReminderEvent> {
    override suspend fun handle(input: PaymentReminderInput): PaymentReminderOutcome =
        when (input) {
            is InvoiceIssued ->
                transition(
                    AwaitingPayment(input.invoiceId, input.dueAt),
                    schedule = listOf(schedule(PaymentOverdue(input.dueAt), at = input.dueAt)),
                )
            is DueDateMoved, InvoicePaid, is PaymentOverdue -> ignore()
        }
}

data class AwaitingPayment(
    val invoiceId: String,
    val dueAt: Instant,
) : PaymentReminder {
    override suspend fun handle(input: PaymentReminderInput): PaymentReminderOutcome =
        when (input) {
            is DueDateMoved ->
                transition(
                    copy(dueAt = input.until),
                    schedule = listOf(schedule(PaymentOverdue(input.until), at = input.until)),
                )
            is PaymentOverdue ->
                if (input.dueAt != dueAt) {
                    ignore()
                } else {
                    transition(Overdue, events = listOf(InvoiceWentOverdue(invoiceId)))
                }
            InvoicePaid -> transition(Paid)
            is InvoiceIssued -> ignore()
        }
}

data object Paid : PaymentReminder {
    // Nothing left to wait for: any timeout that still arrives is stale.
    override suspend fun handle(input: PaymentReminderInput): PaymentReminderOutcome = ignore()
}

data object Overdue : PaymentReminder {
    override suspend fun handle(input: PaymentReminderInput): PaymentReminderOutcome = ignore()
}
