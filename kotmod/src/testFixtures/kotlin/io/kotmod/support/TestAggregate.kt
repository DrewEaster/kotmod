package io.kotmod.support

import io.kotmod.AggregateKind
import io.kotmod.AggregateState
import io.kotmod.AggregateType
import io.kotmod.DomainEvent
import io.kotmod.InitialState
import io.kotmod.Outcome
import io.kotmod.accept
import io.kotmod.postgres.support.orderEventSerialization
import io.kotmod.reject
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder

@Serializable
sealed interface Order : AggregateState<Order, OrderCommand, OrderEvent, OrderRejection>

@Serializable
data class PendingOrder(
    val name: String,
) : Order {
    override suspend fun handle(command: OrderCommand): OrderOutcome =
        when (command) {
            is PlaceOrder -> reject(OrderAlreadyExists)
            ShipOrder -> ship()
            is CancelOrder -> cancel(command.reason)
            is DecideWith -> command.block(this)
        }
}

@Serializable
data class ShippedOrder(
    val name: String,
) : Order {
    override suspend fun handle(command: OrderCommand): OrderOutcome =
        when (command) {
            is PlaceOrder -> reject(OrderAlreadyExists)
            ShipOrder, is CancelOrder -> reject(OrderNotPending("ShippedOrder"))
            is DecideWith -> command.block(this)
        }
}

@Serializable
data class CancelledOrder(
    val name: String,
    val reason: String,
) : Order {
    override suspend fun handle(command: OrderCommand): OrderOutcome =
        when (command) {
            is PlaceOrder -> reject(OrderAlreadyExists)
            ShipOrder, is CancelOrder -> reject(OrderNotPending("CancelledOrder"))
            is DecideWith -> command.block(this)
        }
}

/** The order before it exists: only placing it is accepted. */
object NoOrder : InitialState<Order, OrderCommand, OrderEvent, OrderRejection> {
    override suspend fun handle(command: OrderCommand): OrderOutcome =
        when (command) {
            is PlaceOrder -> placeOrder(command.name)
            ShipOrder, is CancelOrder -> reject(OrderNotFound)
            is DecideWith -> command.block(null)
        }
}

sealed interface OrderCommand

data class PlaceOrder(
    val name: String,
) : OrderCommand

data object ShipOrder : OrderCommand

data class CancelOrder(
    val reason: String,
) : OrderCommand

/** Test-only: decides with [block], for scenarios such as a side effect between read and write. */
class DecideWith(
    val block: suspend (Order?) -> Outcome<Order, OrderEvent, OrderRejection>,
) : OrderCommand

@Serializable
sealed interface OrderRejection

@Serializable
data object OrderAlreadyExists : OrderRejection

@Serializable
data object OrderNotFound : OrderRejection

@Serializable
data class OrderNotPending(
    val actual: String,
) : OrderRejection

/** Serializes the order's state, for chained managers' state fingerprint. */
val orderStateSerializer: KSerializer<Order> = Order.serializer()

typealias OrderOutcome = Outcome<Order, OrderEvent, OrderRejection>

fun placeOrder(name: String): OrderOutcome = accept(PendingOrder(name), OrderPlaced(name))

fun PendingOrder.ship(): OrderOutcome = accept(ShippedOrder(name), OrderShipped(name))

fun PendingOrder.cancel(reason: String): OrderOutcome = accept(CancelledOrder(name, reason), OrderCancelled(name, reason))

sealed interface OrderEvent : DomainEvent

@Serializable
data class OrderPlaced(
    val name: String,
) : OrderEvent

@Serializable
data class OrderShipped(
    val name: String,
) : OrderEvent

@Serializable
data class OrderCancelled(
    val name: String,
    val reason: String,
) : OrderEvent

/** Serializes test commands as short strings, so the test aggregate can be a process manager target; DecideWith can't be. */
object TestOrderCommandSerializer : KSerializer<OrderCommand> {
    override val descriptor: SerialDescriptor = PrimitiveSerialDescriptor("io.kotmod.support.TestOrderCommand", PrimitiveKind.STRING)

    override fun serialize(
        encoder: Encoder,
        value: OrderCommand,
    ) = encoder.encodeString(
        when (value) {
            is PlaceOrder -> "place:${value.name}"
            ShipOrder -> "ship"
            is CancelOrder -> "cancel:${value.reason}"
            is DecideWith -> error("DecideWith holds a lambda and can't be serialized")
        },
    )

    override fun deserialize(decoder: Decoder): OrderCommand {
        val text = decoder.decodeString()
        return when {
            text == "ship" -> ShipOrder
            text.startsWith("place:") -> PlaceOrder(text.removePrefix("place:"))
            text.startsWith("cancel:") -> CancelOrder(text.removePrefix("cancel:"))
            else -> error("unknown test command $text")
        }
    }
}

fun testOrderKind(type: String = "Order"): AggregateKind<OrderCommand, OrderEvent, OrderRejection> =
    AggregateKind(AggregateType(type), TestOrderCommandSerializer, orderEventSerialization(), OrderRejection.serializer())

/** The test order kind, shared so requested commands compare equal. */
val testOrders: AggregateKind<OrderCommand, OrderEvent, OrderRejection> = testOrderKind()
