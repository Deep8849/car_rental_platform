import { BaseConsumer } from "../core/baseConsumer.js";
import { EventProducer } from "../core/eventProducer.js";
import { EventType } from "../contract/eventTypes.js";
export class PaymentConsumer extends BaseConsumer {
    constructor(kafka) {
        super(kafka, "payment_events", "payment-service-group");
        this.producer = new EventProducer(kafka);
    }
    async start() {
        await this.producer.connect();
        await super.start();
    }
    async handleEvent(event) {
        switch (event.eventType) {
            case EventType.PAYMENT_REQUESTED:
                await this.handlePaymentRequested(event);
                break;
            case EventType.PAYMENT_SUCCESS:
                console.log(" Payment success acknowledged:", event.rentalId);
                break;
            case EventType.PAYMENT_FAILED:
                console.log(" Payment failure acknowledged:", event.rentalId);
                break;
            default:
                console.warn("Unhandled payment event:", event);
        }
    }
    async handlePaymentRequested(event) {
        console.log(" Processing payment for rental:", event.rentalId);
        const paymentSucceeded = Math.random() > 0.3;
        if (paymentSucceeded) {
            await this.emitPaymentSuccess(event);
        }
        else {
            await this.emitPaymentFailure(event);
        }
    }
    async emitPaymentSuccess(event) {
        const successEvent = {
            eventId: crypto.randomUUID(),
            eventType: EventType.PAYMENT_SUCCESS,
            occurredAt: new Date().toISOString(),
            version: 1,
            rentalId: event.rentalId,
            transactionId: "TXN-" + Math.floor(Math.random() * 100000),
            amount: event.amount
        };
        await this.producer.emit("payment_events", successEvent);
        console.log(" PAYMENT_SUCCESS emitted:", event.rentalId);
    }
    async emitPaymentFailure(event) {
        const failedEvent = {
            eventId: crypto.randomUUID(),
            eventType: EventType.PAYMENT_FAILED,
            occurredAt: new Date().toISOString(),
            version: 1,
            rentalId: event.rentalId,
            reason: "Insufficient balance"
        };
        await this.producer.emit("payment_events", failedEvent);
        console.log(" PAYMENT_FAILED emitted:", event.rentalId);
    }
}
