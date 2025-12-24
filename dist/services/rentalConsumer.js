import { BaseConsumer } from "../core/baseConsumer.js";
import { EventType } from "../contract/eventTypes.js";
import { EventProducer } from "../core/eventProducer.js";
export class RentalConsumer extends BaseConsumer {
    constructor(kafka) {
        super(kafka, "rental_events", "rental-service-group");
        this.producer = new EventProducer(kafka);
    }
    async start() {
        await this.producer.connect();
        await super.start();
    }
    async handleEvent(event) {
        switch (event.eventType) {
            case EventType.RENTAL_CREATED:
                await this.handleRentalCreated(event);
                break;
            case EventType.RENTAL_COMPLETED:
                await this.handleRentalCompleted(event);
                break;
            default:
                console.warn("Unhandled rental event:", event);
        }
    }
    async handleRentalCreated(event) {
        console.log(" Rental created:", {
            rentalId: event.rentalId,
            vehicleId: event.vehicleId,
            dailyRate: event.dailyRate
        });
        const paymentRequest = {
            eventId: crypto.randomUUID(),
            eventType: EventType.PAYMENT_REQUESTED,
            occurredAt: new Date().toISOString(),
            version: 1,
            rentalId: event.rentalId,
            userId: event.userId,
            amount: event.dailyRate,
            currency: "INR"
        };
        await this.producer.emit("payment_events", paymentRequest);
        console.log(" PAYMENT_REQUESTED emitted for rental:", event.rentalId);
    }
    async handleRentalCompleted(event) {
        console.log(" Rental completed:", {
            rentalId: event.rentalId,
            duration: event.totalDurationHours
        });
    }
}
