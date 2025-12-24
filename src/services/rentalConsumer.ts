import { Kafka } from "kafkajs";
import { BaseConsumer } from "../core/baseConsumer.js";
import { RentalEvent } from "../contract/domainEvents.js";
import { EventType } from "../contract/eventTypes.js";
import { EventProducer } from "../core/eventProducer.js";
import { PaymentRequestEvent } from "../contract/paymentEvent.js";

export class RentalConsumer extends BaseConsumer<RentalEvent> {
   private producer : EventProducer;
  constructor(kafka: Kafka) {
    super(kafka, "rental_events", "rental-service-group");
    this.producer = new EventProducer(kafka);
  }

  async start(): Promise<void> {
    await this.producer.connect();
    await super.start();
  }

  protected async handleEvent(event: RentalEvent): Promise<void> {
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

  private async handleRentalCreated(event: Extract<RentalEvent, { eventType: EventType.RENTAL_CREATED }>) {
    console.log(" Rental created:", {
      rentalId: event.rentalId,
      vehicleId: event.vehicleId,
      dailyRate: event.dailyRate
    });

    const paymentRequest: PaymentRequestEvent = {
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

  private async handleRentalCompleted(event: Extract<RentalEvent, { eventType: EventType.RENTAL_COMPLETED }>) {
    console.log(" Rental completed:", {
      rentalId: event.rentalId,
      duration: event.totalDurationHours
    });
  }
}