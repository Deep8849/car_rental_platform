import { Kafka } from "kafkajs";
import { BaseConsumer } from "../core/baseConsumer.js";
import { EventProducer } from "../core/eventProducer.js";
import { EventType } from "../contract/eventTypes.js";
import { NotificationEvent } from "../contract/notificationEvent.js";
import {
  PaymentSuccessEvent,
  PaymentFailedEvent
} from "../contract/paymentEvent.js";

type NotificationTriggerEvent =
  | PaymentSuccessEvent
  | PaymentFailedEvent;

export class NotificationConsumer extends BaseConsumer<NotificationTriggerEvent> {
  private producer: EventProducer;

  constructor(kafka: Kafka) {
    super(kafka, "payment_events", "notification-service-group");
    this.producer = new EventProducer(kafka);
  }

  async start(): Promise<void> {
    await this.producer.connect();
    await super.start();
  }

  protected async handleEvent(event: NotificationTriggerEvent): Promise<void> {
    switch (event.eventType) {
      case EventType.PAYMENT_SUCCESS:
        await this.handlePaymentSuccess(event);
        break;

      case EventType.PAYMENT_FAILED:
        await this.handlePaymentFailure(event);
        break;

      default:
        // ignore other events
        break;
    }
  }

  private async handlePaymentSuccess(event: PaymentSuccessEvent): Promise<void> {
    const notification: NotificationEvent = {
      eventId: crypto.randomUUID(),
      eventType: EventType.SEND_NOTIFICATION,
      occurredAt: new Date().toISOString(),
      version: 1,

      userId: "UNKNOWN",
      channel: "EMAIL",
      message: `Payment successful for rental ${event.rentalId}. Transaction ID: ${event.transactionId}`
    };

    await this.producer.emit("notification_events", notification);

    console.log(" Notification sent (PAYMENT_SUCCESS):", event.rentalId);
  }

  private async handlePaymentFailure(event: PaymentFailedEvent): Promise<void> {
    const notification: NotificationEvent = {
      eventId: crypto.randomUUID(),
      eventType: EventType.SEND_NOTIFICATION,
      occurredAt: new Date().toISOString(),
      version: 1,

      userId: "UNKNOWN",
      channel: "SMS",
      message: `Payment failed for rental ${event.rentalId}. Reason: ${event.reason}`
    };

    await this.producer.emit("notification_events", notification);

    console.log(" Notification sent (PAYMENT_FAILED):", event.rentalId);
  }
}
