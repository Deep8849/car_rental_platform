import { BaseEvent } from "./baseEvent";
import { EventType } from "./eventTypes";
export interface PaymentRequestEvent extends BaseEvent {
    eventType: EventType.PAYMENT_REQUESTED;
    rentalId: string;
    userId: string;
    amount: number;
    currency: "INR" | "USD";
}
export interface PaymentSuccessEvent extends BaseEvent {
    eventType: EventType.PAYMENT_SUCCESS;
    rentalId: string;
    transactionId: string;
    amount: number;
}
export interface PaymentFailedEvent extends BaseEvent {
    eventType: EventType.PAYMENT_FAILED;
    rentalId: string;
    reason: string;
}
//# sourceMappingURL=paymentEvent.d.ts.map