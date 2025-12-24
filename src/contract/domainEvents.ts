import { RentalCreatedEvent, RentalCompletedEvent } from "./rentalEvent.js";
import {
  PaymentRequestEvent,
  PaymentSuccessEvent,
  PaymentFailedEvent
} from "./paymentEvent";
import { NotificationEvent } from "./notificationEvent";

export type RentalEvent =
  | RentalCreatedEvent
  | RentalCompletedEvent;

export type PaymentEvent =
  | PaymentRequestEvent
  | PaymentSuccessEvent
  | PaymentFailedEvent;

export type DomainEvent =
  | RentalEvent
  | PaymentEvent
  | NotificationEvent;
