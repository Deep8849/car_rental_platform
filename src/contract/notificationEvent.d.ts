import { BaseEvent } from "./baseEvent";
import { EventType } from "./eventTypes";
export type NotificationChannel = "EMAIL" | "SMS";
export interface NotificationEvent extends BaseEvent {
    eventType: EventType.SEND_NOTIFICATION;
    userId: string;
    channel: NotificationChannel;
    message: string;
}
