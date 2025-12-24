import { BaseEvent } from "./baseEvent";
import { EventType } from "./eventTypes";
export interface RentalCreatedEvent extends BaseEvent {
    eventType: EventType.RENTAL_CREATED;
    rentalId: string;
    vehicleId: string;
    userId: string;
    startTime: string;
    expectedEndTime: string;
    dailyRate: number;
}
export interface RentalCompletedEvent extends BaseEvent {
    eventType: EventType.RENTAL_COMPLETED;
    rentalId: string;
    actualEndTime: string;
    totalDurationHours: number;
}
//# sourceMappingURL=rentalEvent.d.ts.map