import crypto from "crypto";
import { Request, Response } from "express";
import { CarAvailabilityService } from "../services/carAvailabilityService.js";
import { EventProducer } from "../core/eventProducer.js";
import { EventType } from "../contract/eventTypes.js";
import { RentalCreatedEvent } from "../contract/rentalEvent.js";
import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "car-rental-app",
  brokers: ["localhost:9092"],
});

const availabilityService = new CarAvailabilityService();
const producer = new EventProducer(kafka);

interface CreateRentalRequestBody {
    vehicleId: string;
    userId: string;
    dailyRate: number;
}

export async function createRental(
  req: Request<{}, {}, CreateRentalRequestBody>,
  res: Response
): Promise<Response> {
  const { vehicleId, userId, dailyRate } = req.body;

if (!availabilityService.isCarAvailable(vehicleId)) {
    return res.status(400).json({ message: "Car is not available." });
}

const event: RentalCreatedEvent = {
    eventId: crypto.randomUUID(),
    eventType: EventType.RENTAL_CREATED,
    occurredAt: new Date().toISOString(),
    version: 1,
    rentalId: crypto.randomUUID(),
    vehicleId,
    userId,
    startTime: new Date().toISOString(),
    expectedEndTime: "",
    dailyRate
};

await producer.emit("rental_events", event);

availabilityService.markCarAsRented(vehicleId);

return res.status(201).json({
    message: "Rental created successfully",
    rentalId: event.rentalId
  });

}

