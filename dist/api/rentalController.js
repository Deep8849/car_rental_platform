import crypto from "crypto";
import { CarAvailabilityService } from "../services/carAvailabilityService.js";
import { EventProducer } from "../core/eventProducer.js";
import { EventType } from "../contract/eventTypes.js";
import { Kafka } from "kafkajs";
const kafka = new Kafka({
    clientId: "car-rental-app",
    brokers: ["localhost:9092"],
});
const availabilityService = new CarAvailabilityService();
const producer = new EventProducer(kafka);
export async function createRental(req, res) {
    const { vehicleId, userId, dailyRate } = req.body;
    if (!availabilityService.isCarAvailable(vehicleId)) {
        return res.status(400).json({ message: "Car is not available." });
    }
    const event = {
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
