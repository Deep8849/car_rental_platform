import { Kafka } from "kafkajs";
import { RentalConsumer } from "./services/rentalConsumer.js";
import { PaymentConsumer } from "./services/paymentConsumer.js";
import { NotificationConsumer } from "./services/notificationConsumer.js";
const kafka = new Kafka({
    clientId: "car-rental-platform",
    brokers: ["localhost:9092"]
});
async function start() {
    const rentalConsumer = new RentalConsumer(kafka);
    const paymentConsumer = new PaymentConsumer(kafka);
    const notificationConsumer = new NotificationConsumer(kafka);
    await rentalConsumer.start();
    await paymentConsumer.start();
    await notificationConsumer.start();
}
start().catch(error => {
    console.error("Failed to start RentalConsumer:", error);
    process.exit(1);
});
