import { EventProducer } from "./eventProducer.js";
export class BaseConsumer {
    constructor(kafka, topic, groupId) {
        this.kafka = kafka;
        this.topic = topic;
        this.groupId = groupId;
        this.consumer = kafka.consumer({ groupId });
        this.dlqProducer = new EventProducer(kafka);
    }
    async start() {
        await this.consumer.connect();
        await this.dlqProducer.connect();
        await this.consumer.subscribe({
            topic: this.topic,
            fromBeginning: false
        });
        await this.consumer.run({
            eachMessage: async ({ message }) => {
                if (!message.value)
                    return;
                try {
                    const parsedEvent = this.parseMessage(message.value.toString());
                    await this.handleEvent(parsedEvent);
                }
                catch (error) {
                    this.handleError(error, message.value.toString());
                }
            }
        });
        this.registerShutdownHooks();
    }
    parseMessage(raw) {
        return JSON.parse(raw);
    }
    async handleError(error, rawPayload) {
        console.error("Error processing message:", {
            error,
            rawPayload
        });
        const deadLetterEvent = {
            eventId: crypto.randomUUID(),
            // eventType: EventType.DEAD_LETTER,
            occurredAt: new Date().toISOString(),
            // version: 1,
            originalTopic: this.topic,
            rawPayload,
            errorMessage: error instanceof Error ? error.message : "Unknown error"
        };
        await this.dlqProducer.emit("dead_letter_events", deadLetterEvent);
    }
    registerShutdownHooks() {
        const shutdown = async () => {
            console.log("Shutting down consumer...");
            await this.consumer.disconnect();
            process.exit(0);
        };
        // process.on("SIGINT", shutdown);
        // process.on("SIGTERM", shutdown);
    }
}
