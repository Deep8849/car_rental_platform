import { Kafka, Consumer } from "kafkajs";
import { EventProducer } from "./eventProducer.js";
import { DeadLetterEvent } from "../contract/deadLatterEvent.js";
import { EventType } from "../contract/eventTypes.js";


export abstract class BaseConsumer<T> {
  protected readonly kafka: Kafka;
  protected readonly consumer: Consumer;
  protected readonly topic: string;
  protected readonly groupId: string;
  protected readonly dlqProducer: EventProducer;


  constructor(
    kafka: Kafka,
    topic: string,
    groupId: string
  ) {
    this.kafka = kafka;
    this.topic = topic;
    this.groupId = groupId;

    this.consumer = kafka.consumer({ groupId });
    this.dlqProducer = new EventProducer(kafka);
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.dlqProducer.connect();

    await this.consumer.subscribe({
      topic: this.topic,
      fromBeginning: false
    });

    await this.consumer.run({
      eachMessage: async ({ message }) => {
        if (!message.value) return;

        try {
          const parsedEvent = this.parseMessage(message.value.toString());
          await this.handleEvent(parsedEvent);
        } catch (error) {
          this.handleError(error, message.value.toString());
        }
      }
    });

    this.registerShutdownHooks();
  }

  protected parseMessage(raw: string): T {
    return JSON.parse(raw) as T;
  }

  protected abstract handleEvent(event: T): Promise<void>;

  protected async handleError(error: unknown, rawPayload: string): Promise<void> {
    console.error("Error processing message:", {
      error,
      rawPayload
    });

    const deadLetterEvent: DeadLetterEvent = {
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

  private registerShutdownHooks(): void {
    const shutdown = async () => {
      console.log("Shutting down consumer...");
      await this.consumer.disconnect();
      process.exit(0);
    };

    // process.on("SIGINT", shutdown);
    // process.on("SIGTERM", shutdown);
  }
} 