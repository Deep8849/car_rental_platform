import { Kafka, Producer } from "kafkajs";

export class EventProducer {
    private producer : Producer;

    constructor(kafka: Kafka) {
        this.producer = kafka.producer();
    }

    async connect(): Promise<void> {
        await this.producer.connect();
    }
    
    async emit(topic: string, event: object): Promise<void> {
        await this.producer.send({
            topic,
            messages: [
                { value: JSON.stringify(event) }
            ]
        });
    }

}
