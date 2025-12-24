export class EventProducer {
    constructor(kafka) {
        this.producer = kafka.producer();
    }
    async connect() {
        await this.producer.connect();
    }
    async emit(topic, event) {
        await this.producer.send({
            topic,
            messages: [
                { value: JSON.stringify(event) }
            ]
        });
    }
}
