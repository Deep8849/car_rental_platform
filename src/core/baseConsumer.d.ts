import { Kafka, Consumer } from "kafkajs";
export declare abstract class BaseConsumer<T> {
    protected readonly kafka: Kafka;
    protected readonly consumer: Consumer;
    protected readonly topic: string;
    protected readonly groupId: string;
    constructor(kafka: Kafka, topic: string, groupId: string);
    start(): Promise<void>;
    protected parseMessage(raw: string): T;
    protected abstract handleEvent(event: T): Promise<void>;
    protected handleError(error: unknown, rawPayload: string): void;
    private registerShutdownHooks;
}
//# sourceMappingURL=baseConsumer.d.ts.map