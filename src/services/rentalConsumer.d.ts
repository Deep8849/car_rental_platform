import { Kafka } from "kafkajs";
import { BaseConsumer } from "../core/baseConsumer";
import { RentalEvent } from "../contract/domainEvents";
export declare class RentalConsumer extends BaseConsumer<RentalEvent> {
    constructor(kafka: Kafka);
    protected handleEvent(event: RentalEvent): Promise<void>;
    private handleRentalCreated;
    private handleRentalCompleted;
}
//# sourceMappingURL=rentalConsumer.d.ts.map