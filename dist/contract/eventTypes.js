export var EventType;
(function (EventType) {
    EventType["RENTAL_CREATED"] = "RENTAL_CREATED";
    EventType["RENTAL_COMPLETED"] = "RENTAL_COMPLETED";
    EventType["PAYMENT_REQUESTED"] = "PAYMENT_REQUESTED";
    EventType["PAYMENT_SUCCESS"] = "PAYMENT_SUCCESS";
    EventType["PAYMENT_FAILED"] = "PAYMENT_FAILED";
    EventType["SEND_NOTIFICATION"] = "SEND_NOTIFICATION";
    EventType["DEAD_LETTER"] = "DEAD_LETTER";
})(EventType || (EventType = {}));
