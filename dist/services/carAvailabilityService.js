export class CarAvailabilityService {
    constructor() {
        this.availableCars = new Set(["S-200", "S-500", "S-700"]);
    }
    isCarAvailable(vehicleId) {
        return this.availableCars.has(vehicleId);
    }
    markCarAsRented(vehicleId) {
        this.availableCars.delete(vehicleId);
    }
}
