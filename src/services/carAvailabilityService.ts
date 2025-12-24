export class CarAvailabilityService {
    
    private availableCars: Set<string> = new Set(["S-200", "S-500", "S-700"]);

    isCarAvailable(vehicleId: string): boolean {
        return this.availableCars.has(vehicleId);
    }

    markCarAsRented(vehicleId: string): void {
        this.availableCars.delete(vehicleId);
    }   
}