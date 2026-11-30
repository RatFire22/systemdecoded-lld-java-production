# Parking Lot System — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive Simulator:** [Parking Lot System LLD in Java](https://systemdecoded.in/articles/lld-parking-lot/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Concurrency & Design Highlights
* Multi-entrance level ordering via `SpotAllocationStrategy` (`NearestFirstAllocationStrategy`).
* Thread-safe spot claiming and release per `Level` without holding a global lot-wide lock.
* Duplicate active license-plate rejection and idempotent ticket closure (`closeIfOpen`).
* Verified under 64 concurrent threads in `ParkingLotConcurrencyTest`.
