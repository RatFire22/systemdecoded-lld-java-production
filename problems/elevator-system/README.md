# Elevator System — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive LOOK Simulator:** [Elevator System Low-Level Design (LLD) in Java](https://systemdecoded.in/articles/lld-elevator-system/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Concurrency & Design Highlights
* `StopManager` implements LOOK scheduling with directional up/down stop buckets and starvation-free reversal.
* `CarState` (`IdleState`, `MovingState`, `MaintenanceState`) enforces legal transitions under concurrent calls.
* `NearestCarStrategy` dispatches hall calls across active cars without blocking movement loops.
* Verified under 64 concurrent hall-call threads in `ElevatorSystemConcurrencyTest`.
