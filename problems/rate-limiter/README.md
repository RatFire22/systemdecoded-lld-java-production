# Rate Limiter — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive Simulator:** [Rate Limiter Low-Level Design (LLD) in Java](https://systemdecoded.in/articles/lld-rate-limiter/)
* **HLD Counterpart:** [Design a Distributed Rate Limiter (System Design)](https://systemdecoded.in/articles/design-distributed-rate-limiter/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Concurrency & Design Highlights
* `RateLimiterStrategy` implementations for Token Bucket, Leaky Bucket, and Sliding Window Counter.
* Lazy elapsed-time refill using a monotonic clock (`LongSupplier`) — zero background refill threads.
* Per-key synchronization so unrelated clients never contend (`RateLimiterConcurrencyTest`).
