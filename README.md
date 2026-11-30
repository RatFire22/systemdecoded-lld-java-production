# SystemDecoded — Production Java Low-Level Design (LLD)

[![Java 21 CI](https://github.com/RatFire22/systemdecoded-lld-java-production/actions/workflows/ci.yml/badge.svg)](https://github.com/RatFire22/systemdecoded-lld-java-production/actions/workflows/ci.yml)

**Compilable Java 21+ Low-Level Design (LLD) implementations paired with deterministic JUnit 5 concurrency stress tests (64 threads), UML walkthroughs, and interactive browser simulators.**

Built by [Vishwajeet Gupta](https://systemdecoded.in/about/) for [SystemDecoded](https://systemdecoded.in/low-level-design/) — *no toy single-threaded code, no global `synchronized` bottlenecks, and zero paywalls.*

---

## Implemented Case Studies & Concurrency Guarantees

| # | Problem | Key Patterns & Concurrency Invariants | Interactive Guide & UML | Source & 64-Thread Stress Tests |
| :- | :--- | :--- | :--- | :--- |
| 1 | **Parking Lot System** | Strategy + Factory, per-spot atomic claim, duplicate-plate rejection | [Parking Lot LLD Guide](https://systemdecoded.in/articles/lld-parking-lot/) | [Source](src/main/java/in/systemdecoded/lld/parkinglot/ParkingLotDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/parkinglot/ParkingLotConcurrencyTest.java) |
| 2 | **Elevator System** | LOOK scheduling (`StopManager`), State lifecycle, Strategy dispatch | [Elevator System LLD Guide](https://systemdecoded.in/articles/lld-elevator-system/) | [Source](src/main/java/in/systemdecoded/lld/elevator/ElevatorSystemDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/elevator/ElevatorSystemConcurrencyTest.java) |
| 3 | **Splitwise Expense Sharing** | `ReentrantReadWriteLock`, idempotent settlements, min-cash-flow graph, zero-sum invariant | [Splitwise LLD Guide](https://systemdecoded.in/articles/lld-splitwise/) | [Source](src/main/java/in/systemdecoded/lld/splitwise/SplitwiseDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/splitwise/SplitwiseConcurrencyTest.java) |
| 4 | **Digital Wallet System** | Double-entry ledger, ordered wallet locking (deadlock-free), lease-based idempotency | [Digital Wallet LLD Guide](https://systemdecoded.in/articles/lld-digital-wallet/) | [Source](src/main/java/in/systemdecoded/lld/wallet/DigitalWalletDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/wallet/DigitalWalletConcurrencyTest.java) |
| 5 | **Rate Limiter** | Token Bucket, Leaky Bucket & Sliding Window Counter with lazy refill & per-key atomicity | [Rate Limiter LLD Guide](https://systemdecoded.in/articles/lld-rate-limiter/) | [Source](src/main/java/in/systemdecoded/lld/ratelimiter/RateLimiterDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/ratelimiter/RateLimiterConcurrencyTest.java) |

---

## Running Locally

Requires **Java 21+** and **Maven 3.9+**:

```bash
mvn test
```

---

## Explore All 17 LLD Case Studies & 85 Interactive Simulators

* [Low-Level Design (LLD) Interview Roadmap & Java Sheet](https://systemdecoded.in/low-level-design/)
* [Java Concurrency & Multithreading Production Roadmap](https://systemdecoded.in/java-concurrency/)
* [Interactive Systems & Concurrency Simulators Hub](https://systemdecoded.in/simulators/)
* [System Design (HLD) Interview Guide](https://systemdecoded.in/system-design/)
