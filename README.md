# SystemDecoded — Production Java Low-Level Design (LLD)

[![Java 21 CI](https://github.com/RatFire22/systemdecoded-lld-java-production/actions/workflows/ci.yml/badge.svg)](https://github.com/RatFire22/systemdecoded-lld-java-production/actions/workflows/ci.yml)

**All 17 Low-Level Design (LLD) case studies from [SystemDecoded](https://systemdecoded.in/low-level-design/) — implemented in compilable Java 21 with deterministic JUnit 5 concurrency stress tests (up to 64 concurrent threads), UML walkthroughs, and interactive browser simulators.**

Built by [Vishwajeet Gupta](https://systemdecoded.in/about/) — *no toy single-threaded code, no global `synchronized` bottlenecks, and zero paywalls.*

---

## All 17 Implemented LLD Case Studies

| # | Problem | Key Patterns & Concurrency Invariants | Interactive Guide & UML | Source & JUnit 5 Tests |
| :- | :--- | :--- | :--- | :--- |
| 1 | **Vending Machine** | State pattern, backtracking change-maker, escrow refund | [Vending Machine LLD](https://systemdecoded.in/articles/lld-vending-machine/) | [Source](src/main/java/in/systemdecoded/lld/vendingmachine/VendingMachineDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/vendingmachine/VendingMachineTest.java) |
| 2 | **ATM System** | State machine, two-phase bank hold/commit, outbox settlement | [ATM System LLD](https://systemdecoded.in/articles/lld-atm/) | [Source](src/main/java/in/systemdecoded/lld/atm/ATM.java) · [Tests](src/test/java/in/systemdecoded/lld/atm/AtmConcurrencyTest.java) |
| 3 | **Splitwise Expense Sharing** | `ReentrantReadWriteLock`, idempotent settlements, zero-sum graph | [Splitwise LLD](https://systemdecoded.in/articles/lld-splitwise/) | [Source](src/main/java/in/systemdecoded/lld/splitwise/SplitwiseDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/splitwise/SplitwiseConcurrencyTest.java) |
| 4 | **In-Memory File System** | Composite tree, inode-ordered parent locking, atomic byte quota | [In-Memory File System LLD](https://systemdecoded.in/articles/lld-file-system/) | [Source](src/main/java/in/systemdecoded/lld/filesystem/FileSystemDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/filesystem/FileSystemConcurrencyTest.java) |
| 5 | **Search Autocomplete (Trie)** | Trie + top-K ranking strategy, thread-safe snapshot reads | [Search Autocomplete LLD](https://systemdecoded.in/articles/lld-search-autocomplete/) | [Source](src/main/java/in/systemdecoded/lld/autocomplete/SearchAutocompleteDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/autocomplete/SearchAutocompleteConcurrencyTest.java) |
| 6 | **Parking Lot System** | Strategy + Factory, per-spot atomic claim, duplicate-plate guard | [Parking Lot LLD](https://systemdecoded.in/articles/lld-parking-lot/) | [Source](src/main/java/in/systemdecoded/lld/parkinglot/ParkingLotDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/parkinglot/ParkingLotConcurrencyTest.java) |
| 7 | **Movie Ticket Booking** | Show-level locking, TTL seat holds, surge pricing, gateway charge | [Movie Ticket Booking LLD](https://systemdecoded.in/articles/lld-movie-ticket/) | [Source](src/main/java/in/systemdecoded/lld/movieticket/MovieTicketDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/movieticket/MovieTicketConcurrencyTest.java) |
| 8 | **Rate Limiter** | Token Bucket, Leaky Bucket, Sliding Window with lazy refill | [Rate Limiter LLD](https://systemdecoded.in/articles/lld-rate-limiter/) | [Source](src/main/java/in/systemdecoded/lld/ratelimiter/RateLimiterDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/ratelimiter/RateLimiterConcurrencyTest.java) |
| 9 | **LRU & LFU Cache** | O(1) DLL + HashMap, EvictionPolicy strategy, lock-striped cache | [LRU & LFU Cache LLD](https://systemdecoded.in/articles/lld-lru-lfu-cache/) | [Source](src/main/java/in/systemdecoded/lld/cache/CacheDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/cache/CacheConcurrencyTest.java) |
| 10 | **Traffic Control System** | Single-writer executor, Observer sensors, mutual-exclusion safety | [Traffic Control LLD](https://systemdecoded.in/articles/lld-traffic-control/) | [Source](src/main/java/in/systemdecoded/lld/trafficcontrol/TrafficControlDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/trafficcontrol/TrafficControlConcurrencyTest.java) |
| 11 | **Elevator System** | LOOK scheduling (`StopManager`), State lifecycle, Strategy dispatch | [Elevator System LLD](https://systemdecoded.in/articles/lld-elevator-system/) | [Source](src/main/java/in/systemdecoded/lld/elevator/ElevatorSystemDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/elevator/ElevatorSystemConcurrencyTest.java) |
| 12 | **In-Memory Task Scheduler** | `TreeSet` delay min-heap, `Condition.awaitNanos`, fixed-rate/delay | [Task Scheduler LLD](https://systemdecoded.in/articles/lld-task-scheduler/) | [Source](src/main/java/in/systemdecoded/lld/taskscheduler/TaskSchedulerDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/taskscheduler/TaskSchedulerConcurrencyTest.java) |
| 13 | **Logger Framework** | Chain of Responsibility, dual-lane async appender, dedup filter | [Logger Framework LLD](https://systemdecoded.in/articles/lld-log-framework/) | [Source](src/main/java/in/systemdecoded/lld/logger/LoggerDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/logger/LoggerConcurrencyTest.java) |
| 14 | **Digital Wallet System** | Double-entry ledger, ordered wallet locking, lease idempotency | [Digital Wallet LLD](https://systemdecoded.in/articles/lld-digital-wallet/) | [Source](src/main/java/in/systemdecoded/lld/wallet/DigitalWalletDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/wallet/DigitalWalletConcurrencyTest.java) |
| 15 | **Ride-Hailing Service** | Spatial grid index, atomic CAS driver claim, idempotent dispatch | [Ride-Hailing LLD](https://systemdecoded.in/articles/lld-ride-hailing/) | [Source](src/main/java/in/systemdecoded/lld/ridehailing/RideHailingDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/ridehailing/RideHailingConcurrencyTest.java) |
| 16 | **Stock Brokerage System** | Price-time order book, self-trade guard, ordered account locking | [Stock Brokerage LLD](https://systemdecoded.in/articles/lld-stock-brokerage/) | [Source](src/main/java/in/systemdecoded/lld/stockbrokerage/StockBrokerageDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/stockbrokerage/StockBrokerageConcurrencyTest.java) |
| 17 | **In-Memory Kafka Queue** | Lock-free CAS partition log, group rebalance, generation fencing | [Message Queue LLD](https://systemdecoded.in/articles/lld-message-queue/) | [Source](src/main/java/in/systemdecoded/lld/messagequeue/MessageQueueDemo.java) · [Tests](src/test/java/in/systemdecoded/lld/messagequeue/MessageQueueConcurrencyTest.java) |

---

## Running Locally

Requires **Java 21+** and **Maven 3.9+**:

```bash
mvn test
```

---

## Explore More on SystemDecoded

* [Low-Level Design (LLD) Interview Roadmap & Java Sheet](https://systemdecoded.in/low-level-design/)
* [Java Concurrency & Multithreading Production Roadmap](https://systemdecoded.in/java-concurrency/)
* [Interactive Systems & Concurrency Simulators Hub (85 Labs)](https://systemdecoded.in/simulators/)
* [System Design (HLD) Interview Guide](https://systemdecoded.in/system-design/)
