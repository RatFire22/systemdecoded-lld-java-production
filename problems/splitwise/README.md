# Splitwise Expense Sharing — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive Debt-Graph Simulator:** [Splitwise Low-Level Design (LLD) in Java](https://systemdecoded.in/articles/lld-splitwise/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Concurrency & Design Highlights
* Integer minor-unit (`long` cents) arithmetic with `EqualSplitStrategy`, `ExactSplitStrategy`, and `PercentageSplitStrategy` — zero floating-point drift.
* `Ledger` guarded by `ReentrantReadWriteLock` with idempotent settlement keys (`recordSettlement`).
* Greedy min-cash-flow debt simplification preserving the global zero-sum invariant under 64 concurrent threads (`SplitwiseConcurrencyTest`).
