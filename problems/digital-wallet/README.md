# Digital Wallet System — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive Ledger Simulator:** [Digital Wallet System LLD in Java](https://systemdecoded.in/articles/lld-digital-wallet/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Concurrency & Design Highlights
* Double-entry `LedgerEntry` (`DEBIT` / `CREDIT`) with strict money conservation across batch transfers.
* Deadlock-free multi-wallet transfers via deterministic sorted lock acquisition (`resolveSortedDistinctWallets`).
* Lease-based `IdempotencyStore` preventing double-debits under concurrent retries (`DigitalWalletConcurrencyTest`).
