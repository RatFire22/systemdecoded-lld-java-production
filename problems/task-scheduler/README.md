# In-Memory Task Scheduler — Low-Level Design (Java 21)

* **Full Walkthrough, UML Class Diagram & Interactive Simulator:** [Read on SystemDecoded](https://systemdecoded.in/articles/lld-task-scheduler/)
* **Full LLD Roadmap:** [SystemDecoded Java LLD Sheet](https://systemdecoded.in/low-level-design/)

## Design & Concurrency Highlights
Delay min-heap with Condition.awaitNanos preemption and fixed-rate/fixed-delay policies.
