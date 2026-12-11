# Reading

Read alongside the milestones; each section says when it pays off. You don't need to finish any book before starting.

Check items off as you go. Add a one-line takeaway next to anything that changed how you think.

## Before M1

- [ ] **Will Wilson, "Testing Distributed Systems w/ Deterministic Simulation"** (Strange Loop 2014, YouTube). The origin of this whole approach.
- [ ] **One Jepsen analysis**, end to end (jepsen.io/analyses). Watch how workload, faults and checker fit together.
- [ ] **tokio tutorial** through mini-redis (tokio.rs/tokio/tutorial).

## Before M2 (faults)

- [ ] **Toxiproxy README** (github.com/Shopify/toxiproxy). The fault-proxy model goblin starts from: "toxics", directions, per-connection behavior.
- [ ] **DDIA ch. 8, "The Trouble with Distributed Systems"**. Unreliable networks, unreliable clocks, partial failure. This chapter tells you which faults matter.
- [ ] **Yuan et al., "Simple Testing Can Prevent Most Critical Failures"** (OSDI 2014). Most catastrophic failures come from mishandled errors, which is why a lightweight tool can still catch a lot.

## Before M3–M4 (workloads, invariants)

- [ ] **Tyler Treat, "You Cannot Have Exactly-Once Delivery"**. Every retry path is at-least-once.
- [ ] **Pat Helland, "Idempotence Is Not a Medical Condition"** and **"Life Beyond Distributed Transactions"**.
- [ ] **Brandur Leach** (brandur.org): the posts on idempotency keys and on transactionally staged job drains in Postgres.
- [ ] **DDIA ch. 7, "Transactions"**: lost updates, write skew, phantoms. These are the anomalies your invariants will catch.

## Before M5–M6 (replay, shrinking)

- [ ] **Andreas Zeller, "Simplifying and Isolating Failure-Inducing Input"** (delta debugging, IEEE TSE 2002).
- [ ] **Hypothesis docs** on shrinking and stateful testing, plus David MacIver's writing on test-case reduction.
- [ ] **proptest book** (docs.rs/proptest / the proptest book), since you'll use it to test the shrinker itself.

## Before M7 (MCP)

- [ ] **Model Context Protocol spec** (modelcontextprotocol.io): tools, JSON-RPC over stdio.

## Before M8 (Postgres-aware faults)

- [ ] **PostgreSQL docs, "Frontend/Backend Protocol"** chapter: message flow, simple vs extended query, how `COMMIT` travels.
- [ ] **DDIA ch. 9, "Consistency and Consensus"**: linearizability, ordering.

## Checkers (when you go beyond SQL invariants)

- [ ] **Kingsbury & Alvaro, "Elle: Inferring Isolation Anomalies from Experimental Observations"** (VLDB 2020).
- [ ] **Adya's thesis / "Generalized Isolation Level Definitions"** (Adya, Liskov, O'Neil, ICDE 2000). The G0/G1/G2 anomaly vocabulary Elle uses.

## Stretch (M11+)

- [ ] **Burckhardt et al., "A Randomized Scheduler with Probabilistic Guarantees of Finding Bugs"** (PCT, ASPLOS 2010). The basis for interleaving steering.
- [ ] **TigerBeetle VOPR posts** and **the Antithesis blog**. How serious teams search for faults.
- [ ] **O'Callahan et al., "Engineering Record and Replay for Deployability"** (rr, USENIX ATC 2017) and the **Hermit / Reverie** repos (facebookexperimental), for the deterministic-time idea.
- [ ] **Lamport, "Time, Clocks, and the Ordering of Events in a Distributed System"** (1978).

## Rust, ongoing

- *The Rust Programming Language*, as needed per milestone (the roadmap table lists which concepts each milestone forces)
- Jon Gjengset, *Rust for Rustaceans*, after M3
- Jon Gjengset's "Crust of Rust" streams; his Gossip Glomers stream in Rust is a good companion
