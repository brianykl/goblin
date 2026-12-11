# goblin

**A small, mischievous bug hunter for distributed application stacks.**

goblin sits between your app and its dependencies, fires concurrent workloads at it, injects seeded network faults, checks invariants against your real database, and shrinks any failure to a minimal reproduction an agent can read.

> Jepsen for application stacks. One binary. Built for agents.

```
$ goblin run scenarios/buy_race.toml --runs 50
seed 8172 ✗ invariant sold_qty_le_listed_qty: listing L-123 qty=1 sold=2

$ goblin shrink runs/2026-12-11T14-02-11/8172
minimal repro: 2 buyers + postgres latency 280ms on conn 3 (reproduces 9/10)
replay: goblin replay runs/2026-12-11T14-02-11/8172
```

**Status:** pre-alpha. Nothing above works yet. This is a learn-Rust-and-distributed-systems project being built in the open. See [`ROADMAP.md`](ROADMAP.md).

## Why

Most real distributed bugs are not exotic. They are oversells, double sends, retries that run twice, "the commit landed but the client saw an error", and state machines that strand halfway. They hide in timing at service boundaries and show up in production.

The tools that find them are either heavy (Jepsen, Antithesis), fault-only with no correctness checking (Toxiproxy), or need Kubernetes (Chaos Mesh). goblin aims to be the lightweight one: point it at a local stack, describe a race in a TOML file, and get a reproducible failure back.

## How it works

1. **Proxy:** goblin listens in front of each dependency (Postgres, Redis, a queue, a third-party mock) and forwards traffic.
2. **Faults:** a seeded plan adds latency, stalls, resets and cuts to specific connections.
3. **Workload:** a scenario fires concurrent requests at the app.
4. **History:** every request, response and fault decision is recorded.
5. **Check:** invariants (SQL that returns violating rows, plus built-in history checks) decide pass or fail.
6. **Shrink:** failing runs are reduced to the fewest actors and faults that still fail.
7. **Report:** compact JSON for agents, a readable story for humans.

Design details: [`docs/DESIGN.md`](docs/DESIGN.md).

## Principles

- Seed every random choice.
- Record everything.
- JSON first, human second.
- One binary, no required infrastructure.
- Honest about reproducibility: "reproduces 9/10", never "deterministic".

## License

TBD (likely MIT OR Apache-2.0).
