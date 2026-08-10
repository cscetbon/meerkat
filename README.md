# meerkat

![meerkat](./assets/meerkat-banner.png)

**meerkat** is a streaming, incremental graph pattern matching engine built on
top of [SurrealDB](https://surrealdb.com). It ingests data as a stream of
vertices and edges, builds a labeled property graph, and detects the instant a
declared pattern completes — e.g. "a person both acted in and directed the
same movie" — without ever rescanning the whole graph. When a pattern
matches, it can trigger an action (create a new edge, project fields to
stdout) directly in the same database round trip.

## Status

This is a **correctness-first prototype**, not a production-hardened system.
It's single-node, in-memory by default (though it also works against a real
SurrealDB server), and has known rough edges — see "What's rough" below.
Performance work is intentionally deferred until the matching semantics are
proven correct.

## Quick start

```bash
cargo run --release -- \
  --config meerkat.yml \
  --variable movie_file=/path/to/movies.csv \
  --variable rating_file=/path/to/ratings.csv
```

Other useful flags (see `src/cli.rs`):

```
--db-url <url>            # default: mem://  (also accepts ws://... for a real server)
--db-ns <namespace>       # default: myns
--db-name <name>          # default: mydb
--db-user / --db-password # optional, for authenticated SurrealDB instances
```

## Pattern DSL, at a glance

Patterns are graph shapes with aliases, optionally paired with an action to
run and fields to project when the shape completes:

```
/
  m:movie<-acted_in<-p:person->directed->m:movie
  + p->acted_and_directed->m
/ -> m.title as movie, p.name as actor
```

This declares: whenever a `person` both acted in and directed the same
`movie`, create an `acted_and_directed` edge between them and report the
movie title and actor name. `meerkat.yml` in this repo is a full working
example (ingesting a movie/ratings dataset via VRL transforms) if you want to
see sources, filters, and patterns together.

## Read more

The design and implementation are covered in depth in two blog posts:

- [Detecting connections as they form: an introduction to streaming graph pattern matching](https://edgebound.hashnode.dev/detecting-connections-as-they-form-an-introduction-to-streaming-graph-pattern-matching)
- [Building the Engine: What Actually Happens When You Run It](https://edgebound.hashnode.dev/building-the-engine-what-actually-happens-when-you-run-it) — the follow-up post that walks through this exact codebase against a real 62K-row dataset

## What's rough

- **Two matching engines coexist**: a live incremental engine (`evaluation.rs`)
  and a full in-memory join fallback (`join.rs`) implement overlapping
  semantics. Consolidating them is open architectural work.
- **`edge_alternatives` is parsed but unused**: `person->(rated, disliked)->movie`
  parses a full list of alternative edge types, but every matcher only reads
  the first one — multi-edge-type patterns silently behave as single-edge-type.
- **No schema or pattern semantic validation**: bad data or an invalid pattern
  fails at runtime, not at compile/load time.
- **In-memory by default, single-node only**: no persistence between runs
  unless you point it at a real SurrealDB server; no distribution story.
- **Checkpointing is a single per-pattern timestamp**: no dead-letter/replay
  mechanism if a checkpoint advances past a row that failed to process.

## Contributing

Issues and PRs are welcome.

## License

Licensed under either of [Apache License, Version 2.0](./LICENSE-APACHE) or
[MIT license](./LICENSE-MIT) at your option.
