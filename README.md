# Freshness under churn

How long does a price or stock change take to become searchable in OpenSearch when prices and
stock change all the time, and what does that cost the cluster? This repo measures it for four
ways of getting changes into the index, on a real product catalog, with the numbers it produced
and the method behind them.

## The problem

A Lucene document is immutable. Changing one field of a product (its price, say) means writing a
new copy of the whole document and marking the old one deleted; merges clean up later. A catalog
where a few products change many times a minute pays that full rewrite on every change. Teams end
up trading search freshness against indexing cost, and urgent changes wait in the same queue as
large catalog loads.

Two public write-ups show the pressure:

- Uber built pull-based ingestion into OpenSearch, where the cluster reads from Kafka instead of
  clients pushing writes. Their post says the `DROP` error policy is recommended "as only
  full-document upserts are supported today", names priority control as a reason for pulling
  ("not all index requests are equally important"), and lists "priority-aware ingestion" as future
  work.
  ([How Uber indexes streaming data with pull-based ingestion in OpenSearch](https://www.uber.com/blog/how-uber-indexes-streaming-data-with-pull-based-ingestion-in-opensearch/),
  December 2025)
- Instacart moved search off Elasticsearch onto Postgres. An Instacart engineer quoted by InfoQ
  says the normalized model gave "a 10x reduction in write workload compared to the denormalized
  data model we used in Elasticsearch", in a system where prices and availability change in real
  time.
  ([InfoQ, August 2025](https://www.infoq.com/news/2025/08/instacart-elasticsearch-postgres/))

Two open OpenSearch issues cover the same ground:
[#19081 Support partial updates in pull-based ingestion](https://github.com/opensearch-project/OpenSearch/issues/19081)
and
[#17086 Benchmark for pull-based ingestion](https://github.com/opensearch-project/OpenSearch/issues/17086).
See [Path to upstream](#path-to-upstream).

## Architecture

```mermaid
flowchart LR
  esci[(ESCI products<br/>data/products.jsonl)] --> loader[catalog-loader]
  esci --> sim[churn-simulator<br/>Zipf hot lane + bulk lane]
  loader -->|initial load| bulk[[catalog-bulk topic]]
  sim -->|catalog resends| bulk
  sim -->|price/stock changes| hot[[price-hot topic]]

  subgraph push [push strategies]
    pi[push-indexer<br/>_bulk index or _update]
  end
  bulk --> pi
  hot --> pi
  pi --> os

  subgraph os [OpenSearch 3.10.1, one node]
    p[(products)]
    ph[(products_hot<br/>pull-lanes only)]
    alias{{products_read alias}}
    p --- alias
    ph --- alias
  end
  bulk -. pull-based ingestion .-> p
  hot -. pull-based ingestion .-> ph

  bulk --> prober[freshness-prober]
  hot --> prober
  prober -->|_search until visible| alias
  k6[k6 query load] -->|_search| alias
  prober -->|metrics| prom[Prometheus] --> graf[Grafana]
  sim --> prom
  pi --> prom
```

Modules (Java 21, Spring Boot 3.5, Gradle):

| Module | Role |
|---|---|
| `core` | Product model, message codec, index layouts, OpenSearch client, churn engine, push indexer logic, freshness tracker |
| `catalog-loader` | Resets topics and indices for a strategy, then loads the ESCI slice into `catalog-bulk` |
| `churn-simulator` | Hot lane: Zipf-skewed price/stock changes. Bulk lane: catalog resends at a fixed rate |
| `push-indexer` | For the push strategies: reads both topics, writes with `_bulk` |
| `freshness-prober` | Tails both topics, samples changes, polls `_search` until each is visible, counts stale hits |
| `load/query.js` | k6 query load against the read alias |
| `scripts/bench.py` | Runs one experiment end to end and writes `results/<run>.json` |
| `scripts/report.py` | Renders `results/*.json` into a table and charts |

## The four strategies

| Strategy | How a hot change reaches the index | Ordering guard |
|---|---|---|
| `push-full` | The push indexer reindexes the whole document with `_bulk` `index` | `version_type=external` |
| `push-partial` | The push indexer sends `_update` with only price, stock and version fields | Painless script that compares the stored `version` ([ADR 4](docs/adr/0004-guarded-partial-updates.md)) |
| `pull-full` | OpenSearch pulls one topic that carries both lanes; full-document upserts | `_version` in the message |
| `pull-lanes` | OpenSearch pulls `catalog-bulk` into `products` and `price-hot` into `products_hot`; reads collapse the two by version | `_version`, plus collapse on read ([ADR 2](docs/adr/0002-pull-lanes-as-two-indices.md)) |

Pull-based ingestion has no partial updates (that is #19081), so neither pull strategy can send
just the price. `pull-lanes` gives the hot lane its own poller by giving it its own index,
because in 3.10.1 a shard reads exactly one partition of one topic.

Every message uses the pull-based ingestion format
(`{"_id", "_version", "_op_type": "index", "_source"}`), so all four strategies consume the
same bytes.

## Quickstart

Needs Docker (about 6 GB for the VM), Java 21 or newer, Python 3, and
[uv](https://docs.astral.sh/uv/) or pip. k6 is optional; without it query latency is recorded as
not measured.

```bash
make up                                  # OpenSearch 3.10.1 + ingestion-kafka, Kafka, Prometheus, Grafana
make data                                # 50,000 ESCI products into data/products.jsonl
make bench STRATEGY=pull-lanes           # one run, writes results/<run>.json
make bench STRATEGY=push-partial REFRESH=200ms DURATION=60
make report                              # table + charts in results/REPORT.md and below
```

Grafana is at http://localhost:3000 (dashboard "Freshness under churn"), Prometheus at
http://localhost:9090.

Knobs (environment variables): `STRATEGY`, `REFRESH` (refresh interval), `REPLICATION`
(`SEGMENT` or `DOCUMENT`), `PRODUCTS`, `HOT_RATE`, `BULK_RATE`, `ZIPF`, `DURATION` (seconds),
`QPS`, `PROBE_POLL_MS`.

Tests: `make test` for unit tests and Spotless, `make it` to add the Testcontainers integration
tests (they build the same OpenSearch image as `make up`).

## Results

<!-- results:start -->
<!-- results:end -->

## Method

Each run:

1. Drops the indices, recreates both topics (one partition each) and creates the indices for the
   strategy: one shard, zero replicas, the chosen refresh interval and replication type.
2. Loads the catalog into `catalog-bulk` and waits until `_count` shows every product.
3. Takes a `_nodes/stats` and `_stats` snapshot.
4. Starts the prober, then for `DURATION` seconds runs the churn simulator (hot and bulk lanes)
   and k6 (fixed-rate keyword queries against `products_read`).
5. Lets the prober run 15 more seconds so late changes can resolve, then takes a second snapshot.

What is measured:

- **Event-to-searchable lag**, per lane: the simulator stamps `event_ts` on each message; the
  prober samples 20% of hot changes and 2% of bulk resends, searches for all pending ones every
  25 ms, and records `now - event_ts` when search returns that product at the same or a newer
  version ([ADR 1](docs/adr/0001-measure-visibility-through-search.md)). Percentiles are exact
  (nearest rank over all samples). A sampled change not visible within 120 s counts as a timeout.
- **Stale-hit rate**: every 200 ms the prober searches for 25 recently changed products and
  counts results older than the newest version it had seen on Kafka.
- **OpenSearch cost** over the window between snapshots: process CPU time (shown as average cores),
  documents written (`indexing.index_total` for push, `polling_ingest_stats` processed count for
  pull, since pull does not count toward indexing stats), merge count and merged bytes, refreshes,
  segment count at the end, and the final `polling_ingest_stats`.
- **Query latency**: k6 `http_req_duration` p50 and p99 under the write load.

Each JSON file records the OpenSearch and Lucene versions, the commit SHA, CPU, memory, Docker VM
size, other containers running at the time, and the full configuration.

## Limits

- **One node, one shard, no replicas.** The segment vs document replication rows change code paths
  on the primary (and force `all_active` for pull indices) but nothing is replicated, so they say
  nothing about replica lag or network cost ([ADR 5](docs/adr/0005-single-node-scope.md)).
- **Laptop hardware, shared Docker VM.** All services, the Java apps and k6 share one machine, and
  other containers may run at the same time (each result lists them). Treat differences of a few
  percent as noise. Each configuration ran once; there are no confidence intervals yet.
- **Scaled down.** 50,000 products, 500 hot changes/s and 2,000 bulk docs/s by default, two-minute
  runs. Real catalogs are larger and the bulk lane is burstier.
- **Synthetic prices.** ESCI has no price or stock, so starting values come from a hash of the
  product id and changes are random walks.
- **Lag resolution** is the prober's 25 ms poll interval.
- **`pull-lanes` is a workaround**, not a feature of OpenSearch, and its read path costs more.
- Pull-based ingestion in 3.10.1 has rough edges that shaped the setup: no `update` operation,
  segment replication required unless `all_active`, and lz4- or zstd-compressed Kafka batches
  pause ingestion because the plugin does not bundle those codecs
  ([ADR 3](docs/adr/0003-pull-ingestion-constraints-in-3-10-1.md)).

## Path to upstream

The harness is shaped so parts of it can move into OpenSearch projects:

- **#17086 (benchmark for pull-based ingestion).** The issue asks for benchmark suites that compare
  pull with push ingestion. The workload here maps onto an
  [opensearch-benchmark](https://github.com/opensearch-project/opensearch-benchmark) workload:
  the corpus is ESCI products in the pull message format, the index bodies are in
  `IndexLayout`, and the metrics (`polling_ingest_stats`, merges, segments, query p99) are all
  read from standard APIs. What opensearch-benchmark lacks today is a Kafka producer step and an
  event-to-searchable lag measurement; the prober logic in `core/probe` is small enough to port.
- **#19081 (partial updates in pull-based ingestion).** The `push-full` vs `push-partial` rows
  show what partial updates change on the push path for this workload, and the `pull-full` row is
  the cost pull users pay today. The integration tests already cover out-of-order handling for
  every strategy, which a pull-side partial update would also need.
- **Priority-aware ingestion** (Uber's future work). `pull-lanes` shows what a separate lane buys
  and what the two-index workaround costs on reads.
- **Findings worth an issue each** (not filed): the missing lz4/zstd codecs in `ingestion-kafka`,
  and pull-based writes not counting toward `indexing` stats.

Nothing has been posted upstream from this repo.

## License

Apache-2.0. The ESCI dataset is Apache-2.0 and is downloaded, not committed.
