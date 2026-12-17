# Orcheng Monitor

English | [简体中文](README.zh-CN.md)

Local monitoring stack for the Orcheng engine: Prometheus scraping plus Grafana dashboards,
brought up with one command.

The engine itself (gateway / brokers) exposes all Micrometer metrics at
`/actuator/prometheus` on the **management port (default 9600)** via Spring Boot Actuator;
this directory only handles scraping and visualization — it contains no engine process.

## Layout

```
monitor/
├── docker-compose.yml                  # Prometheus + Grafana orchestration
├── .env                                # Grafana address and credentials
├── prometheus/
│   └── prometheus.yml                  # Scrape config (engine node list lives here)
└── grafana/
    ├── provisioning/
    │   ├── datasources/datasources.yml # Prometheus datasource (auto-provisioned)
    │   └── dashboards/dashboard.yml    # Dashboard provisioning (Orcheng folder, auto-loaded)
    └── dashboards/
        └── orcheng.json                # Single whole-system dashboard (six sections, 80 panels)
```

## Quick start

```bash
cd monitor
docker compose up -d        # Prometheus (9090) + Grafana (3000)
docker compose down         # stop (keeps volumes)
docker compose down -v      # stop and wipe volumes
```

Open http://localhost:3000 (default credentials admin / orcheng, see `.env`). The dashboard
sits in Grafana's **Orcheng** folder and loads automatically through provisioning; editing
the JSON file hot-reloads after ~30s.

## Wiring up engine nodes

1. Enable metrics exposure on the engine nodes (on by default in the distribution):
   management port `management.server.port` (default 9600) + `/actuator/prometheus`.
2. Multiple nodes on one host need distinct management ports (e.g. gateway 9600,
   broker-1/2/3 on 9601/9602/9603, overridden per node).
3. Edit the targets in `prometheus/prometheus.yml`:
   - engine on the docker host: keep `host.docker.internal:<port>` (compose maps
     host-gateway for Linux);
   - engine on another host or in containers: replace with the matching `host:port`; add
     or remove jobs as needed.

The `job` / `partition` / `sink_id` dashboard variables are auto-discovered from
Prometheus labels — no dashboard edits needed.

## Dashboard structure

The whole system is **one dashboard** `Orcheng` (uid=`orcheng`), organized as six row
sections covering the engine top to bottom:

| Section | Coverage |
|---------|----------|
| Overview | Cluster members, leader partitions, terms, role timeline, log watermarks, append latency, commit rate, EventLog watermarks, sink delivery, replication lag, elections, heap usage |
| Raft replication & consensus | Per-follower append latency/rate, unreplicated entries, lag bytes, heartbeats, elections, votes, Raft messages, journal (append/flush/segments/size), snapshot replication & install, compaction, bootstrap/join, rebalancing |
| EventLog | written/committed/processed watermarks and deltas, sequencing/commit rates, AIMD congestion window, in-flight and evictions, window/invalid rejections, burned positions, breakdowns by context and reason |
| Scheduler | Actor lifetimes, queue depth, failures, timers, blocking hand-off, job pools; engine process-timer latency/lag/queueing/dedup tables |
| Sink export | Per-sink delivery/skip rates, pickup latency, processing time, delivery/ack watermarks, export backlog, run phase |
| JVM & runtime | Heap/non-heap, GC, threads, CPU, HTTP requests (REST plane), log events, file descriptors, system load |

Top dashboard variables: `job` (node role), `partition_group` / `partition` (partitions),
`sink_id` (export channels) — all auto-discovered from Prometheus labels.

## Metric sources

The dashboard is built entirely on engine Micrometer metrics (defined per module in
`*MetricsDoc`); key naming conventions:

- Timers (e.g. `atomix_append_entries_latency`) export as `*_seconds_count / *_seconds_sum /
  *_seconds_max`; mean latency uses the `_sum/_count` ratio;
- Counters export with the `_total` suffix (e.g. `eventlog_append_count_total`);
- Raft role gauge mapping: 0=INACTIVE 1=PASSIVE 2=PROMOTABLE 3=FOLLOWER 4=CANDIDATE 5=LEADER;
- Sink phase gauge: 0=running 1=paused 2=soft paused 3=closed.
