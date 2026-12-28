# Load Testing Lab

How far can an API go when its database is painfully slow?

This is a local lab for finding out. Postgres gets **1 CPU, 512 MB and 30 connections**, and every connection is made to wait **3–4 seconds** before it does any work. Those limits are deliberate. The goal is to push load until something breaks, understand why, and fix it without giving the database more room.

## Result

The full test ramps to **1,000 virtual users**, with 10% of requests being writes:

- **p95 response time under 500 ms**
- **0 failed requests**

This was measured on an 8-core laptop with a warmed cache. Without the cache, the database can serve only about 7 reads a second.

## How it works

```
k6 ──> HAProxy ──> API × 1–20 ──reads──> Redis (cache)
                       │                    ▲      ▲
                       │ writes             │      │ rebuilds stale keys
                       ▼                    │      │
                  Redis (queue) ──> writer ─┤   refresher
                                            ▼      │
                                         Postgres ─┘
```

- **Reads** come from Redis. A value past its soft expiry is still served while the refresher rebuilds it in the background, so users don't wait for the database.
- **Writes** are queued and answered with `202 Accepted`. The writer applies them in batches of up to 5,000, then updates the cache from the data it just wrote.
- **Ordering:** writes to the same row always go to the same queue, and each queue has one worker.
- **Crash safety:** a batch stays on a processing list until it is done. If the writer dies, the next one applies it again, and no order is inserted twice.
- **Connections** are shared between reads and writes. Either can use any free slot, but neither can starve the other.
- **Scaling:** a small script adds and removes API replicas based on the load HAProxy sees.

The trade-off is freshness: a read can be slightly out of date.

## Run it

You need Docker with Compose. The lab uses ports 3000, 3001, 5432, 6379, 6380, 8404 and 9090.

```sh
docker compose up -d --build                          # start everything
docker compose run --rm --no-deps api node warm.js    # fill the cache
docker compose run --rm k6                            # run the test, about 13 minutes
```

| Open | To see |
|---|---|
| http://localhost:3001 | Grafana dashboard |
| http://localhost:8404/stats | HAProxy and the API replicas |
| http://localhost:9090 | Prometheus |

To change the share of writes, use `docker compose run --rm -e WRITE_RATIO=0.05 k6`.

> Run this only on your own machine. The passwords are placeholders, Grafana has no login, and the autoscaler controls Docker through its socket.

## What broke, and what it taught me

| What happened | Why | Fix |
|---|---|---|
| Everything failed at 100 users | Each request opened its own database connection | Put a cache in front instead of raising the limit |
| The cache collapsed once writes were added | Each write deleted popular keys, and the misses flooded the database | Queue writes and allow slightly stale reads |
| 124,000 writes piled up | Each write paid the 3–4 second connection cost | Apply writes in large batches |
| The cache collapsed 5 minutes after warming | Every key expired at the same moment | Randomise expiry, and serve stale values while refreshing |
| Postgres ran out of memory, then the writer did, and queued writes were lost | Batches read far more rows than they needed, and existed only in memory | Update the cache from the written data, and keep a processing list |
| The database hit its limit while the metrics showed 5 connections | Connection leases expired during long batches | Renew leases while they are held |

## Known limits

- The writer runs on a single Node thread, and that is now the bottleneck. Most of its time goes on updating large cached order lists.
- Cached order lists grow with every test, so a long enough run will start pushing other keys out of the cache.

## Where things are

| Path | What |
|---|---|
| `app/index.js` | API |
| `app/writer.js` | Applies queued writes and updates the cache |
| `app/refresher.js` | Rebuilds stale cache keys |
| `app/shared.js` | Caching, queues and connection sharing |
| `app/warm.js` | Fills the cache before a test |
| `k6/` | Load test |
| `autoscaler/`, `haproxy/` | Scaling and load balancing |
| `monitoring/` | Prometheus and Grafana setup |
