// The API: serves reads from Redis (falling back to Postgres on a miss) and
// queues writes on the queue node, answering 202 Accepted once a write is
// queued. The writer applies them later. The API never writes to Postgres
// and never busts the cache.
const express = require("express");
const {
  STALE, sleep, connectRedis, connectQueueRedis, createDb, storeIfVersion, enqueue,
  READS, pageOf, cacheKey, runRead,
} = require("./shared");


const redis = connectRedis();       // the cache node
// The queue node: write queues and statuses of writes not yet done. If it is
// down, writes are refused at once (503) instead of waiting for it.
const queue = connectQueueRedis({ disableOfflineQueue: true });
const db = createDb(redis);

// Reads a cached value. A stale one (past its soft TTL) is still returned,
// and its key is added to the refresh set for the writer to refresh in the
// background; the request doesn't wait for it.
async function lookup(key) {
  const raw = await redis.get(key);
  if (raw === null) return null;
  const { soft, data } = JSON.parse(raw);
  const stale = Date.now() >= soft;
  if (stale) redis.sAdd(STALE, key).catch((err) => console.error("stale:", err.message));
  return { data, stale };
}

// Cache-aside with a lock: on a miss (no value at all, i.e. past the hard TTL
// or never cached), only one request across all replicas queries the
// database for a key; the others wait for it to appear in Redis.
// X-Cache: HIT (fresh), STALE (served past its soft TTL), WAIT (waited for
// another request's fill) or MISS (this request queried the database).
async function cached(key, load) {
  const lockKey = `lock:${key}`;
  for (let waited = 0; waited < 15000; waited += 100) {
    const hit = await lookup(key);
    if (hit) return { data: hit.data, cache: hit.stale ? "STALE" : waited ? "WAIT" : "HIT" };

    if (await redis.set(lockKey, "1", { NX: true, PX: 15000 })) {
      try {
        // Re-check: the previous lock holder may have filled the cache
        // between our GET above and taking the lock.
        const filled = await lookup(key);
        if (filled) return { data: filled.data, cache: "WAIT" };

        const version = (await redis.get(`gen:${key}`)) ?? "0";
        const data = await load();
        await storeIfVersion(redis, key, data, version);
        return { data, cache: "MISS" };
      } finally {
        await redis.del(lockKey);
      }
    }
    await sleep(100);
  }
  throw new Error(`timed out waiting for ${key}`);
}

const app = express();
app.use(express.json());

let shuttingDown = false;

// Fails during shutdown so HAProxy stops sending new requests here.
app.get("/health", (req, res) =>
  shuttingDown ? res.status(503).send("draining") : res.send("ok")
);

// ---- Reads (cached; the key is the request path, plus ?page=N on lists) ----

for (const read of READS) {
  app.get(read.route, async (req, res) => {
    const params = read.paged ? { ...req.params, page: pageOf(req.query.page) } : req.params;
    try {
      const { data, cache } = await cached(cacheKey(read, req.path, params), () =>
        // Give up on a slot after 10s: with the 3-4s query that stays inside
        // the 15s other requests wait for this key.
        db.run("read", (client) => runRead(client, read, params), { slotTimeoutMs: 10000 })
      );
      res.set("X-Cache", cache);
      if (data === null) return res.status(404).json({ error: "not found" });
      res.json(data);
    } catch (err) {
      console.error(err.message);
      res.status(500).json({ error: "server error" });
    }
  });
}

// ---- Writes (validated and queued here, applied by the writer) ----

const badRequest = (res, msg) => res.status(400).json({ error: msg });

// Queues the write on the queue node and answers 202 Accepted. Nothing has
// reached Postgres yet: the writer applies it later. If the queue node is
// down or full, the write is refused at once with 503.
const QUEUE_TIMEOUT_MS = Number(process.env.QUEUE_TIMEOUT_MS || 1000);
const timeout = (ms) => new Promise((_, reject) =>
  setTimeout(() => reject(new Error(`no answer from the queue node within ${ms}ms`)), ms));

async function accept(res, type, params) {
  try {
    // Caps the wait: while the client reconnects to a node that's gone, a
    // command can take seconds (e.g. a DNS lookup timing out) to fail.
    const id = await Promise.race([enqueue(queue, type, params), timeout(QUEUE_TIMEOUT_MS)]);
    res.status(202).json({ status: "accepted", id, status_url: `/writes/${id}` });
  } catch (err) {
    console.error("queue:", err.message);
    res.status(503).json({ error: "write queue unavailable" });
  }
}

app.patch("/products/:id", (req, res) => {
  const { name, price, category } = req.body ?? {};
  if (name === undefined && price === undefined && category === undefined)
    return badRequest(res, "send name, price or category");
  if (price !== undefined && !(Number(price) > 0)) return badRequest(res, "price must be > 0");
  accept(res, "product.update", { id: Number(req.params.id) || 0, name, price, category });
});

app.patch("/users/:id", (req, res) => {
  const { name, email, city } = req.body ?? {};
  if (name === undefined && email === undefined && city === undefined)
    return badRequest(res, "send name, email or city");
  accept(res, "user.update", { id: Number(req.params.id) || 0, name, email, city });
});

app.post("/users/:id/orders", (req, res) => {
  const { product_id, quantity = 1 } = req.body ?? {};
  if (!(Number(product_id) > 0) || !(Number(quantity) > 0))
    return badRequest(res, "send product_id and quantity > 0");
  accept(res, "order.create", {
    user_id: Number(req.params.id) || 0,
    product_id: Number(product_id),
    quantity: Number(quantity),
  });
});

// Where a write is. Only writes not yet done have a status: queued, or failed
// (kept for an hour). A done write's status is removed once the database and
// the cache both have it, so an id with no status is done, or was never ours.
app.get("/writes/:id", async (req, res) => {
  const status = await queue.hGetAll(`write:${req.params.id}`);
  if (!status.status)
    return res.status(404).json({ error: "no pending write with this id: it was applied, or never existed" });
  res.json({ id: req.params.id, ...status, result: status.result && JSON.parse(status.result) });
});

const port = Number(process.env.PORT || 3000);
let server;
Promise.all([redis.connect(), queue.connect()]).then(() => {
  server = app.listen(port, () => console.log(`listening on ${port}`));
});

// Graceful drain: fail health checks, keep serving for a few seconds until
// HAProxy notices (it checks every 1s), then close and wait for in-flight
// requests to finish.
const DRAIN_MS = Number(process.env.DRAIN_MS || 3000);
process.on("SIGTERM", () => {
  shuttingDown = true;
  setTimeout(() => server?.close(() => Promise.allSettled([redis.quit(), queue.quit()])), DRAIN_MS);
});
