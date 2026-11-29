// The writer: takes the writes the API queued on the queue node and applies
// them to Postgres in batches. After a batch commits, it
// updates the cache from the data it just wrote, without reading the
// database again for it.
//
// Writes are split across WRITER_CONCURRENCY queues by the row they change
// (product id or user id, see queueFor in shared.js), and each queue has one
// worker. So writes to the
// same row are always applied in the order they arrived, and two batches
// never update the same rows, which rules out deadlocks between them.
//
// A batch is applied in bulk: updates to the same row are merged first (the
// later value of each field wins), then each write type is one statement over
// arrays of values.
//
// A worker moves the jobs it takes onto its own processing list and only
// removes them once the batch is done. If the writer dies mid-batch, the
// next writer applies that batch again. That's safe: updates set the same
// values again, and orders carry their write's id, so none is inserted twice.
const express = require("express");
const { monitorEventLoopDelay, PerformanceObserver, performance } = require("perf_hooks");
const {
  PAGE_SIZE, WRITE_QUEUES, QUEUE, STATUS_TTL, sleep, connectRedis, connectQueueRedis, createDb, pack,
} = require("./shared");

const CONCURRENCY = WRITE_QUEUES;        // one worker per queue
const BATCH_SIZE = Number(process.env.WRITE_BATCH_SIZE || 5000);
const PROCESSING = "writes:processing";  // writes:processing:<n>, the batch worker n is applying
const PENDING = "refresh:pending";       // cache keys the refresher must rebuild from the database
const RETRY_LIMIT = 10;                  // attempts for a batch the database can't take (e.g. it's down)
// Cache keys a batch patches at once. Each patch holds the key's cached value
// in memory, so this bounds the writer's memory per batch.
const PATCH_CONCURRENCY = Number(process.env.PATCH_CONCURRENCY || 100);

const redis = connectRedis();       // the cache node
const queue = connectQueueRedis();  // the queue node: write queues and statuses
const db = createDb(redis);
const stats = {
  done: 0, failed: 0, inProgress: 0, batches: 0, fallbacks: 0, retries: 0, recovered: 0,
  patched: 0, patchConflicts: 0, toRefresher: 0,
};
let stopping = false;

// ---- Where batches spend their time ----
//
// A batch goes through these phases in order:
//   slot     waiting for a write connection slot
//   connect  opening the connection, including the simulated 3-4s delay
//   db       its statements and COMMIT
//   cache    patching the cache from the written data
//   finish   removing statuses and the processing list
// For each phase: how many batches are in it now, and total time spent in it.
const PHASES = ["slot", "connect", "db", "cache", "finish"];
const phases = Object.fromEntries(PHASES.map((p) => [p, { now: 0, seconds: 0, count: 0 }]));

function phaseTimer() {
  let current = null, since = 0;
  const leave = () => {
    if (!current) return;
    const p = phases[current];
    p.now--;
    p.seconds += (performance.now() - since) / 1000;
    p.count++;
    current = null;
  };
  return {
    enter(name) { leave(); current = name; since = performance.now(); phases[name].now++; },
    end: leave,
  };
}

// How long the event loop is held up (anything blocking the one thread the
// writer runs on: CPU work, garbage collection), and garbage-collection pauses.
const LOOP_RESOLUTION_MS = 10;
const loopDelay = monitorEventLoopDelay({ resolution: LOOP_RESOLUTION_MS });
// The histogram includes the sampling interval itself; report only the delay beyond it.
const delayBeyond = (ns) => Math.max(0, ns / 1e9 - LOOP_RESOLUTION_MS / 1000);
loopDelay.enable();
const gc = { count: 0, seconds: 0, maxSeconds: 0 };
new PerformanceObserver((list) => {
  for (const e of list.getEntries()) {
    gc.count++;
    gc.seconds += e.duration / 1000;
    gc.maxSeconds = Math.max(gc.maxSeconds, e.duration / 1000);
  }
}).observe({ entryTypes: ["gc"] });

const enc = encodeURIComponent;
const pageFor = (pos) => Math.ceil(pos / PAGE_SIZE);
const categoryPageKey = (category, pos) => `/categories/${enc(category)}/products?page=${pageFor(pos)}`;

// Merges partial updates per id, in queue order: a later non-null field
// overrides an earlier one. Returns the ids and one array per field.
function mergeById(list, fields) {
  const merged = new Map();
  for (const p of list) {
    const row = merged.get(p.id) ?? {};
    for (const f of fields) if (p[f] != null) row[f] = p[f];
    merged.set(p.id, row);
  }
  const ids = [...merged.keys()];
  return { ids, columns: fields.map((f) => ids.map((id) => merged.get(id)[f] ?? null)) };
}

// Each product's category, name and position within its category (1-based,
// in id order), which gives the category page it is on. Postgres numbers the
// rows of those categories itself (from the (category, id) index) and
// returns only the requested products.
async function positions(db, ids) {
  if (!ids.length) return new Map();
  const { rows } = await db.query(
    `SELECT id, category, name, pos FROM (
       SELECT id, category, name, row_number() OVER (PARTITION BY category ORDER BY id) AS pos
         FROM products
        WHERE category IN (SELECT category FROM products WHERE id = ANY($1::int[]))
     ) ranked
     WHERE id = ANY($1::int[])`,
    [ids]
  );
  return new Map(rows.map((r) => [r.id, { category: r.category, name: r.name, pos: Number(r.pos) }]));
}

// ---- Cache updates from written data ----
//
// A patch is [key, fn, { create }]: fn gets the cached data and returns the
// new data (undefined for no change, null for "can't patch, rebuild it"). If
// the key isn't cached it is skipped, unless `create` is set, in which case
// fn(null) gives the whole value. `refresh` lists keys the write can't update
// from its own data; the refresher rebuilds those from the database.

const replaceWith = (value) => [() => value, { create: true }];

// Replaces a product's entry in a cached list of products.
const replaceIn = (id, entry) => (list) =>
  list.some((p) => p.id === id) ? list.map((p) => (p.id === id ? entry : p)) : undefined;

// Each write type:
//   applyMany(db, list)  applies a list of writes (params plus `_write`, the
//                        write's id) in bulk. Returns { results, patches,
//                        refresh }: one result per write (null if its target
//                        doesn't exist), and the cache updates to make.
const HANDLERS = {
  "product.update": {
    async applyMany(db, list) {
      const { ids, columns } = mergeById(list, ["name", "price", "category"]);
      const before = await positions(db, ids);
      const { rows } = await db.query(
        `UPDATE products p
            SET name     = COALESCE(i.name, p.name),
                price    = COALESCE(i.price, p.price),
                category = COALESCE(i.category, p.category)
           FROM unnest($1::int[], $2::text[], $3::numeric[], $4::text[]) AS i(id, name, price, category)
          WHERE p.id = i.id
          RETURNING p.id, p.name, p.category, p.price,
                    ARRAY(SELECT DISTINCT user_id FROM orders WHERE product_id = p.id) AS buyers`,
        [ids, ...columns]
      );
      const moved = rows.filter((r) => before.get(r.id)?.category !== r.category);
      const after = await positions(db, moved.map((r) => r.id));

      const patches = [], refresh = [], counts = new Map();
      for (const { buyers, ...product } of rows) {
        const { id, name, category, price } = product;
        const old = before.get(id);
        patches.push([`/products/${id}`, ...replaceWith(product)]);
        patches.push([`/products?page=${pageFor(id)}`, replaceIn(id, product)]);
        if (old.category === category) {
          patches.push([categoryPageKey(category, old.pos), replaceIn(id, { id, name, price })]);
        } else {
          // A move shifts every later page of both categories by one product,
          // which can't be patched from this row alone. The pages it left and
          // joined are rebuilt; later pages stay stale until their soft TTL.
          refresh.push(categoryPageKey(old.category, old.pos), categoryPageKey(category, after.get(id).pos));
          counts.set(old.category, (counts.get(old.category) ?? 0) - 1);
          counts.set(category, (counts.get(category) ?? 0) + 1);
        }
        // Order lists show the product by name, with its price.
        for (const u of buyers)
          patches.push([`/users/${u}/orders`, (orders) => orders.some((o) => o.product === old.name)
            ? orders.map((o) => (o.product === old.name ? { ...o, product: name, price } : o))
            : undefined]);
      }
      if (counts.size)
        patches.push(["/categories", (cats) => {
          if ([...counts.keys()].some((c) => !cats.some((x) => x.category === c))) return null; // new category: rebuild
          return cats.map((c) => ({ category: c.category, products: c.products + (counts.get(c.category) ?? 0) }));
        }]);

      const byId = new Map(rows.map(({ buyers, ...p }) => [p.id, p]));
      return { results: list.map((p) => byId.get(p.id) ?? null), patches, refresh };
    },
  },

  "user.update": {
    async applyMany(db, list) {
      const { ids, columns } = mergeById(list, ["name", "email", "city"]);
      const { rows } = await db.query(
        `UPDATE users u
            SET name  = COALESCE(i.name, u.name),
                email = COALESCE(i.email, u.email),
                city  = COALESCE(i.city, u.city)
           FROM unnest($1::int[], $2::text[], $3::text[], $4::text[]) AS i(id, name, email, city)
          WHERE u.id = i.id
          RETURNING u.id, u.name, u.email, u.city`,
        [ids, ...columns]
      );
      const byId = new Map(rows.map((r) => [r.id, r]));
      return {
        results: list.map((p) => byId.get(p.id) ?? null),
        patches: rows.map((u) => [`/users/${u.id}`, ...replaceWith(u)]),
        refresh: [],
      };
    },
  },

  "order.create": {
    async applyMany(db, list) {
      // Every write's order, whether inserted now or already inserted by an
      // earlier attempt at this batch (same write_id). Writes whose user or
      // product doesn't exist insert nothing. The product's name and price
      // come back too, for the user's cached order list.
      const { rows } = await db.query(
        `WITH input AS (
           SELECT * FROM unnest($1::int[], $2::int[], $3::int[], $4::uuid[]) WITH ORDINALITY
                    AS t(user_id, product_id, quantity, write_id, n)
         ), inserted AS (
           INSERT INTO orders (user_id, product_id, quantity, created_at, write_id)
           SELECT i.user_id, i.product_id, i.quantity, now(), i.write_id FROM input i
            WHERE EXISTS (SELECT 1 FROM users u WHERE u.id = i.user_id)
              AND EXISTS (SELECT 1 FROM products p WHERE p.id = i.product_id)
           ON CONFLICT (write_id) DO NOTHING
           RETURNING id, user_id, product_id, quantity, created_at, write_id
         ), orders_of_batch AS (
           SELECT * FROM inserted
           UNION ALL
           SELECT id, user_id, product_id, quantity, created_at, write_id
             FROM orders WHERE write_id = ANY($4::uuid[])
         )
         SELECT i.n, o.id, o.user_id, o.product_id, o.quantity, o.created_at,
                p.name AS product, p.price
           FROM input i
           JOIN orders_of_batch o ON o.write_id = i.write_id
           JOIN products p ON p.id = o.product_id`,
        [list.map((p) => p.user_id), list.map((p) => p.product_id),
         list.map((p) => p.quantity), list.map((p) => p._write)]
      );
      const results = new Array(list.length).fill(null);
      const byUser = new Map();
      for (const { n, product, price, ...order } of rows) {
        results[Number(n) - 1] = order;
        const entry = { id: order.id, product, quantity: order.quantity, price, created_at: order.created_at };
        byUser.set(order.user_id, [...(byUser.get(order.user_id) ?? []), entry]);
      }
      // Adds the new orders to each user's cached list (newest first, as the
      // read query orders them), skipping any already there.
      const newestFirst = (a, b) =>
        new Date(b.created_at) - new Date(a.created_at) || b.id - a.id;
      const patches = [...byUser].map(([u, added]) => [`/users/${u}/orders`, (orders) => {
        const have = new Set(orders.map((o) => o.id));
        const fresh = added.filter((o) => !have.has(o.id));
        return fresh.length ? [...fresh, ...orders].sort(newestFirst) : undefined;
      }]);
      return { results, patches, refresh: [] };
    },
  },
};

async function inTransaction(client, fn) {
  await client.query("BEGIN");
  try {
    const out = await fn();
    await client.query("COMMIT");
    return out;
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  }
}

const paramsOf = (job) => ({ ...job.params, _write: job.id });

// The fast path: one statement per write type in the batch.
async function applyBulk(client, jobs) {
  const results = new Array(jobs.length).fill(null);
  const patches = [], refresh = [];
  const byType = new Map();
  jobs.forEach((job, i) => byType.set(job.type, [...(byType.get(job.type) ?? []), i]));
  for (const [type, idx] of byType) {
    const out = await HANDLERS[type].applyMany(client, idx.map((i) => paramsOf(jobs[i])));
    idx.forEach((i, k) => { results[i] = out.results[k]; });
    patches.push(...out.patches);
    refresh.push(...out.refresh);
  }
  return { results, errors: [], patches, refresh };
}

// The slow path, after a bulk statement failed (e.g. one write has a price
// too large for the column): each write on its own, behind a savepoint, so
// only the bad ones fail.
async function applyOneByOne(client, jobs) {
  const results = [], errors = [], patches = [], refresh = [];
  for (const job of jobs) {
    await client.query("SAVEPOINT job");
    try {
      const out = await HANDLERS[job.type].applyMany(client, [paramsOf(job)]);
      await client.query("RELEASE SAVEPOINT job");
      results.push(out.results[0]);
      errors.push(null);
      patches.push(...out.patches);
      refresh.push(...out.refresh);
    } catch (err) {
      await client.query("ROLLBACK TO SAVEPOINT job");
      results.push(null);
      errors.push(err.message);
    }
  }
  return { results, errors, patches, refresh };
}

// An error Postgres raised about the data, rather than a lost connection or a
// server shutting down (classes 08 and 57).
const isDataError = (err) => Boolean(err.severity) && !/^(08|57)/.test(err.code ?? "");

// Saves a patched value only if no one else changed the key since we read it
// (its version is unchanged), then bumps the version so any fill or refresh
// that read the database before this write is discarded. A patch keeps the
// key's soft and hard TTL: the key is still re-read from the database when
// its soft TTL runs out, which also corrects anything a patch got wrong.
const PATCH_IF_VERSION = `
  if (redis.call('GET', KEYS[2]) or '0') ~= ARGV[2] then return 0 end
  if ARGV[3] == '' then
    redis.call('SET', KEYS[1], ARGV[1], 'KEEPTTL')
  else
    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
  end
  redis.call('INCR', KEYS[2])
  return 1`;

// Applies all patches for one key in order. Returns false if the key should
// be rebuilt from the database instead.
async function patchKey(key, fns, create) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const [raw, version] = await redis.mGet([key, `gen:${key}`]);
    let value, ttl = "";
    if (raw === null) {
      if (!create) return true; // not cached: nothing to update
      let data = null;
      for (const fn of fns) data = fn(data) ?? data;
      const packed = pack(data);
      value = packed.value;
      ttl = String(packed.ttl);
    } else {
      const { soft, data } = JSON.parse(raw);
      let next = data;
      for (const fn of fns) {
        const out = fn(next);
        if (out === null) return false; // can't patch: rebuild instead
        if (out !== undefined) next = out;
      }
      if (next === data) return true; // nothing changed
      value = JSON.stringify({ soft, data: next });
    }
    const saved = await redis.eval(PATCH_IF_VERSION, {
      keys: [key, `gen:${key}`],
      arguments: [value, version ?? "0", ttl],
    });
    if (saved) return true;
    // Someone else changed the key (another batch patching it, or the
    // refresher): wait a random moment so we don't collide again, then redo
    // the patch on the new value.
    stats.patchConflicts++;
    await sleep(5 + Math.random() * 20 * (attempt + 1));
  }
  return false; // kept changing under us: rebuild instead
}

// Updates the cache after a batch commits: every patch, grouped by key, and
// hands the keys it can't update to the refresher.
async function updateCache(patches, refresh) {
  const byKey = new Map();
  for (const [key, fn, opts] of patches) {
    const entry = byKey.get(key) ?? { fns: [], create: false };
    entry.fns.push(fn);
    entry.create ||= Boolean(opts?.create);
    byKey.set(key, entry);
  }
  const rebuild = new Set(refresh);
  const keys = [...byKey];
  // PATCH_CONCURRENCY patches in flight at a time.
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(PATCH_CONCURRENCY, keys.length) }, async () => {
    while (next < keys.length) {
      const [key, { fns, create }] = keys[next++];
      try {
        if (await patchKey(key, fns, create)) stats.patched++;
        else rebuild.add(key);
      } catch (err) {
        console.error(`patch ${key}:`, err.message);
        rebuild.add(key);
      }
    }
  }));
  if (rebuild.size) {
    await redis.sAdd(PENDING, [...rebuild]);
    stats.toRefresher += rebuild.size;
  }
}

// Applies a batch in one transaction on one connection, so the 3-4s cost is
// paid once per batch, then updates the cache from the written data and
// finishes the batch: removes the status of every write that is done (failed
// writes keep theirs for an hour) and empties the processing list.
// Returns false if the database couldn't take the batch at all.
async function applyBatch(jobs, processing) {
  stats.inProgress += jobs.length;
  const phase = phaseTimer();
  phase.enter("slot");
  try {
    const { results, errors, patches, refresh } = await db.run("write", async (client) => {
      phase.enter("db");
      try {
        return await inTransaction(client, () => applyBulk(client, jobs));
      } catch (err) {
        if (!isDataError(err)) throw err;
        console.warn(`bulk apply of ${jobs.length} failed (${err.message}), retrying one by one`);
        stats.fallbacks++;
        return inTransaction(client, () => applyOneByOne(client, jobs));
      }
    }, { retries: Infinity, onSlot: () => phase.enter("connect") });

    phase.enter("cache");
    try {
      await updateCache(patches, refresh);
    } catch (err) {
      // Committed either way; a cache we couldn't update is corrected by the
      // soft TTL.
      console.error("cache update after batch failed:", err.message);
    }

    phase.enter("finish");
    const tx = queue.multi();
    jobs.forEach((job, i) => {
      if (results[i]) {
        tx.del(`write:${job.id}`);
        stats.done++;
      } else {
        tx.hSet(`write:${job.id}`, { status: "failed", error: errors[i] ?? "not found" });
        tx.expire(`write:${job.id}`, STATUS_TTL);
        stats.failed++;
      }
    });
    tx.del(processing);
    await tx.exec();
    stats.batches++;
    return true;
  } catch (err) {
    // Nothing was written (e.g. Postgres is down or restarting).
    console.error(`batch of ${jobs.length} not applied:`, err.message);
    return false;
  } finally {
    phase.end();
    stats.inProgress -= jobs.length;
  }
}

// Gives up on a batch the database refused RETRY_LIMIT times: its writes are
// marked failed.
async function failBatch(jobs, processing, reason) {
  const tx = queue.multi();
  for (const job of jobs) {
    tx.hSet(`write:${job.id}`, { status: "failed", error: reason });
    tx.expire(`write:${job.id}`, STATUS_TTL);
  }
  tx.del(processing);
  await tx.exec();
  stats.failed += jobs.length;
}

// Applies a batch, retrying with backoff while the database can't take it.
async function runBatch(jobs, processing) {
  for (let attempt = 1; attempt <= RETRY_LIMIT; attempt++) {
    if (await applyBatch(jobs, processing)) return;
    stats.retries++;
    await sleep(Math.min(1000 * attempt, 10000));
  }
  await failBatch(jobs, processing, `not applied after ${RETRY_LIMIT} attempts`);
}

// Moves up to ARGV[1] more jobs from the queue onto the processing list, in
// one step, so a job is always on one list or the other.
const TAKE_MORE = `
  local items = redis.call('RPOP', KEYS[1], ARGV[1])
  if not items then return {} end
  for _, item in ipairs(items) do redis.call('LPUSH', KEYS[2], item) end
  return items`;

// A worker owns one queue and its processing list. It first finishes any
// batch a previous writer left behind, then repeatedly waits for a job,
// takes up to BATCH_SIZE, and applies them.
async function worker(n) {
  const conn = queue.duplicate(); // BLMOVE blocks, so each worker needs its own connection
  conn.on("error", (err) => console.error(`worker ${n} queue connection: ${err.message}`));
  await conn.connect();
  const list = `${QUEUE}:${n}`;
  const processing = `${PROCESSING}:${n}`;

  // Pushed newest first, so reversed it is oldest first.
  const leftover = (await conn.lRange(processing, 0, -1)).reverse();
  if (leftover.length) {
    console.warn(`worker ${n}: applying ${leftover.length} writes left by a previous writer`);
    stats.recovered += leftover.length;
    await runBatch(leftover.map((j) => JSON.parse(j)), processing);
  }

  while (!stopping) {
    let jobs;
    try {
      const head = await conn.blMove(list, processing, "RIGHT", "LEFT", 1);
      if (!head) continue;
      const rest = BATCH_SIZE > 1
        ? await conn.eval(TAKE_MORE, { keys: [list, processing], arguments: [String(BATCH_SIZE - 1)] })
        : [];
      jobs = [head, ...rest].map((j) => JSON.parse(j));
    } catch (err) {
      // The queue node is unreachable: wait for it. Anything already moved
      // to the processing list is picked up when this worker next starts.
      console.error(`worker ${n}: can't take jobs (${err.message}), retrying`);
      await sleep(1000);
      continue;
    }
    await runBatch(jobs, processing);
  }
  await conn.quit();
}

// Serves only metrics: the API queues writes itself.
const app = express();

// Prometheus metrics.
app.get("/metrics", async (req, res) => {
  const lists = (prefix) => Array.from({ length: CONCURRENCY }, (_, n) => `${prefix}:${n}`);
  const [slots, depths, processing, next, cacheInfo, queueInfo] = await Promise.all([
    db.usage(),
    Promise.all(lists(QUEUE).map((q) => queue.lLen(q))),
    Promise.all(lists(PROCESSING).map((q) => queue.lLen(q))),
    Promise.all(lists(QUEUE).map((q) => queue.lIndex(q, -1))), // the oldest job in each queue
    redis.info(),
    queue.info(),
  ]);
  // Memory, evictions and key count of both Redis nodes.
  const nodeStats = (node, info) => {
    const stat = (name) => Number(new RegExp(`^${name}:(\\d+)`, "m").exec(info)?.[1] ?? 0);
    const keys = Number(/^db0:keys=(\d+)/m.exec(info)?.[1] ?? 0);
    return [
      `redis_used_memory_bytes{node="${node}"} ${stat("used_memory")}`,
      `redis_maxmemory_bytes{node="${node}"} ${stat("maxmemory")}`,
      `redis_evicted_keys_total{node="${node}"} ${stat("evicted_keys")}`,
      `redis_keys{node="${node}"} ${keys}`,
    ];
  };
  const enqueued = next.filter(Boolean).map((j) => JSON.parse(j).at ?? Date.now());
  const oldestAge = enqueued.length ? (Date.now() - Math.min(...enqueued)) / 1000 : 0;
  const sum = (list) => list.reduce((a, b) => a + b, 0);
  res.type("text/plain").send(
    [
      `writer_queue_depth ${sum(depths)}`,
      `writer_processing ${sum(processing)}`,
      // How long the oldest queued write has waited: how stale reads can be.
      `writer_oldest_job_age_seconds ${oldestAge}`,
      `writer_jobs_in_progress ${stats.inProgress}`,
      `writer_jobs_total{result="done"} ${stats.done}`,
      `writer_jobs_total{result="failed"} ${stats.failed}`,
      `writer_jobs_recovered_total ${stats.recovered}`,
      `writer_batches_total ${stats.batches}`,
      `writer_batch_retries_total ${stats.retries}`,
      `writer_bulk_fallbacks_total ${stats.fallbacks}`,
      // Cache keys updated from written data, and keys handed to the refresher.
      `writer_cache_patches_total ${stats.patched}`,
      `writer_cache_patch_conflicts_total ${stats.patchConflicts}`,
      `writer_keys_to_refresher_total ${stats.toRefresher}`,
      // Where batches spend their time (see PHASES).
      ...PHASES.flatMap((p) => [
        `writer_batches_in_phase{phase="${p}"} ${phases[p].now}`,
        `writer_batch_phase_seconds_total{phase="${p}"} ${phases[p].seconds}`,
        `writer_batch_phase_total{phase="${p}"} ${phases[p].count}`,
      ]),
      // The writer's one thread: how long the event loop was held up since the
      // last scrape, garbage collection, and memory.
      `nodejs_eventloop_delay_seconds{quantile="0.5"} ${delayBeyond(loopDelay.percentile(50))}`,
      `nodejs_eventloop_delay_seconds{quantile="0.99"} ${delayBeyond(loopDelay.percentile(99))}`,
      `nodejs_eventloop_delay_seconds{quantile="1"} ${delayBeyond(loopDelay.max)}`,
      `nodejs_gc_total ${gc.count}`,
      `nodejs_gc_seconds_total ${gc.seconds}`,
      `nodejs_gc_max_pause_seconds ${gc.maxSeconds}`,
      `nodejs_heap_used_bytes ${process.memoryUsage().heapUsed}`,
      ...nodeStats("cache", cacheInfo),
      ...nodeStats("queue", queueInfo),
      // Connection slots across all API replicas, the writer and the refresher.
      `db_slots_in_use{kind="read"} ${slots.holders.read}`,
      `db_slots_in_use{kind="write"} ${slots.holders.write}`,
      `db_slots_waiting{kind="read"} ${slots.waiters.read}`,
      `db_slots_waiting{kind="write"} ${slots.waiters.write}`,
      `db_slots_peak{kind="read"} ${slots.peak.read}`,
      `db_slots_peak{kind="write"} ${slots.peak.write}`,
      `db_slots_acquired_total{kind="read"} ${slots.acquired.read}`,
      `db_slots_acquired_total{kind="write"} ${slots.acquired.write}`,
      "",
    ].join("\n")
  );
  // The event loop delay and longest GC pause are per scrape.
  loopDelay.reset();
  gc.maxSeconds = 0;
});

const port = Number(process.env.PORT || 4000);
let server;
Promise.all([redis.connect(), queue.connect()]).then(() => {
  server = app.listen(port, () =>
    console.log(`writer listening on ${port}: ${CONCURRENCY} workers, batches of up to ${BATCH_SIZE}`)
  );
  for (let n = 0; n < CONCURRENCY; n++) worker(n);
});

// On shutdown, stop taking jobs and let the current batches finish. Anything
// still queued stays in Redis for the next writer.
process.on("SIGTERM", () => {
  stopping = true;
  server?.close();
  const check = setInterval(() => {
    if (stats.inProgress === 0) {
      clearInterval(check);
      Promise.allSettled([redis.quit(), queue.quit()]).finally(() => process.exit(0));
    }
  }, 200);
});
