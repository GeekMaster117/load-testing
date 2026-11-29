// Code shared by the API (index.js) and the writer (writer.js).
const crypto = require("crypto");
const { Client } = require("pg");
const { createClient } = require("redis");

const connectionString =
  process.env.DATABASE_URL || "postgres://lab:lab@localhost:5432/lab";

// Connection budget shared by every API replica and the writer.
const DB_MAX_CONNECTIONS = Number(process.env.DB_MAX_CONNECTIONS || 30);
const DB_WRITE_RESERVE = Number(process.env.DB_WRITE_RESERVE || 5);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---- Cached values: soft and hard TTL ----
//
// Every cached response has two lifetimes, each randomised so keys cached at
// the same moment don't all expire at the same moment:
//   soft TTL  after it the value is stale: still served, but a background
//             refresh is requested. Stored inside the value.
//   hard TTL  the Redis expiry: after it the key is gone and the next read is
//             a real miss that waits for the database.
// With the defaults a value is fresh for 2.5-7.5 minutes, then can be served
// stale for up to about an hour while it waits for a refresh.
const SOFT_TTL = Number(process.env.CACHE_SOFT_TTL_SECONDS || 300);
const HARD_TTL = Number(process.env.CACHE_HARD_TTL_SECONDS || 3600);
const SOFT_JITTER = Number(process.env.CACHE_SOFT_TTL_JITTER || 0.5); // ±50%
const HARD_JITTER = 0.1;                                              // ±10%

const jitter = (seconds, spread) => seconds * (1 - spread + Math.random() * 2 * spread);

// What is stored under a cache key: {"soft":<ms since epoch>,"data":...},
// with `soft` first so a Lua script can read it without decoding the JSON.
// Returns the string to store and its hard TTL in seconds.
function pack(data) {
  const soft = jitter(SOFT_TTL, SOFT_JITTER);
  const hard = Math.max(Math.round(jitter(HARD_TTL, HARD_JITTER)), Math.ceil(soft));
  return { value: JSON.stringify({ soft: Math.round(Date.now() + soft * 1000), data }), ttl: hard };
}

// Every cache key has a version (gen:<key>) that the writer bumps before it
// refreshes the key. A fill only saves its result if the version is still the
// one it saw before reading, so data read before a write (or by a slower
// refresher) can't overwrite fresher data.
const SET_IF_VERSION = `
  if (redis.call('GET', KEYS[2]) or '0') == ARGV[2] then
    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
    return 1
  end
  return 0`;

// Saves a packed value if the key's version is still `version`.
function storeIfVersion(redis, key, data, version) {
  const { value, ttl } = pack(data);
  return redis.eval(SET_IF_VERSION, {
    keys: [key, `gen:${key}`],
    arguments: [value, String(version), String(ttl)],
  });
}

// Keys whose values are stale and want a background refresh. Writes add to
// a separate set (refresh:pending) that is refreshed first.
const STALE = "refresh:stale";

// Two Redis nodes:
//   cache  (REDIS_URL)        cached responses, their versions and locks, the
//                             stale-key set and the connection slots. Capped,
//                             evicts least recently used keys with an expiry.
//   queue  (QUEUE_REDIS_URL)  write queues and the status of writes not yet
//                             done. Never evicts: a full queue node refuses
//                             new writes instead of losing queued ones.
//
// By default a client holds commands while it reconnects and sends them once
// the node is back. Pass { disableOfflineQueue: true } to fail them at once
// instead (for callers that must answer quickly).
function connectRedis(url = process.env.REDIS_URL || "redis://localhost:6379", options = {}) {
  const redis = createClient({ url, ...options });
  redis.on("error", (err) => console.error(`redis ${url}:`, err.message));
  return redis;
}
const connectQueueRedis = (options) =>
  connectRedis(process.env.QUEUE_REDIS_URL || "redis://localhost:6380", options);

// ---- Connection slots ----
//
// Before opening a Postgres connection, a caller claims a slot of its kind
// ("read" or "write"). Holders and waiters are sorted sets scored by expiry,
// so a container that dies holding a slot can't leak it for long.
//
// Either kind may use any free slot. When the OTHER kind is waiting, a kind
// is capped at its share: writes at DB_WRITE_RESERVE, reads at the rest.
// A slot's lease lasts SLOT_LEASE_MS and its holder renews it every
// SLOT_RENEW_MS for as long as it runs, so a slot only expires if its holder
// stops renewing it (the container died).
const SLOT_LEASE_MS = 60000;
const SLOT_RENEW_MS = 10000;
const WAITER_TTL_MS = 1000;   // waiters re-announce themselves on every poll
const POLL_MS = 50;

const ACQUIRE_SLOT = `
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  for i = 1, 4 do redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now) end

  local mine  = redis.call('ZCARD', KEYS[1])
  local other = redis.call('ZCARD', KEYS[2])
  local otherWaiting = redis.call('ZCARD', KEYS[4]) > 0

  if mine + other < tonumber(ARGV[2])
     and not (otherWaiting and mine >= tonumber(ARGV[3])) then
    redis.call('ZADD', KEYS[1], now + tonumber(ARGV[4]), ARGV[1])
    redis.call('ZREM', KEYS[3], ARGV[1])
    -- For metrics: slots acquired, and the most held since the last scrape.
    redis.call('INCR', KEYS[6])
    if mine + 1 > tonumber(redis.call('GET', KEYS[5]) or '0') then
      redis.call('SET', KEYS[5], mine + 1)
    end
    return 1
  end
  redis.call('ZADD', KEYS[3], now + tonumber(ARGV[5]), ARGV[1])
  return 0`;

// Extends a held slot's lease. Re-adds the slot if it had already expired
// (e.g. the holder's event loop stalled past the lease), so the count stays
// true to the connections actually open. Returns 0 in that case.
const RENEW_SLOT = `
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  local held = redis.call('ZSCORE', KEYS[1], ARGV[1])
  redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), ARGV[1])
  return held and 1 or 0`;

const OTHER = { read: "write", write: "read" };
const SHARE = { write: DB_WRITE_RESERVE, read: DB_MAX_CONNECTIONS - DB_WRITE_RESERVE };
const holdersKey = (kind) => `db:holders:${kind}`;
const waitersKey = (kind) => `db:waiters:${kind}`;
const peakKey = (kind) => `db:peak:${kind}`;
const acquiredKey = (kind) => `db:acquired:${kind}`;

// Returns the most slots held since the last call, then resets the peak to
// the current count. Read slots last ~4s, shorter than the scrape interval,
// so the instantaneous count misses most of them.
const TAKE_PEAK = `
  local cur = redis.call('ZCOUNT', KEYS[1], ARGV[1], '+inf')
  local peak = tonumber(redis.call('GET', KEYS[2]) or '0')
  redis.call('SET', KEYS[2], cur)
  return math.max(peak, cur)`;

function createDb(redis) {
  async function acquire(kind, timeoutMs) {
    const id = crypto.randomUUID();
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const granted = await redis.eval(ACQUIRE_SLOT, {
        keys: [holdersKey(kind), holdersKey(OTHER[kind]), waitersKey(kind), waitersKey(OTHER[kind]),
               peakKey(kind), acquiredKey(kind)],
        arguments: [id, String(DB_MAX_CONNECTIONS), String(SHARE[kind]),
                    String(SLOT_LEASE_MS), String(WAITER_TTL_MS)],
      });
      if (granted) return id;
      if (Date.now() > deadline) {
        await redis.zRem(waitersKey(kind), id);
        throw new Error(`no ${kind} connection slot within ${timeoutMs}ms`);
      }
      await sleep(POLL_MS);
    }
  }

  // Runs fn(client) on a fresh connection, inside a slot of the given kind.
  // No pool: every call opens its own connection, and is made deliberately
  // slow (3-4s) to simulate an expensive call. Error 53300 (Postgres out of
  // connections, e.g. someone else connected) is retried with backoff.
  // onSlot, if given, is called once the slot is granted (before connecting).
  async function run(kind, fn, { slotTimeoutMs = Infinity, retries = 5, onSlot } = {}) {
    const slot = await acquire(kind, slotTimeoutMs);
    onSlot?.();
    let renewing = Promise.resolve();
    const renew = setInterval(() => {
      renewing = redis
        .eval(RENEW_SLOT, { keys: [holdersKey(kind)], arguments: [slot, String(SLOT_LEASE_MS)] })
        .then((held) => { if (!held) console.warn(`${kind} slot had expired while in use; re-claimed`); })
        .catch((err) => console.error("slot renewal failed:", err.message));
    }, SLOT_RENEW_MS);
    try {
      for (let attempt = 1; ; attempt++) {
        const client = new Client({ connectionString });
        // A connection Postgres drops (e.g. it restarted) emits 'error'; with
        // no listener that would crash the process. The query in flight then
        // fails and is handled like any other error.
        client.on("error", (err) => console.error(`postgres connection lost: ${err.message}`));
        try {
          await client.connect();
          await client.query("SELECT pg_sleep(3 + random())");
          return await fn(client);
        } catch (err) {
          if (err.code === "53300" && attempt < retries) {
            await sleep(Math.min(200 * attempt, 2000));
            continue;
          }
          throw err;
        } finally {
          await client.end().catch(() => {});
        }
      }
    } finally {
      // Stop renewing, and let a renewal already in flight land, before
      // releasing: otherwise it could re-add the slot after the release.
      clearInterval(renew);
      await renewing;
      await redis.zRem(holdersKey(kind), slot);
    }
  }

  // Slot usage, for metrics. Call from one place only: it resets the peaks.
  async function usage() {
    const now = String(Date.now());
    const count = (key) => redis.zCount(key, now, "+inf");
    const peak = (kind) => redis.eval(TAKE_PEAK, { keys: [holdersKey(kind), peakKey(kind)], arguments: [now] });
    const acquired = async (kind) => Number((await redis.get(acquiredKey(kind))) ?? 0);
    const [r, w, rw, ww, pr, pw, ar, aw] = await Promise.all([
      count(holdersKey("read")), count(holdersKey("write")),
      count(waitersKey("read")), count(waitersKey("write")),
      peak("read"), peak("write"), acquired("read"), acquired("write"),
    ]);
    return {
      holders: { read: r, write: w }, waiters: { read: rw, write: ww },
      peak: { read: pr, write: pw }, acquired: { read: ar, write: aw },
    };
  }

  return { run, usage };
}

// ---- Reads ----

// List endpoints return one page at a time: ?page=N, PAGE_SIZE items each.
const PAGE_SIZE = 50;
const MAX_PAGE = 100000;
const pageOf = (value) => Math.min(Math.max(parseInt(value, 10) || 1, 1), MAX_PAGE);

// Bulk page reads, for refreshing many pages at once. An OFFSET query makes
// Postgres step through every row before the page, so page 1,900 reads
// 95,000 index entries to return 50 rows. These read just the rows the pages
// cover, in one query, and split them into pages here.

// /products?page=N: products ids run 1..n with no gaps (products are seeded,
// then only updated), so page N is exactly ids (N-1)*50+1 .. N*50, which
// Postgres can jump to. If ids ever had gaps the ranges would be wrong, so
// that is checked first, falling back to one OFFSET query per page.
async function productPages(client, list) {
  const { rows: [{ contiguous }] } = await client.query(
    "SELECT count(*) = coalesce(max(id), 0) AS contiguous FROM products");
  if (!contiguous) return Promise.all(list.map(async ([key, params]) =>
    [key, await runRead(client, READS[0], params)]));
  const { rows } = await client.query(
    `SELECT pg.n AS _page, p.id, p.name, p.category, p.price
       FROM unnest($1::int[]) AS pg(n)
       JOIN products p ON p.id BETWEEN (pg.n - 1) * ${PAGE_SIZE} + 1 AND pg.n * ${PAGE_SIZE}
      ORDER BY pg.n, p.id`,
    [[...new Set(list.map(([, params]) => params.page))]]
  );
  const byPage = new Map();
  for (const { _page, ...row } of rows) {
    if (!byPage.has(_page)) byPage.set(_page, []);
    byPage.get(_page).push(row);
  }
  return list.map(([key, params]) => [key, byPage.get(params.page) ?? []]);
}

// /categories/:category/products?page=N: Postgres numbers each needed
// category's products in id order (from the (category, id) index) and
// returns only the rows on the requested pages.
async function categoryPages(client, list) {
  const wanted = [...new Map(list.map(([, { category, page }]) => [`${category}|${page}`, { category, page }])).values()];
  const { rows } = await client.query(
    `WITH wanted AS (
       SELECT * FROM unnest($1::text[], $2::int[]) AS w(category, page)
     ), ranked AS (
       SELECT category, id, row_number() OVER (PARTITION BY category ORDER BY id) AS pos
         FROM products WHERE category IN (SELECT category FROM wanted)
     )
     SELECT r.category, w.page AS _page, p.id, p.name, p.price
       FROM ranked r
       JOIN wanted w ON w.category = r.category AND (r.pos - 1) / ${PAGE_SIZE} + 1 = w.page
       JOIN products p ON p.id = r.id
      ORDER BY r.category, w.page, p.id`,
    [wanted.map((w) => w.category), wanted.map((w) => w.page)]
  );
  const byPage = new Map();
  for (const { category, _page, ...row } of rows) {
    const k = `${category}|${_page}`;
    if (!byPage.has(k)) byPage.set(k, []);
    byPage.get(k).push(row);
  }
  return list.map(([key, { category, page }]) => [key, byPage.get(`${category}|${page}`) ?? []]);
}

// Every cached response, keyed by its URL path (plus ?page=N for paged
// reads). The API serves these; the writer re-runs them to refresh the cache
// after a write.
const READS = [
  { route: "/products", paged: true, args: (p) => [p.page],
    sql: `SELECT id, name, category, price FROM products
           ORDER BY id LIMIT ${PAGE_SIZE} OFFSET ($1 - 1) * ${PAGE_SIZE}`,
    bulkPages: productPages },
  { route: "/products/:id", one: true, args: (p) => [Number(p.id) || 0],
    sql: "SELECT id, name, category, price FROM products WHERE id = $1",
    bulk: "SELECT id AS _id, id, name, category, price FROM products WHERE id = ANY($1::int[])" },
  { route: "/categories",
    sql: "SELECT category, count(*)::int AS products FROM products GROUP BY category ORDER BY category" },
  { route: "/categories/:category/products", paged: true, args: (p) => [p.category, p.page],
    sql: `SELECT id, name, price FROM products WHERE category = $1
           ORDER BY id LIMIT ${PAGE_SIZE} OFFSET ($2 - 1) * ${PAGE_SIZE}`,
    bulkPages: categoryPages },
  { route: "/users/:id", one: true, args: (p) => [Number(p.id) || 0],
    sql: "SELECT id, name, email, city FROM users WHERE id = $1",
    bulk: "SELECT id AS _id, id, name, email, city FROM users WHERE id = ANY($1::int[])" },
  // Orders written in the same batch share created_at, so id breaks ties.
  { route: "/users/:id/orders", args: (p) => [Number(p.id) || 0],
    sql: `SELECT o.id, p.name AS product, o.quantity, p.price, o.created_at
            FROM orders o JOIN products p ON p.id = o.product_id
           WHERE o.user_id = $1
           ORDER BY o.created_at DESC, o.id DESC`,
    bulk: `SELECT o.user_id AS _id, o.id, p.name AS product, o.quantity, p.price, o.created_at
             FROM orders o JOIN products p ON p.id = o.product_id
            WHERE o.user_id = ANY($1::int[])
            ORDER BY o.user_id, o.created_at DESC, o.id DESC` },
];

for (const read of READS) {
  read.regex = new RegExp(
    "^" + read.route.replace(/:(\w+)/g, (_, name) => `(?<${name}>[^/]+)`) + "$"
  );
}

// The cache key for a read: the path, plus the page for paged reads.
const cacheKey = (read, path, params) => (read.paged ? `${path}?page=${params.page}` : path);

// Runs a read on an open connection. Returns a row (or null) for `one` reads.
async function runRead(client, read, params) {
  const { rows } = await client.query(read.sql, read.args ? read.args(params) : []);
  return read.one ? rows[0] ?? null : rows;
}

// Runs the reads for many cache keys on one open connection, in bulk: reads
// keyed by an id (`bulk`) take one query for all their keys, paged reads
// (`bulkPages`) one query for all their pages, and the rest (/categories) one
// query each. Returns [key, data] pairs.
async function runReads(client, keys) {
  const out = [];
  const byRead = new Map();
  const pagesByRead = new Map();
  for (const key of keys) {
    const m = matchKey(key);
    if (!m) continue;
    if (m.read.bulkPages) {
      if (!pagesByRead.has(m.read)) pagesByRead.set(m.read, []);
      pagesByRead.get(m.read).push([key, m.params]);
    } else if (m.read.bulk) {
      if (!byRead.has(m.read)) byRead.set(m.read, []);
      byRead.get(m.read).push([key, Number(m.params.id) || 0]);
    } else {
      out.push([key, await runRead(client, m.read, m.params)]);
    }
  }
  for (const [read, list] of pagesByRead) out.push(...(await read.bulkPages(client, list)));
  for (const [read, list] of byRead) {
    const { rows } = await client.query(read.bulk, [list.map(([, id]) => id)]);
    const byId = new Map();
    for (const { _id, ...row } of rows) {
      if (!byId.has(_id)) byId.set(_id, []);
      byId.get(_id).push(row);
    }
    for (const [key, id] of list) {
      const found = byId.get(id) ?? [];
      out.push([key, read.one ? found[0] ?? null : found]);
    }
  }
  return out;
}

// Finds the read for a cache key such as /users/3/orders or /products?page=2.
function matchKey(key) {
  const [path, query = ""] = key.split("?");
  for (const read of READS) {
    const m = read.regex.exec(path);
    if (m) {
      const params = {};
      for (const [k, v] of Object.entries(m.groups ?? {})) params[k] = decodeURIComponent(v);
      if (read.paged) params.page = pageOf(new URLSearchParams(query).get("page"));
      return { read, params };
    }
  }
  return null;
}

// ---- Write queues ----
//
// The API pushes each write onto one of WRITE_QUEUES lists on the queue
// node, chosen by the row it changes, and the writer has one worker per
// list. Both use the same rule, so all writes to a row land on one list and
// are applied in the order they arrived. Only change WRITE_QUEUES (the
// writer's WRITER_CONCURRENCY) while the queues are empty: rows would move
// to other lists, and two workers could apply one row's writes out of order.
const WRITE_QUEUES = Number(process.env.WRITER_CONCURRENCY || 10);
const QUEUE = "writes:queue";   // writes:queue:<n>, FIFO: pushed left, taken right
const STATUS_TTL = 3600;        // queued and failed statuses expire after an hour

// The row each write type changes.
const PARTITIONS = {
  "product.update": (p) => `product:${p.id}`,
  "user.update": (p) => `user:${p.id}`,
  // Inserts don't conflict with updates (the foreign-key check takes a KEY
  // SHARE lock, which UPDATEs of non-key columns don't block), so any queue
  // works; using the user's keeps a user's orders in order.
  "order.create": (p) => `user:${p.user_id}`,
};

function queueFor(type, params) {
  const hash = crypto.createHash("md5").update(PARTITIONS[type](params)).digest();
  return `${QUEUE}:${hash.readUInt32BE(0) % WRITE_QUEUES}`;
}

// Queues a write: its status ("queued") and the job, in one step. Returns
// the write's id. Throws if the queue node is down or full (it never evicts).
async function enqueue(queue, type, params) {
  const id = crypto.randomUUID();
  await queue
    .multi()
    .hSet(`write:${id}`, { status: "queued", type })
    .expire(`write:${id}`, STATUS_TTL)
    .lPush(queueFor(type, params), JSON.stringify({ id, type, params, at: Date.now() }))
    .exec();
  return id;
}

module.exports = {
  WRITE_QUEUES, QUEUE, STATUS_TTL, PARTITIONS, queueFor, enqueue,
  PAGE_SIZE, STALE, sleep, connectRedis, connectQueueRedis, createDb, pack, storeIfVersion,
  READS, pageOf, cacheKey, runRead, runReads, matchKey,
};
