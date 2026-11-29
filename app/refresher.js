// The refresher: rebuilds cache keys from the database, in bulk.
//
// Two kinds of key come here:
//   refresh:pending  keys a write couldn't update from its own data (e.g. the
//                    category pages a product moved between). Done first.
//   refresh:stale    keys the API served past their soft TTL.
//
// Each round takes up to REFRESH_BATCH_SIZE keys and re-reads them on one
// connection (one query per kind of key, see runReads in shared.js), so the
// 3-4s connection cost is paid once per round. It is read work, so it uses
// read connection slots.
const express = require("express");
const { STALE, sleep, connectRedis, createDb, storeIfVersion, runReads } = require("./shared");

const PENDING = "refresh:pending";
const LOOPS = Number(process.env.REFRESHERS || 2);
const BATCH = Number(process.env.REFRESH_BATCH_SIZE || 2000);

const redis = connectRedis();
const db = createDb(redis);
const stats = { pending: 0, stale: 0, rounds: 0, failures: 0 };
let stopping = false;

// Takes the next keys: pending first, then stale. A stale key that was
// refreshed since it was reported (fresh again, or gone) is dropped.
async function nextKeys() {
  const pending = await redis.sPop(PENDING, BATCH);
  let stale = pending.length < BATCH ? await redis.sPop(STALE, BATCH - pending.length) : [];
  if (stale.length) {
    const now = Date.now();
    const values = await redis.mGet(stale);
    stale = stale.filter((_, i) => values[i] !== null && JSON.parse(values[i]).soft <= now);
  }
  return { pending, stale };
}

// Bumps each key's version before reading, and saves only if the version is
// still its own, so an older fill (an API miss, another loop holding older
// data) can't overwrite what it saves, and a writer's patch after it wins.
async function bumpVersions(keys) {
  const tx = redis.multi();
  for (const key of keys) tx.incr(`gen:${key}`);
  return new Map((await tx.exec()).map((v, i) => [keys[i], v]));
}

async function loop() {
  while (!stopping) {
    const { pending, stale } = await nextKeys();
    const keys = [...new Set([...pending, ...stale])];
    if (!keys.length) { await sleep(200); continue; }
    try {
      const versions = await bumpVersions(keys);
      const fresh = await db.run("read", (client) => runReads(client, keys), { retries: Infinity });
      await Promise.all(fresh.map(([key, data]) => storeIfVersion(redis, key, data, versions.get(key))));
      stats.pending += pending.length;
      stats.stale += keys.length - pending.length;
      stats.rounds++;
    } catch (err) {
      console.error("refresh failed, will retry:", err.message);
      stats.failures++;
      if (pending.length) await redis.sAdd(PENDING, pending);
      if (stale.length) await redis.sAdd(STALE, stale);
      await sleep(1000);
    }
  }
}

const app = express();
app.get("/metrics", async (req, res) => {
  const [pending, stale] = await Promise.all([redis.sCard(PENDING), redis.sCard(STALE)]);
  res.type("text/plain").send(
    [
      // Keys waiting to be rebuilt, and keys rebuilt so far.
      `refresh_pending{reason="write"} ${pending}`,
      `refresh_pending{reason="stale"} ${stale}`,
      `refresh_keys_total{reason="write"} ${stats.pending}`,
      `refresh_keys_total{reason="stale"} ${stats.stale}`,
      `refresh_rounds_total ${stats.rounds}`,
      `refresh_failures_total ${stats.failures}`,
      "",
    ].join("\n")
  );
});

const port = Number(process.env.PORT || 4100);
let server;
redis.connect().then(() => {
  server = app.listen(port, () => console.log(`refresher listening on ${port}: ${LOOPS} loops of up to ${BATCH} keys`));
  for (let n = 0; n < LOOPS; n++) loop();
});

process.on("SIGTERM", () => {
  stopping = true;
  server?.close();
  setTimeout(() => redis.quit().finally(() => process.exit(0)), 5000);
});
