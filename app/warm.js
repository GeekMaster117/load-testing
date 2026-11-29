// Pre-warms the cache: fills every key the API serves, straight from
// Postgres, before traffic arrives. Run it before a load test:
//
//   docker compose run --rm --no-deps api node warm.js
//
// It takes one read slot, so it pays the 3-4s connection cost once, then
// reads whole tables in a few queries and builds each response exactly as
// the API would. It fills keys that are missing or already stale, and leaves
// fresh ones alone so it never overwrites newer data from the writer.
//
// Each key gets the usual randomised soft and hard TTLs (see pack in
// shared.js), so the warmed keys go stale gradually rather than all at once.
const { PAGE_SIZE, connectRedis, createDb, pack } = require("./shared");

const enc = encodeURIComponent;

// SET unless the key holds a value that is still fresh. Reads the soft TTL
// from the start of the stored value ({"soft":<ms>,...}).
const SET_UNLESS_FRESH = `
  local cur = redis.call('GET', KEYS[1])
  if cur then
    local soft = tonumber(string.match(cur, '^{"soft":(%d+)'))
    if soft and soft > tonumber(ARGV[3]) then return 0 end
  end
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
  return 1`;

const chunk = (list, size) =>
  Array.from({ length: Math.ceil(list.length / size) }, (_, i) => list.slice(i * size, (i + 1) * size));

async function load(client) {
  const products = (await client.query(
    "SELECT id, name, category, price FROM products ORDER BY id")).rows;
  const users = (await client.query(
    "SELECT id, name, email, city FROM users ORDER BY id")).rows;
  const categories = (await client.query(
    "SELECT category, count(*)::int AS products FROM products GROUP BY category ORDER BY category")).rows;
  const orders = (await client.query(
    `SELECT o.user_id, o.id, p.name AS product, o.quantity, p.price, o.created_at
       FROM orders o JOIN products p ON p.id = o.product_id
      ORDER BY o.user_id, o.created_at DESC, o.id DESC`)).rows;
  return { products, users, categories, orders };
}

// Every cache key and its value, in the shape the API's own queries return.
function* entries({ products, users, categories, orders }) {
  yield ["/categories", categories];

  for (const p of products) yield [`/products/${p.id}`, p];
  for (const [i, page] of chunk(products, PAGE_SIZE).entries()) yield [`/products?page=${i + 1}`, page];

  const byCategory = new Map();
  for (const { id, name, category, price } of products) {
    if (!byCategory.has(category)) byCategory.set(category, []);
    byCategory.get(category).push({ id, name, price });
  }
  for (const [category, list] of byCategory)
    for (const [i, page] of chunk(list, PAGE_SIZE).entries())
      yield [`/categories/${enc(category)}/products?page=${i + 1}`, page];

  const byUser = new Map(users.map((u) => [u.id, []]));
  for (const { user_id, ...order } of orders) byUser.get(user_id)?.push(order);
  for (const u of users) {
    yield [`/users/${u.id}`, u];
    yield [`/users/${u.id}/orders`, byUser.get(u.id)];
  }
}

async function main() {
  const redis = connectRedis();
  await redis.connect();
  const db = createDb(redis);

  const started = Date.now();
  const data = await db.run("read", load, { slotTimeoutMs: 60000 });
  console.log(`read from Postgres in ${((Date.now() - started) / 1000).toFixed(1)}s`);

  let written = 0, skipped = 0;
  const all = [...entries(data)];
  for (const batch of chunk(all, 2000)) {
    const now = String(Date.now());
    const results = await Promise.all(batch.map(([key, data]) => {
      const { value, ttl } = pack(data);
      return redis.eval(SET_UNLESS_FRESH, { keys: [key], arguments: [value, String(ttl), now] });
    }));
    for (const r of results) r ? written++ : skipped++;
  }

  const memory = /used_memory_human:(\S+)/.exec(await redis.info("memory"))?.[1];
  console.log(
    `warmed ${written} keys (${skipped} already fresh) in ${((Date.now() - started) / 1000).toFixed(1)}s; ` +
    `Redis now uses ${memory}`
  );
  await redis.quit();
}

main().catch((err) => { console.error(err); process.exit(1); });
