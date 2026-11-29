import http from "k6/http";
import { check } from "k6";
import { Counter, Rate } from "k6/metrics";

const BASE_URL = __ENV.BASE_URL || "http://haproxy";
// Share of requests that are writes, e.g. WRITE_RATIO=0.05 for 5%.
const WRITE_RATIO = Number(__ENV.WRITE_RATIO ?? 0.1);

// Share of reads served from Redis (HIT, STALE or WAIT) instead of the
// database. A failed read (no X-Cache header) counts as a miss.
const cacheHits = new Rate("cache_hits");
// The same reads as a counter tagged by outcome (HIT, STALE, WAIT, MISS, ERROR).
// k6 exports a Rate as one running average for the whole test, which can't
// show a drop; the dashboard plots this counter per second instead.
const cacheReads = new Counter("cache_reads");

const PRODUCTS = 100000;
const USERS = 10000;
const PAGE_SIZE = 50;
const CATEGORIES = ["electronics", "books", "kitchen", "sports", "toys",
                    "garden", "beauty", "music", "clothing", "office"];
const CITIES = ["Bengaluru", "London", "Tokyo", "Berlin", "Toronto", "Dubai"];
const rand = (n) => Math.floor(Math.random() * n) + 1; // 1..n, uniform
const pick = (list) => list[rand(list.length) - 1];

// 1..n, skewed: the hot 20% of values get 80% of requests. The hot values are
// scattered over the range (multiplying by a prime coprime with n is a
// permutation), so hot products land on many pages and in every category.
function skewed(n) {
  const hot = Math.max(1, Math.floor(n * 0.2));
  const k = Math.random() < 0.8 ? rand(hot) : hot + rand(n - hot);
  return ((k * 7919) % n) + 1;
}
// Pages are skewed towards the start: page 1 is the most visited.
const page = (pages) => Math.ceil(pages * Math.random() ** 3);

// Each entry builds a random request; `name` groups metrics per endpoint.
const READS = [
  () => ({ name: "GET /products", path: `/products?page=${page(PRODUCTS / PAGE_SIZE)}` }),
  () => ({ name: "GET /products/:id", path: `/products/${skewed(PRODUCTS)}` }),
  () => ({ name: "GET /categories", path: "/categories" }),
  () => ({
    name: "GET /categories/:category/products",
    path: `/categories/${pick(CATEGORIES)}/products?page=${page(PRODUCTS / CATEGORIES.length / PAGE_SIZE)}`,
  }),
  () => ({ name: "GET /users/:id", path: `/users/${skewed(USERS)}` }),
  () => ({ name: "GET /users/:id/orders", path: `/users/${skewed(USERS)}/orders` }),
];

// Writes are skewed the same way: popular items are also the ones changed.
const WRITES = [
  // Change a product's price, and sometimes move it to another category.
  () => ({
    name: "PATCH /products/:id",
    method: "PATCH",
    path: `/products/${skewed(PRODUCTS)}`,
    body:
      Math.random() < 0.2
        ? { category: pick(CATEGORIES) }
        : { price: (rand(20000) / 100).toFixed(2) },
  }),
  // Move a user to another city.
  () => ({
    name: "PATCH /users/:id",
    method: "PATCH",
    path: `/users/${skewed(USERS)}`,
    body: { city: pick(CITIES) },
  }),
  // Place an order.
  () => ({
    name: "POST /users/:id/orders",
    method: "POST",
    path: `/users/${skewed(USERS)}/orders`,
    body: { product_id: skewed(PRODUCTS), quantity: rand(3) },
  }),
];

export const options = {
  stages: [
    { duration: "30s", target: 10 },  // warm up
    { duration: "1m", target: 10 },   // hold
    { duration: "30s", target: 50 },  // ramp up
    { duration: "1m", target: 50 },   // hold
    { duration: "30s", target: 100 }, // ramp up to 100 users
    { duration: "2m", target: 100 },  // hold
    { duration: "1m", target: 500 },  // ramp up to 500 users
    { duration: "2m", target: 500 },  // hold
    { duration: "1m", target: 1000 }, // ramp up to 1000 users
    { duration: "2m", target: 1000 }, // hold at peak
    { duration: "1m", target: 0 },    // ramp down
  ],
  // Leave out the per-URL tag so random IDs don't create thousands of series.
  systemTags: ["status", "method", "name", "group", "check", "error_code", "scenario"],
  thresholds: {
    http_req_duration: ["p(95)<5000"], // 95% of requests under 5s
    http_req_failed: ["rate<0.01"],    // under 1% errors
  },
};

export default function () {
  if (Math.random() < WRITE_RATIO) {
    const { name, method, path, body } = pick(WRITES)();
    const res = http.request(method, `${BASE_URL}${path}`, JSON.stringify(body), {
      headers: { "Content-Type": "application/json" },
      tags: { name },
    });
    check(res, { "write accepted (202)": (r) => r.status === 202 });
  } else {
    const { name, path } = pick(READS)();
    const res = http.get(`${BASE_URL}${path}`, { tags: { name } });
    check(res, { "status is 200": (r) => r.status === 200 });
    const cache = res.headers["X-Cache"] ?? "ERROR";
    cacheHits.add(cache === "HIT" || cache === "STALE" || cache === "WAIT");
    cacheReads.add(1, { cache });
  }
}
