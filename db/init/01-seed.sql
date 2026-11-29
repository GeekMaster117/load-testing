-- Safe to re-run: rebuilds the sample data from scratch.
-- 100,000 products in 10 categories, 10,000 users, 200,000 orders: far more
-- distinct responses than the cache can hold.
DROP TABLE IF EXISTS orders, users, products;

CREATE TABLE products (
  id       SERIAL PRIMARY KEY,
  name     TEXT NOT NULL,
  category TEXT NOT NULL,
  price    NUMERIC(10, 2) NOT NULL
);

CREATE TABLE users (
  id    SERIAL PRIMARY KEY,
  name  TEXT NOT NULL,
  email TEXT NOT NULL UNIQUE,
  city  TEXT NOT NULL
);

CREATE TABLE orders (
  id         SERIAL PRIMARY KEY,
  user_id    INT NOT NULL REFERENCES users (id),
  product_id INT NOT NULL REFERENCES products (id),
  quantity   INT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  -- The write that created the order (null for seeded ones). Unique, so a
  -- batch applied twice (after a writer crash) can't insert an order twice.
  write_id   UUID UNIQUE
);

-- Categories are spread evenly (id % 10), so each holds 10,000 products.
INSERT INTO products (name, category, price)
SELECT 'Product ' || g,
       (ARRAY['electronics', 'books', 'kitchen', 'sports', 'toys',
              'garden', 'beauty', 'music', 'clothing', 'office'])[g % 10 + 1],
       round((5 + random() * 495)::numeric, 2)
FROM generate_series(1, 100000) AS g;

INSERT INTO users (name, email, city)
SELECT 'User ' || g,
       'user' || g || '@example.com',
       (ARRAY['Bengaluru', 'London', 'Tokyo', 'Berlin', 'Toronto', 'Dubai',
              'Madrid', 'Sofia', 'Shanghai', 'Sao Paulo'])[g % 10 + 1]
FROM generate_series(1, 10000) AS g;

-- About 20 orders per user, over the last year.
INSERT INTO orders (user_id, product_id, quantity, created_at)
SELECT 1 + floor(random() * 10000)::int,
       1 + floor(random() * 100000)::int,
       1 + floor(random() * 3)::int,
       now() - random() * interval '365 days'
FROM generate_series(1, 200000);

-- Orders by user (GET /users/:id/orders), buyers of a product (cache keys a
-- product change affects), and category pages in id order.
CREATE INDEX orders_user_id_idx ON orders (user_id);
CREATE INDEX orders_product_id_idx ON orders (product_id);
CREATE INDEX products_category_id_idx ON products (category, id);

ANALYZE;
