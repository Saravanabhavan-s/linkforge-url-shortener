const express = require("express");

const PORT = process.env.CACHE_PORT || 4000;
const SWEEP_MS = 30000;

const app = express();
app.use(express.json());

const store = new Map();

app.post("/set", (req, res) => {
  const { key, value, ttlMs } = req.body;
  if (!key || value === undefined || typeof ttlMs !== "number" || ttlMs <= 0) {
    return res.status(400).json({
      error: "need key , value and a positive ttlMs",
    });
  }
  store.set(key, { value, expiresAt: Date.now() + ttlMs });
  console.log("SET", key);
  return res.status(201).json({
    ok: true,
  });
});

app.get("/get/:key", (req, res) => {
  const key = req.params.key;
  const item = store.get(key);
  if (!item) {
    console.log("GET miss", key);
    return res.status(404).json({
      error: "not found",
    });
  }
  if (Date.now() > item.expiresAt) {
    store.delete(key);
    console.log("GET expired", key);
    return res.status(404).json({
      error: "not found",
    });
  }
  console.log("GET hit", key);
  return res.json({ value: item.value });
});

app.delete("/del/:key", (req, res) => {
  store.delete(req.params.key);
  console.log("DEL", req.params.key);
  return res.status(204).end();
});

setInterval(() => {
  const now = Date.now();
  for (const [key, item] of store) {
    if (now > item.expiresAt) store.delete(key);
  }
}, SWEEP_MS);

app.listen(PORT, () => console.log("mini-cache running on port " + PORT));
