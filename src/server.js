// nginx conf

// ======================================================================
// 1. IMPORTS
// ======================================================================

const express = require("express");
const { DatabaseSync } = require("node:sqlite");
const LRUCache = require("./lru"); // our own LRU cache (hash map + doubly linked list)
const { hashCode } = require("./codes"); // sha256 -> base62 short code
const { fixedWindow, tokenBucket, slidingWindowLog } = require("rate-limiter"); // our own rate limiter package

// ======================================================================
// 2. CONFIGURATION (every setting can be overridden with an environment variable)
// ======================================================================

const PORT = process.env.PORT || 3000;
const DB_FILE = process.env.DB_FILE || "urls.db"; // use ":memory:" for a throwaway database (the tests do)
const BASE_URL = process.env.BASE_URL || "http://localhost:3000"; // prefix of the short links we return

// Cache settings
const CACHE_SIZE = Number(process.env.CACHE_SIZE) || 1000; // max links kept in the LRU cache
const CACHE_TTL_MS = Number(process.env.CACHE_TTL_MS) || 60000; // an entry may stay in the cache this long (safety net against stale data)
// How PUT /:code keeps the cache correct:
//   "invalidate"   -> delete the cache entry; the next read refills it (cache-aside)
//   "writethrough" -> write the new value into the cache together with the DB
const CACHE_MODE = process.env.CACHE_MODE || "invalidate";

// How short codes are made:
//   "random" -> random characters, retry if the code is already taken
//   "hash"   -> sha256 of the URL (same URL = same code); on a collision, retry with a salt
const CODE_MODE = process.env.CODE_MODE || "random";
const HASH_CODE_LENGTH = 7; // 62^7 = about 3.5 trillion possible codes
const MAX_CODE_ATTEMPTS = 5; // how many times we try to find a free code before giving up (503)
const RATE_LIMIT_MAX = Number(process.env.RATE_LIMIT_MAX) || 10; // requests allowed per window, per IP
const RATE_LIMIT_WINDOW_MS = Number(process.env.RATE_LIMIT_WINDOW_MS) || 60000; // window length: 1 minute
const RATE_LIMIT_MODE = process.env.RATE_LIMIT_MODE || "bucket";
const RATE_LIMIT_REFILL_PER_SEC =
  Number(process.env.RATE_LIMIT_REFILL_PER_SEC) || 1;
// Alias rules
const ALIAS_RE = /^[a-zA-Z0-9_-]{3,20}$/; // 3-20 letters, digits, _ or -
const RESERVED = ["shorten", "stats", "health"]; // words that must not be used as an alias (they clash with routes)

// ======================================================================
// 3. APP AND IN-MEMORY STATE
// ======================================================================

const app = express();
const cache = new LRUCache(CACHE_SIZE);
const sharedCache = process.env.SHARED_CACHE_URL
  ? require("./sharedCache")
  : null;

// pendingClicks = the "tea master's hand tally": code -> clicks counted in memory but not yet written to the DB.
const pendingClicks = new Map();

// ======================================================================
// 4. MIDDLEWARE
// ======================================================================

app.use(express.json()); // parses JSON request bodies into req.body
function makeLimter() {
  if (RATE_LIMIT_MODE === "fixed") {
    return fixedWindow({ max: RATE_LIMIT_MAX, windowMs: RATE_LIMIT_WINDOW_MS });
  }
  if (RATE_LIMIT_MODE == "sliding") {
    return slidingWindowLog({
      max: RATE_LIMIT_MAX,
      windowMs: RATE_LIMIT_WINDOW_MS,
    });
  }
  return tokenBucket({
    capacity: RATE_LIMIT_MAX,
    refillPerSecond: RATE_LIMIT_REFILL_PER_SEC,
  });
}

const limiter = makeLimter();
// Logging middleware: runs for every request. When the response finishes, prints method, url, status code and time taken (ms).
// next() passes the request on to the next handler.
app.use((req, res, next) => {
  const start = Date.now();
  res.on("finish", () => {
    console.log(req.method, req.url, res.statusCode, Date.now() - start);
  });
  next();
});

// ======================================================================
// 5. DATABASE (connection, table, migrations, index)
// ======================================================================

const db = new DatabaseSync(DB_FILE);

db.exec(
  "CREATE TABLE IF NOT EXISTS urls(code Text Primary Key, long_url text not null)",
);

// addColumnIfMissing: safe, repeatable migration. Looks at the table's existing columns (PRAGMA table_info)
// and runs ALTER TABLE ... ADD COLUMN only if the column is not there yet. Safe to run on every startup.
function addColumnIfMissing(column, definition) {
  const cols = db
    .prepare("PRAGMA table_info(urls)")
    .all()
    .map((c) => c.name);
  if (!cols.includes(column)) {
    db.prepare(`Alter table urls add column ${column} ${definition}`).run();
  }
}

addColumnIfMissing("created_at", "INTEGER");
addColumnIfMissing("click_count", "INTEGER NOT NULL DEFAULT 0");
addColumnIfMissing("expires_at", "INTEGER");

// Indexing for faster lookups
db.exec(
  "CREATE INDEX IF NOT EXISTS idx_urls_long_url ON urls(long_url, expires_at)",
);

// ======================================================================
// 6. CLICK BUFFER (write-behind: count in memory, save to the DB in batches)
// ======================================================================

// flushClicks: writes ALL pending click counts to the DB in ONE transaction (one disk sync instead of hundreds).
// 1) copy the tally and clear it  2) BEGIN, add each count to click_count, COMMIT  3) on failure, ROLLBACK and put the counts back so none are lost.
function flushClicks() {
  if (pendingClicks.size === 0) return;

  const batch = new Map(pendingClicks);
  pendingClicks.clear();
  const update = db.prepare(
    "UPDATE urls SET click_count = click_count + ? WHERE code = ?",
  );
  try {
    db.exec("BEGIN");
    for (const [code, n] of batch) {
      update.run(n, code);
    }
    db.exec("COMMIT");
  } catch (err) {
    console.log("flush failed, keeping the counts", err);
    try {
      db.exec("ROLLBACK");
    } catch {}
    for (const [code, n] of batch) {
      pendingClicks.set(code, (pendingClicks.get(code) || 0) + n);
    }
  }
}

// Every 2 seconds, write the tally into the database.
setInterval(flushClicks, 2000);
// shutdown: called on Ctrl+C (SIGINT) or a normal stop (SIGTERM). Saves the last tally, then exits.
// A hard kill (kill -9) or a crash cannot be caught, so up to 2 seconds of clicks can be lost.
function shutdown() {
  flushClicks();
  process.exit(0);
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

// ======================================================================
// 7. HELPERS
// ======================================================================

// randomCode: makes a random 6-character short code (letters + digits) using base 36.
// Two links can get the same code (collision) - the PRIMARY KEY catches that when we insert.
// (To force collisions while testing, temporarily return something tiny like "c" + Math.floor(Math.random() * 3).)
function randomCode() {
  return Math.random().toString(36).substring(2, 8);
}

// makeCode: picks the short code for a URL, depending on CODE_MODE.
// attempt = 0 on the first try. In "hash" mode a retry hashes "url#attempt" (the "#attempt" is a salt),
// because hashing the same text again would give the same code and collide again.
function makeCode(longUrl, attempt) {
  if (CODE_MODE === "hash") {
    const input = attempt === 0 ? longUrl : longUrl + "#" + attempt;
    return hashCode(input, HASH_CODE_LENGTH);
  }
  return randomCode();
}

// isUniqueError: true when the DB error is "UNIQUE constraint failed", i.e. that code/alias already exists.
// Used to tell a collision (retry or 409) apart from a real error (500).
function isUniqueError(err) {
  return String(err.message).includes("UNIQUE constraint failed");
}

// saveUrl: inserts one row (code, long url, created time, optional expiry; expiresAt = null means never expires).
// Throws a UNIQUE error if the code already exists.
async function saveUrl(code, longUrl, expiresAt = null) {
  db.prepare(
    "INSERT into urls (code, long_url , created_at , expires_at) VALUES (? , ? , ? , ?)",
  ).run(code, longUrl, Date.now(), expiresAt);
}

async function cacheGet(code) {
  if (sharedCache) return sharedCache.get(code);
  return cache.get(code);
}

async function cacheSet(code, entry) {
  if (sharedCache) return sharedCache.set(code, entry, CACHE_TTL_MS);
  cache.set(code, entry, CACHE_TTL_MS);
}

async function cacheDelete(code) {
  if (sharedCache) return sharedCache.del(code);
  cache.delete(code);
}

// findUrl: cache-aside lookup. 1) look in the LRU cache (hit -> return)  2) on a miss, read the DB, store { longUrl, expiresAt } in the cache.
// Returns null when the code does not exist. The expiry check is done by the caller, because it must run on cache hits too.
async function findUrl(code) {
  const cached = await cacheGet(code);
  if (cached !== undefined) {
    console.log("cache hit", code);
    return cached;
  }
  console.log("cache miss", code);
  const row = db
    .prepare("Select long_url , expires_at from urls where code = ?")
    .get(code);
  if (!row) return null;
  const entry = { longUrl: row.long_url, expiresAt: row.expires_at };
  await cacheSet(code, entry, CACHE_TTL_MS);
  return entry;
}

// ======================================================================
// 8. ROUTES (order matters: Express uses the first route that matches)
// ======================================================================

// POST /shorten: creates a short link.
// Checks: ttlSeconds valid (400), url present (400), alias valid (400) / taken (409).
// With no alias and no ttl, the same url reuses its never-expiring code (200). Otherwise it makes a code with makeCode() (random or hash, see CODE_MODE), retrying up to MAX_CODE_ATTEMPTS times on collision (201, else 503).
app.post("/shorten", limiter, async (req, res) => {
  try {
    const longUrl = req.body.url;
    const alias = req.body.alias;
    const ttlSeconds = req.body.ttlSeconds;
    let expiresAt = null;
    if (ttlSeconds !== undefined) {
      if (
        typeof ttlSeconds !== "number" ||
        !Number.isFinite(ttlSeconds) ||
        ttlSeconds <= 0
      ) {
        return res
          .status(400)
          .json({ error: "ttlSeconds must be a positive number" });
      }
      expiresAt = Date.now() + ttlSeconds * 1000;
    }

    if (!longUrl) {
      return res.status(400).json({
        error: "Url missing",
      });
    }
    if (alias) {
      if (!ALIAS_RE.test(alias) || RESERVED.includes(alias)) {
        return res.status(400).json({
          error: "Invalid alias",
        });
      } else {
        try {
          await saveUrl(alias, longUrl, expiresAt);
          return res.status(201).json({
            shortUrl: `${BASE_URL}/${alias}`,
          });
        } catch (err) {
          if (isUniqueError(err)) {
            return res.status(409).json({
              error: "Alias already taken",
            });
          }
          throw err;
        }
      }
    }
    let reuse = null;
    if (expiresAt === null) {
      reuse = db
        .prepare(
          "SELECT code FROM urls WHERE long_url = ? AND expires_at IS NULL LIMIT 1",
        )
        .get(longUrl);
    }
    if (reuse) {
      return res.status(200).json({ shortUrl: `${BASE_URL}/${reuse.code}` });
    }
    for (let i = 0; i < MAX_CODE_ATTEMPTS; i++) {
      const code = makeCode(longUrl, i);
      try {
        await saveUrl(code, longUrl, expiresAt);
        return res.status(201).json({
          shortUrl: `${BASE_URL}/${code}`,
        });
      } catch (err) {
        if (!isUniqueError(err)) throw err;
        console.log("collision, retry", i + 1);
      }
    }
    return res.status(503).json({ error: "Could not generate a unique code" });
  } catch (err) {
    console.log(err);
    res.status(500).json({
      error: "Something went wrong",
    });
  }
});

app.get("/health", (req, res) => {
  res.json({ status: "ok", port: PORT });
});

// GET /:code: the redirect. 404 if unknown, 410 if expired (checked on every read, even cache hits),
// otherwise counts the click in memory (pendingClicks) and redirects with 302 (302 so browsers do not cache it and every click reaches us).
app.get("/:code", async (req, res) => {
  try {
    const entry = await findUrl(req.params.code);
    if (!entry) {
      return res.status(404).json({
        error: "Short link not found",
      });
    }
    if (entry.expiresAt !== null && entry.expiresAt <= Date.now()) {
      return res.status(410).json({ error: "Link expired" });
    }
    pendingClicks.set(
      req.params.code,
      (pendingClicks.get(req.params.code) || 0) + 1,
    );

    res.redirect(302, entry.longUrl);
  } catch (err) {
    console.log(err);
    res.status(500).json({
      error: "Something went wrong",
    });
  }
});

// GET /stats/:code: returns the link's details (code, long url, created_at, click_count, expires_at); 404 if unknown.
// click_count should be the DB value PLUS the clicks still waiting in pendingClicks.
app.get("/stats/:code", (req, res) => {
  const row = db
    .prepare(
      "SELECT code , long_url , created_at , click_count , expires_at from urls where code = ?",
    )
    .get(req.params.code);
  if (!row) return res.status(404).json({ error: "Short link not found" });
  return res.json({
    ...row,
    click_count: row.click_count + (pendingClicks.get(req.params.code) || 0),
  });
});

// DELETE /:code: removes a link. 404 if it does not exist, 204 (no body) on success.
// Order matters: DB first, then the cache. If we cleared the cache first, another request could refill it
// from the still-existing row and the deleted link would keep working (stale cache).
// pendingClicks is cleared too so the click buffer does not try to update a row that is gone.
app.delete("/:code", async (req, res) => {
  const result = db
    .prepare("DELETE FROM urls WHERE code = ?")
    .run(req.params.code);
  if (result.changes === 0) {
    return res.status(404).json({ error: "Not found" });
  }
  await cacheDelete(req.params.code);
  pendingClicks.delete(req.params.code);
  return res.status(204).end();
});

// PUT /:code: changes where a link points. Body: { "url": "..." }. 400 if url is missing, 404 if the code is unknown.
// DB first, then the cache. The cache is fixed according to CACHE_MODE (see section 2).
app.put("/:code", async (req, res) => {
  const { url } = req.body;
  if (!url) {
    return res.status(400).json({ error: "url is required" });
  }
  const row = db
    .prepare("SELECT expires_at FROM urls WHERE code = ?")
    .get(req.params.code);
  if (!row) {
    return res.status(404).json({ error: "Not found" });
  }

  // Only the destination changes. code, expires_at, click_count and created_at stay as they are.
  db.prepare("UPDATE urls SET long_url = ? WHERE code = ?").run(
    url,
    req.params.code,
  );

  // writethrough: put the NEW value in the cache now (the next read is a hit).
  // invalidate: just delete the old entry (the next read is a miss and refills it from the DB).
  if (CACHE_MODE === "writethrough") {
    await cacheSet(
      req.params.code,
      { longUrl: url, expiresAt: row.expires_at },
      CACHE_TTL_MS,
    );
  } else {
    await cacheDelete(req.params.code);
  }

  return res.json({ ok: true });
});

// ======================================================================
// 9. START
// ======================================================================

app.listen(PORT, () => console.log("Server running on port " + PORT));
