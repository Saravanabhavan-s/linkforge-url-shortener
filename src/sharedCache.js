const BASE = process.env.SHARED_CACHE_URL;

const TIMEOUT_MS = 300;

async function get(key) {
  try {
    const res = await fetch(`${BASE}/get/${encodeURIComponent(key)}`, {
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    if (!res.ok) return undefined;
    const body = await res.json();
    return body.value;
  } catch (err) {
    console.log("Shared cache get failed:", err.message);
    return undefined;
  }
}

async function set(key, value, ttlMs) {
  try {
    await fetch(`${BASE}/set`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ key, value, ttlMs }),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  } catch (err) {
    console.log("shared cache set failed:", err.message);
  }
}

async function del(key) {
  try {
    await fetch(`${BASE}/del/${encodeURIComponent(key)}`, {
      method: "DELETE",
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  } catch (err) {
    console.log("shared cache del failed", err.message);
  }
}

module.exports = { get, set, del };
