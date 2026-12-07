const http = require("http");
const servers = [3001, 3002, 3003];
const CHECK_INTERVAL_MS = 2000;
const CHECK_TIMEOUT_MS = 1000;
const FAIL_LIMIT = 2;
const RECOVER_LIMIT = 2;

const status = {};

for (const port of servers) {
  status[port] = { alive: true, fails: 0, oks: 0 };
}

function aliveServers() {
  return servers.filter((port) => status[port].alive);
}

function recordResult(port, ok) {
  const s = status[port];
  if (ok) {
    s.fails = 0;
    if (!s.alive) {
      s.oks++;
      if (s.oks >= RECOVER_LIMIT) {
        ((s.alive = true), (s.oks = 0));
        console.log("port", port, "is back");
      }
    }
  } else {
    s.oks = 0;
    s.fails++;
    if (s.alive && s.fails >= FAIL_LIMIT) {
      s.alive = false;
      console.log("port", port, "marked DEAD");
    }
  }
}

function checkOne(port) {
  let reported = false;
  const report = (ok) => {
    if (reported) return;
    reported = true;
    recordResult(port, ok);
  };
  const req = http.get(
    {
      host: "localhost",
      port: port,
      path: "/health",
      timeout: CHECK_TIMEOUT_MS,
    },
    (res) => {
      res.resume();
      report(res.statusCode === 200);
    },
  );
  req.on("timeout", () => req.destroy());
  req.on("error", () => report(false));
}

setInterval(() => servers.forEach(checkOne), CHECK_INTERVAL_MS);

let next = 0;
function pickServer() {
  const alive = aliveServers();
  if (alive.length === 0) return null;
  const port = alive[next % alive.length];
  next++;
  return port;
}
// forward: sends the client's request to one backend server on `port`, and streams the answer back.
// clientReq/clientRes = the user's side; proxyReq/proxyRes = our side talking to the backend.
// tries counts the servers already attempted, so a dead server fails over to the next one but never loops forever.
function forward(clientReq, clientRes, port, tries = 0) {
  const proxyReq = http.request(
    {
      host: "localhost",
      port: port,
      path: clientReq.url,
      method: clientReq.method,
      headers: clientReq.headers,
    },
    (proxyRes) => {
      clientRes.writeHead(proxyRes.statusCode, {
        ...proxyRes.headers,
        "x-served-by": String(port),
      });
      proxyRes.pipe(clientRes);
    },
  );

  // If the backend is down (e.g. ECONNREFUSED): retry on the next server in the round-robin order. After all servers have been tried, reply 502 Bad Gateway.
  proxyReq.on("error", () => {
    recordResult(port, false);
    const retryPort = pickServer();
    if (tries < servers.length - 1 && retryPort !== null) {
      // next: round-robin pointer - the index of the server that should get the next request.
      console.log("port", port, "is down, retrying on", retryPort);
      forward(clientReq, clientRes, retryPort, tries + 1);
    } else {
      clientRes.writeHead(502, { "Content-Type": "application/json" });
      clientRes.end(JSON.stringify({ error: "Bad Gateway" }));
    }
  });
  clientReq.pipe(proxyReq);
}

// The load balancer itself: for each incoming request pick the next server in rotation (round robin) and forward the request to it.
const lb = http.createServer((clientReq, clientRes) => {
  const port = pickServer();
  if (port === null) {
    clientRes.writeHead(503, { "Content-Type": "application/json" });
    clientRes.end(JSON.stringify({ error: "No healthy servers" }));
    return;
  }
  forward(clientReq, clientRes, port, 0);
});

lb.listen(3000, () => console.log("load balancer on 3000"));
