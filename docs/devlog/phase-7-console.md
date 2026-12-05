# Phase 7 — The live console

*November 2026*

The database had no face. Phase 7 gives it one: a web console that shows the
cluster breathing — throughput, storage internals, the partition ring, and
per-group Raft state — and runs real semantic searches.

## The bridge

A browser can't speak gRPC, and it can't reach a raw gRPC stream. So the node
runs an HTTP **gateway** (`internal/gateway`) that serves the single-page
dashboard from its own origin and translates:

- **`/api/telemetry`** — relays the `WatchTelemetry` gRPC stream to the browser
  as Server-Sent Events. Each snapshot (memtable bytes, SSTable count, indexed
  vectors, operation counters) becomes a JSON frame.
- **`/api/topology`** — the partition/Raft layout from `ClusterAdmin.Describe`.
  A standalone node reports `{"standalone": true}` instead of failing.
- **`/api/search`** — a vector or (with Ollama) text query against the live
  index, returning cited document chunks.

Serving the page same-origin is what lets the strict browser sandbox reach
these endpoints at all.

## The design

The console leans into Lodestone's namesake — a lodestone is a magnetic
navigating stone — so the hash ring reads as a compass/instrument, with a warm
magnetite-bronze brand accent against a cool slate control-room ground and cyan
telemetry lines. Monospace carries the data (it reads as "instrument"); a sans
carries the prose. It's theme-aware in both directions and respects reduced
motion.

The panels follow information-design rules rather than document typography:
the summary (vectors, throughput) sits in the header; state is encoded in form
as well as number — a leader is a colored node on the ring and a green pill in
the Raft table; throughput sparklines get an area fill, a faint baseline, and
an emphasized endpoint.

## Running it

```sh
# a 3-node cluster
lodestone cluster -addr 127.0.0.1:7601 -data ./n1 -bootstrap
lodestone cluster -addr 127.0.0.1:7602 -data ./n2 -seeds 127.0.0.1:7601
lodestone cluster -addr 127.0.0.1:7603 -data ./n3 -seeds 127.0.0.1:7601

# the console
lodestone dashboard -server 127.0.0.1:7601   # → http://localhost:8437
```

## Update: node controls

The first version left out the one thing the design mockup had: clicking a node
to kill it. Operating on a real node from an unauthenticated web page is the
wrong default, so it waited until the controls could be built to be hard to
misuse. They exist now, and so does what a kill-the-leader demo needs behind
them.

### Who owns a node

A cluster node is a plain `lodestone cluster` process that nothing owned, so
nothing could crash one on demand and bring it back. `internal/supervisor`
is that owner. It starts, kills (SIGKILL, the way a crash looks) and restarts
child processes and reports each as stopped, running, killed or crashed. It
never restarts a node by itself: the point is that a person, or a drill, decides
when the cluster gets it back.

`lodestone cluster-local` runs a whole local cluster under it, one process per
node, with logs in `<data>/logs`:

```sh
lodestone cluster-local -nodes 3 -dashboard 127.0.0.1:8437 -admin
```

### Making the controls hard to misuse

The admin API (`POST /api/nodes/{id}/kill`, `/start`, `GET /api/nodes`) is built
as a stack of independent refusals, each tested on its own:

- **Off by default.** Without `-admin` the routes do not exist and answer 404
  like any unknown path. The console hides the panel when it sees that.
- **A bearer token**, generated at startup and shown once as a link. It is
  accepted only in the `Authorization` header, never in a URL or cookie. The
  link carries it in the `#fragment`, which is never sent to a server or written
  to an access log; the page reads it and removes it from the address bar. It is
  held in memory only.
- **Loopback only.** Requests from any non-loopback address are refused, and the
  listen address must itself be loopback. A bare `:8437` would bind every
  interface, so `-admin` rejects it before any node starts.
- **Same-origin.** A request with an `Origin` header that is not the host it was
  sent to is refused even with a valid token.

Each of those checks was disabled in turn to confirm a test fails, so the
negative tests are not vacuous. There is no rate limiting on failed tokens: with
256 bits of entropy on loopback, guessing is not the threat.

In the page, kill is a two-step inline confirmation rather than a browser dialog,
which would block the page and anything driving it. The Partitions panel logs
leader changes (`p3: new leader 127.0.0.1:7602 (term 2)`), so a kill is visibly
followed by its re-election.

### Keeping the console alive while nodes die

A console pointed at one node loses its telemetry the moment that node is
killed. `client.DialAny` takes every node's address and lets gRPC use the first
that answers and move to the next when the connection drops. Failover is per
connection, not per call: the first RPC after the serving node dies can fail,
and the next succeeds, which the console's reconnect and poll loops already
absorb.

### Throughput that survives a reload

The charts used to derive rates in the browser from a 60-point array, so a
reload emptied them. The gateway now keeps a ring of per-second rates fed by its
own telemetry stream and serves it at `/api/history`; the page seeds from it and
extends it live, with a 1m/5m/15m range. A counter that goes backwards (a server
restart) rebaselines instead of recording a sample, so a restart never shows up
as a wrapped `uint64` spike; a silence longer than a few seconds breaks the
line, so an outage reads as a gap.

### The demo's claim, as a test

"Kill the leader and the cluster keeps serving" is now a test
(`TestFailoverDrillKeepsServingAndStaysLinearizable`). Three real node
processes, four concurrent clients, then SIGKILL the node leading the most
partitions, restart it, and do the same to the next leader. The recorded history
is checked with porcupine. In passing runs the cluster served a few hundred
operations (180 to 390 across runs) during each three-second outage, was never silent for much more than
a second, and the history of about 1,600 operations was linearizable.

Two details are worth the space. A write whose outcome the client never learned
is recorded as *pending*, never assumed not to have happened. And the first
version of the drill timed out inside porcupine: clients retried every 10ms, so
during failover, while a client's connection was briefly down, each retry failed
instantly and minted another pending write: 130 to 216 of them
in two runs, enough to make porcupine time out. Backing off after a
failure keeps the history checkable without weakening what is asserted.

### Rough edges, and what became of them

Found while building this. They were written up unfixed at first and fixed
afterwards, each with a test that fails without the fix.

- **`Serve` and `Stop` raced.** `Server.Serve` assigned its gRPC server on its
  own goroutine while `Stop` read it with no lock, so stopping a server that was
  still starting tripped `-race` and could skip the graceful stop. The gRPC
  server is now built in the constructor (`Server` and `ClusterServer`, which
  had the same shape). This was also the cause of one gateway test that failed
  once and could not be reproduced: under CPU load and `-race` the same failure
  appears within a few dozen runs, and its stack points at `Stop`'s read of that
  field. `ClusterServer.Stop` is also safe to call twice now; a second call used
  to panic with "close of closed channel".
- **SIGTERM hung while a dashboard was attached.** `GracefulStop` waits for
  every RPC, and a `WatchTelemetry` stream never ends by itself. `grpcstop.Within`
  now lets in-flight RPCs finish for five seconds and then cuts off whatever is
  left. A node with a dashboard attached takes about five seconds to exit. The
  supervisor's SIGKILL escalation stays as the backstop.
- **The integration test could not see a founder re-bootstrap.** A persisted
  group reopens the same way either way, so no outcome differs. The test now
  records the arguments of every real launch and asserts that only the founder's
  first launch bootstraps and that the supervisor marks relaunches as restarts.
  Making the supervisor lose that flag, which used to pass, now fails it.
- **Failed admin tokens were unlimited.** Five wrong tokens in a row now lock
  the admin API for 30 seconds, correct token included, so guessing cannot
  continue through the lockout. A request with no credentials does not count,
  and neither does one refused for being cross-origin or non-loopback, so a web
  page cannot lock the operator out. A local process still can; that is accepted
  because it could already reach the nodes directly.

Still open: the data API has no authentication, and everything runs on one
machine.
