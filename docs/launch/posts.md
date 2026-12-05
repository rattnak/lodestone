# Launch posts (#48)

Drafts for review. Nothing here has been posted. Fill in `<VIDEO_URL>` and
`<REPO_URL>` first. Say plainly that the project is source-available and not
open source: the three communities below will check, and the license text is
the first thing they read.

Numbers below come from `docs/BENCHMARKS.md` (Apple M1 Pro, indicative, not a
competitive claim). Re-run them before posting if the code has changed.

---

## Hacker News

**Title** (80 chars max):

    Show HN: Lodestone, a distributed vector database built from scratch in Go

**First comment** (post it yourself right after submitting):

I built this to learn the ideas in Designing Data-Intensive Applications by
implementing them. Everything is written from scratch: an LSM storage engine
(WAL, skiplist memtable, SSTables, bloom filters, compaction), an HNSW index,
Raft (elections, snapshots, membership changes, pre-vote), rendezvous-hash
partitioning, and a small Kafka-like log feeding an embedder.

The part I'm proudest of is the testing. A deterministic simulator drives whole
Raft clusters through seeded message loss, partitions and crashes, and every
failure replays from its seed. It found several real consensus bugs; the devlogs
describe them. There is also a linearizability check (porcupine) over a
replicated register while leaders are killed, and a failover drill that
SIGKILLs the leader of three real processes under load.

Demo video: <VIDEO_URL>. Code and per-phase write-ups: <REPO_URL>.

Limits, so nobody has to ask: it is a learning project, not production
software. The cluster runs as processes on one machine, there is no
authentication on the data API, and the license is source-available, not open
source.

Happy to talk about any of it, especially the Raft bugs.

---

## r/golang

**Title:** I built a distributed vector DB in Go with no database or consensus libraries (LSM, HNSW, Raft)

**Body:**

Lodestone is a learning project: a vector database where every layer is written
from scratch in Go, with only gRPC and protobuf at runtime. The tests and
benchmarks also use porcupine (linearizability) and bbolt (a comparison point).

Go-specific things you might find interesting:

- Raft's tests run on a deterministic simulated network, so a failing seed
  reproduces exactly. The nightly job runs 5000 seeds.
- The HNSW visited set is a pooled, generation-stamped buffer; that cut
  allocations per search from 52.8 KB to 13.0 KB.
- The LSM point lookup reads one index interval into a pooled buffer instead of
  wrapping each read in a bufio.Reader: 2.7 µs and 21 allocs became 1.1 µs and
  3 allocs.
- `cluster-local` supervises real child processes. Testing it meant re-executing
  the test binary as a fake node.

A known rough edge I have not fixed yet: a data race between `Server.Serve` and
`Stop` that the tests tripped over; it is written up in the Phase 7 devlog.

Video: <VIDEO_URL>. Repo: <REPO_URL>. It is source-available (read and study),
not open source.

---

## r/databases

**Title:** Lodestone: building a vector database from the storage engine up (LSM, HNSW, Raft, partitioning)

**Body:**

A learning project that implements the layers of a distributed database rather
than gluing libraries together. Design choices worth discussing:

- **Storage:** LSM tree. Against bbolt on 100-byte values it was faster on
  non-fsync writes (3.6 µs vs 42.6 µs) and point reads (1.1 µs vs 1.5 µs); with
  fsync on every write both are limited by the disk (5.9 ms vs 11.4 ms). Bloom
  filters make misses about 0.23 µs.
- **Index:** HNSW, recall at least 0.98 against brute force at ef=64, search
  316 µs against 1.55 ms brute force on 20k 64-dimensional vectors.
- **Replication:** Raft with snapshots, membership change, pre-vote and
  check-quorum reads.
- **Partitioning:** rendezvous hashing with live rebalancing and scatter-gather
  search.
- **Correctness:** deterministic fault simulation plus linearizability checking
  of a real replicated register.

Benchmarks are on one laptop and indicative only. It is not production
software. Write-ups per phase, video <VIDEO_URL>, and code at <REPO_URL>
(source-available, not open source).

---

## Posting notes

- Post to HN on a weekday morning US time; do not ask for upvotes anywhere.
- Stay in the thread for the first couple of hours. Expect questions about
  the license, why not use an existing Raft library, and recall at scale.
- Check each subreddit's self-promotion rules before posting.
