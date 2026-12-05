# Demo video script (#46)

Target: 2:30. One continuous screen recording of a terminal and the console,
no cuts during the failover so the viewer sees it is real.

## Before recording

- Ollama running, with `ollama pull nomic-embed-text` done. Ingestion and
  text search need it. (Not rehearsed on the machine that wrote this script:
  it had no Ollama. Do one dry run end to end first.)
- Clean state: `rm -rf ./local-cluster ./ingest`.
- Browser window about 1280x800, console zoomed so the charts are readable.
- Two terminals side by side: A runs the cluster, B runs ingestion.

## Shot list

| Time | On screen | Say |
|---|---|---|
| 0:00 | README architecture diagram | "Lodestone is a vector database I built from scratch in Go: storage engine, HNSW index, Raft, sharding. No database or consensus libraries." |
| 0:15 | Terminal A: `go run ./cmd/lodestone cluster-local -nodes 3 -dashboard 127.0.0.1:8437 -admin` | "One command starts three real node processes and the console." |
| 0:30 | Open the printed link. Nodes panel shows 3 running, one leader | "The link carries a one-time admin token. The page strips it from the URL after reading it." |
| 0:45 | Terminal B: `go run ./cmd/lodestone ingest -data ./ingest -server 127.0.0.1:7601 -sources wikipedia,hackernews` | "Live Wikipedia edits and Hacker News stories go into an append-only log, get embedded, and are upserted into the cluster." |
| 1:00 | Throughput chart climbing; partitions panel filling | "Writes are spread over 8 partitions by rendezvous hashing, each replicated three ways." |
| 1:20 | Semantic Search box: type a concept, not a keyword (e.g. "distributed consensus") | "This embeds the query, searches every partition, and returns the closest chunks." |
| 1:45 | Nodes panel: click Kill on the leader, then confirm | "Now I kill the leader. A real SIGKILL on a real process." |
| 1:55 | Election log shows a new leader and a higher term; throughput dips and recovers | "The others notice, elect a new leader, and writes resume." |
| 2:05 | Run the same search again. It still answers | "Reads and writes kept working, and the data is intact." |
| 2:15 | Click Start on the killed node; it rejoins | "Restarting it brings it back into the group." |
| 2:25 | Show `go test -race ./cmd/lodestone -run Drill` passing | "The same scenario runs as a test, and the recorded history is checked for linearizability." |

## Things not to claim

- Do not call it production-ready or open source. It is source-available,
  all rights reserved (see LICENSE).
- The failover is for node processes on one machine. Do not imply
  multi-datacenter behavior.
- Throughput numbers come from Ollama embedding speed, not the database. Do
  not quote them as database performance; use `docs/BENCHMARKS.md` for that.
- Expect a brief pause in writes during election. Narrate it rather than
  trimming it out.

## After recording

Link the video from the README and from the launch posts in `posts.md`.
