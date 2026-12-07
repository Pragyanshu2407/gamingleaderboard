# Real-Time Gaming Leaderboard using Redis: A Key-Value NoSQL Approach

Complete project reference for writing the report. Every number in this file comes from a run on the project machine, and every behaviour described is in the code.

---

## 1. Abstract

This project builds a real-time gaming leaderboard on Redis and demonstrates, with measurements, why a key-value store with a native sorted data structure fits the leaderboard problem better than a relational database. Players play a 30-second tapping game ("Click Rush") from their own devices. Every batch of taps updates several Redis Sorted Sets in a single transaction and publishes an event on a Pub/Sub channel. A FastAPI server relays those events to browsers over Server-Sent Events (SSE), so a projector-screen leaderboard re-ranks within a fraction of a second, without page refresh. A benchmark loads 100,000 and 1,000,000 players into both Redis and PostgreSQL and compares top-10, player-rank and score-update operations, singly and under concurrent load.

**Headline result:** the rank lookup is where the two systems diverge. At 1,000,000 players Redis answers in about 1.5 ms (flat as data grows) while PostgreSQL takes about 56.6 ms (38x slower), and under a concurrent mix of updates and rank lookups PostgreSQL throughput falls to 191 ops/s against 2,678 ops/s for Redis.

---

## 2. Problem statement and motivation

A leaderboard needs three things at once:

1. **Frequent writes**: every point scored changes a player's total.
2. **Ordered reads**: show the top N, and tell any player "you are rank R".
3. **Live delivery**: viewers should see changes as they happen.

In a relational database, ranking is computed by sorting or counting at query time. "What is player X's rank?" becomes `SELECT COUNT(*) WHERE score > X.score`, which must walk every row with a higher score. The cost grows with the number of players. A key-value store with a sorted-set structure keeps data **ordered at all times**, so rank is a lookup, not a computation.

The project's thesis: *a leaderboard alone is just a feature; showing why a key-value store fits better than SQL, with evidence, is what makes it a NoSQL project.*

---

## 3. Objectives

- Model a leaderboard using Redis native types (Sorted Set, Hash, Pub/Sub, TTL).
- Provide REST endpoints for submit-score, top-N, player rank and neighbours.
- Provide all-time, daily, weekly and per-game boards.
- Push score changes to browsers in real time.
- Build a playable demo game and projector dashboard.
- Quantify Redis vs PostgreSQL at 100k and 1M players, including concurrent load.

---

## 4. Technology stack

| Layer | Technology | Role |
|---|---|---|
| Database | Redis 7 (Docker image `redis:7-alpine`) | Sorted Sets, Hash, Pub/Sub, TTL |
| Comparison DB | PostgreSQL 16 (Docker image `postgres:16-alpine`) | Relational baseline for benchmarks |
| API server | Python 3.13, FastAPI, Uvicorn | REST endpoints and SSE streaming |
| Redis client (server) | `redis.asyncio` (redis-py) | Async commands and Pub/Sub |
| Redis client (scripts) | `redis` (sync) | Simulator and benchmark |
| PostgreSQL client | `psycopg` 3 | Benchmark |
| Frontend | Plain HTML, CSS, JavaScript | `play.html`, `board.html` (no framework) |
| Live push | Server-Sent Events (`EventSource`) | Server to browser stream |
| Charts | matplotlib | Benchmark chart |
| Orchestration | Docker Compose | Starts Redis and PostgreSQL |

**Design decision, Python instead of Spring Boot:** the original brief listed Spring Boot in its build order but supplied a Python/FastAPI architecture diagram. The Python architecture was implemented. The data model, endpoints, SSE flow and benchmark are identical in concept to the Spring Boot version (`StringRedisTemplate.opsForZSet()` corresponds to redis-py sorted-set commands).

---

## 5. System architecture

```
 Player browsers (play.html)
        |  POST /score   (batched every 200 ms)
        v
 FastAPI + Uvicorn ---- ZINCRBY / HSET / EXPIRE / PUBLISH ---->  Redis
        ^                                                          |
        |      SUBSCRIBE lb:updates (redis.asyncio) <--------------+
        |
        v  SSE /stream
 Projector browser (board.html)

 simulator.py / benchmark.py ----> Redis (and PostgreSQL) directly
```

### 5.1 Components

| Component | File | Responsibility |
|---|---|---|
| API server | `app/main.py` | REST endpoints, Redis pipeline, SSE streaming, page serving |
| Player page | `app/static/play.html` | Name entry, tap button, batching, countdown, final rank |
| Board page | `app/static/board.html` | Top-10 table, animations, board selector, Start/Reset |
| Simulator | `simulator.py` | Seeds ~1000 bot players and random updates directly into Redis |
| Benchmark | `benchmark.py` | Redis vs PostgreSQL comparison, writes tables and a chart |
| Infrastructure | `docker-compose.yml` | Redis and PostgreSQL containers |

### 5.2 Project structure

```
Real Time Gaming Leaderboard/
  app/
    main.py              FastAPI application
    static/play.html     player page
    static/board.html    projector board page
  simulator.py           bot score generator
  benchmark.py           Redis vs PostgreSQL benchmark
  docker-compose.yml     Redis + PostgreSQL
  requirements.txt       fastapi, uvicorn, redis, psycopg[binary], matplotlib
  README.md              short run guide
  PROJECT_REPORT.md      this file
  benchmark_results.md   generated tables
  benchmark_results.json generated raw numbers
  benchmark_chart.png    generated chart
```

### 5.3 Ports

| Service | Port | Note |
|---|---|---|
| FastAPI | 8080 | bound to `0.0.0.0` so other devices on the network can connect |
| Redis | 6379 | |
| PostgreSQL | 5433 (container 5432) | remapped because a local PostgreSQL already used 5432 on the dev machine |

---

## 6. Redis data model (core of the NoSQL argument)

| Key pattern | Redis type | Stores | TTL | Why this type |
|---|---|---|---|---|
| `lb:global` | Sorted Set | player to total score | none | Always sorted; O(log N) update and rank |
| `lb:daily:{yyyy-MM-dd}` | Sorted Set | daily scores | 2 days | Expires on its own, no cleanup job |
| `lb:weekly:{yyyy-Www}` | Sorted Set | weekly scores | 14 days | Same pattern, ISO week (`%G-W%V`) |
| `lb:game:{gameId}` | Sorted Set | per-game scores | none | One board per game (default game id `clickrush`) |
| `player:{id}` | Hash | name, country, level, avatar, last_seen | none | Profile fields with no fixed schema |
| `lb:updates` | Pub/Sub channel | JSON score-change events | n/a | Pushes live updates to subscribers |
| `game:state` | String | round end time (epoch seconds) | duration + 5 s | Server-authoritative countdown |

### 6.1 Why a Sorted Set

A Sorted Set stores unique members, each with a floating-point score, and keeps them ordered by score. Internally Redis uses a **skip list** (ordered traversal and rank by position) paired with a **hash table** (direct member lookup). Consequences:

| Command | Purpose | Complexity |
|---|---|---|
| `ZINCRBY key delta member` | Add points to a player | O(log N) |
| `ZREVRANGE key 0 9 WITHSCORES` | Top 10 (highest first) | O(log N + M), M = items returned |
| `ZREVRANK key member` | Rank, 0-based from the top | O(log N) |
| `ZSCORE key member` | A player's score | O(1) |
| `ZREVRANGE key start stop` | Window around a player | O(log N + M) |

Because the structure is already ordered, none of these re-sorts or scans the data set.

### 6.2 Why TTL for daily and weekly boards

The daily and weekly boards are separate keys named by date. After a day or week the key simply stops being written, and `EXPIRE` removes it automatically. A relational design would need a scheduled cleanup job or a partitioning scheme. `EXPIRE` is refreshed on every write (2 days for daily, 14 days for weekly), so a board lives for its period plus a grace window.

### 6.3 Why a Hash for profiles

`player:{id}` holds arbitrary fields without a table definition. A new attribute (for example `avatar`) requires no migration. The API writes `name` and `last_seen` on every score, plus `country` and `avatar` when supplied, and keeps a `level` field initialised to 0 with `HINCRBY`.

### 6.4 Why Pub/Sub

Pub/Sub decouples writers from listeners. The API publishes one event per score update to `lb:updates`; any number of subscribers (one per open board page) receive it. No polling is needed.

---

## 7. How it works: end-to-end data flow

### 7.1 Write path (a player taps)

1. The player taps the button on `play.html`. Each tap increments a local `pending` counter and the on-screen score immediately (no network wait).
2. A timer runs every **200 ms**. If `pending > 0`, the page calls `submitScore(player, points)`, which sends `POST /score?player=<name>&points=<n>` (points capped at 1000 per request; failed sends are re-queued).
3. The server executes **one transactional pipeline** (`MULTI/EXEC`):
   - `ZINCRBY lb:global points player`
   - `ZINCRBY lb:daily:<today> points player`, then `EXPIRE` (2 days)
   - `ZINCRBY lb:weekly:<ISO week> points player`, then `EXPIRE` (14 days)
   - `ZINCRBY lb:game:<game> points player`
   - `HSET player:<name> name last_seen [country avatar]`
   - `HINCRBY player:<name> level 0`
4. After the pipeline, the server runs `PUBLISH lb:updates {"player","points","score","game"}`.
5. The response returns the player's new total.

Batching is the reason the system is efficient: a player tapping 8 times a second produces about 5 requests a second (one per 200 ms), not 8, and each request is one network round trip for all the Redis commands.

### 7.2 Read path and live push (the board)

1. `board.html` opens `new EventSource('/stream?n=10&board=<selected>')`.
2. For each connection the server creates its own `redis.asyncio` client and Pub/Sub subscription to `lb:updates`.
3. The server sends an **initial snapshot** (top N) immediately, so the board is never empty on load.
4. When an event arrives, the server marks the stream "dirty". At most once every **100 ms** (`MIN_PUSH_INTERVAL`) it re-reads `ZREVRANGE ... WITHSCORES` and sends an SSE message with `{top: [...], last: <event>}`. Bursts from many players are coalesced into one push.
5. `start` and `reset` events are also forwarded as named SSE events (`event: start`, `event: reset`) so the board's timer and table can react.
6. Idle connections receive a `: keepalive` comment every 15 seconds so proxies and browsers do not close them.
7. When the browser disconnects, the generator's `finally` block unsubscribes and closes the connection, so no subscriber leaks.

### 7.3 Board rendering and animation

`board.html` keeps a map from player name to its DOM row. Each row is absolutely positioned and moved with `transform: translateY(index * 74px)`. A CSS `transition` on `transform` makes rows **slide** to their new rank. When a player's score changes, the row gets a `flash` class (green background) that is removed on the next frame, so the background fades back. New players start below the list and slide in; players who leave the top 10 are removed.

### 7.4 Round control (the "start signal")

- `POST /start?duration=30` stores `game:state` = (now + duration) with a TTL and publishes a `start` event.
- `GET /state` returns `{status, remaining_ms}` computed **on the server**, so every device uses the same clock regardless of its own clock drift.
- `play.html` polls `/state` every 500 ms, enables the tap button while `remaining_ms > 0`, and counts down locally between polls. When the round ends it flushes pending taps and fetches `/rank/<name>` to display the player's all-time rank.

### 7.5 Simulator and benchmark path

`simulator.py` and `benchmark.py` talk to Redis directly through redis-py. They bypass the API, so **they do not trigger Pub/Sub events** unless `simulator.py --live` is used. Seed bots before opening the board, or run with `--live` while a board is open.

---

## 8. REST API reference

| Method and path | Parameters | Returns |
|---|---|---|
| `POST /score` | `player` (1-32 chars), `points` (1-1000), `game` (default `clickrush`), optional `country`, `avatar` | `{player, added, score}` |
| `GET /top/{n}` (alias `/leaderboard/top/{n}`) | `board` = `global`, `daily`, `weekly`, `game`; `game` | list of `{rank, player, score}`; n clamped to 1-100 |
| `GET /rank/{player}` (alias `/players/{player}/rank`) | `board`, `game` | `{player, rank, score, board, profile}`; 404 if absent |
| `GET /around/{player}` (alias `/players/{player}/around`) | `n` (default 5), `board`, `game` | `{player, rank, neighbours: [...]}` |
| `POST /start` | `duration` 5-300 (default 30) | `{status, remaining_ms}` |
| `GET /state` | none | `{status: running or idle, remaining_ms}` |
| `POST` or `DELETE /reset` | none | `{deleted: <key count>}`; removes all `lb:*`, `player:*`, `game:state` |
| `GET /stream` | `n` (1-50), `board`, `game` | SSE stream |
| `GET /play`, `GET /board` | none | the HTML pages |
| `GET /docs` | none | Swagger UI (auto-generated by FastAPI) |

### 8.1 Neighbours (±N) logic

```
pos   = ZREVRANK key player          # 0-based position from the top
start = max(0, pos - n)
rows  = ZREVRANGE key start (pos + n) WITHSCORES
rank of row i = start + i + 1
```

This is the "ZREVRANGE with an offset from their rank" requirement.

### 8.2 Validation

FastAPI query constraints reject bad input with HTTP 422 (empty or over-long names, points outside 1-1000). Unknown board names return HTTP 400. Rank or neighbours for a player not on the board return HTTP 404.

---

## 9. Frontend details

### 9.1 `play.html` (player)

- Name entry screen, then the game screen.
- Large circular **TAP** button; disabled (greyed) unless a round is running.
- Clicks use `pointerdown` so touch devices respond instantly.
- Score counter increments locally for instant feedback; the server is updated by the 200 ms batch.
- `submitScore(player, points)` is the **single integration point**: any other game only needs to call this function.
- `fetch` uses `keepalive: true` so a final flush is not lost when the page closes.

### 9.2 `board.html` (projector)

- Dropdown to switch between All-time, Today, This week and Click Rush boards (reconnects the SSE stream with `board=` set).
- **Start 30s round** and **Reset** buttons (Reset asks for confirmation).
- Large countdown timer driven by the `start` event, showing the time remaining, then "End".
- Status line shows "live" when the stream is connected and "reconnecting…" on error (`EventSource` retries automatically).

---

## 10. The simulator

`simulator.py` options: `--players` (default 1000), `--updates` (default 20000), `--rate` (updates/s, 0 = max speed), `--live` (also publish events), `--redis` URL.

It creates 1000 profiles `bot0000`...`bot0999` (random country, level, avatar) and then applies random 1-50 point increments to the global, daily, weekly and game boards using un-transacted pipelines flushed every 500 updates. Measured: **20,000 updates for 1,000 players in about 1.5 seconds**.

---

## 11. Why NoSQL: benchmark study (strongest section)

### 11.1 Setup

| Item | Detail |
|---|---|
| Data | 100,000 then 1,000,000 players with random integer scores 0-1,000,000 |
| Redis | one Sorted Set `bench:lb` (separate from demo keys), members `p1...pN` |
| SQL | table `scores(player_id INT PRIMARY KEY, score BIGINT)` plus an index on `score DESC` |
| Machine | single Windows 11 laptop, both databases in Docker Desktop, Python clients over loopback |
| Redis config | persistence disabled (`--save "" --appendonly no`) |
| PostgreSQL config | `shared_buffers=512MB`, `fsync=off`, `synchronous_commit=off` (tuned in SQL's favour, so the comparison is not a strawman) |
| Single-operation test | 500 iterations per operation (SQL rank uses max(20, iters/20) = 25 iterations because each takes long) |
| Concurrent test | 16 threads, 10 seconds, each thread loops 70 % update / 30 % rank lookup, one connection per thread |
| Metrics | mean, p50, p95, p99 latency; throughput (ops/s) |

### 11.2 Operations compared

| Operation | Redis | SQL equivalent |
|---|---|---|
| Top 10 | `ZREVRANGE 0 9 WITHSCORES` | `SELECT player_id, score FROM scores ORDER BY score DESC LIMIT 10` |
| Player rank | `ZREVRANK` | `SELECT COUNT(*)+1 FROM scores WHERE score > (SELECT score FROM scores WHERE player_id = ?)` |
| Update score | `ZINCRBY` | `UPDATE scores SET score = score + ? WHERE player_id = ?` |

### 11.3 Results, single operations (mean / p95 latency in ms)

**100,000 players** (load time: Redis 1.6 s, SQL 0.5 s)

| Operation | Redis mean / p95 | SQL mean / p95 | SQL slower by |
|---|---|---|---|
| Top 10 | 1.492 / 3.397 | 2.235 / 4.147 | 1x |
| Player rank | 1.431 / 3.098 | 11.075 / 17.264 | 8x |
| Update score | 0.986 / 2.520 | 2.269 / 4.451 | 2x |

**1,000,000 players** (load time: Redis 22.1 s, SQL 4.6 s)

| Operation | Redis mean / p95 | SQL mean / p95 | SQL slower by |
|---|---|---|---|
| Top 10 | 2.130 / 3.676 | 1.635 / 3.064 | 1x (SQL slightly faster) |
| Player rank | 1.479 / 2.641 | 56.632 / 84.579 | **38x** |
| Update score | 1.723 / 3.136 | 1.686 / 3.283 | 1x (tie) |

### 11.4 Results, concurrent mix (16 threads, 70 % update / 30 % rank)

| Players | Engine | ops/s | p50 ms | p95 ms | p99 ms |
|---|---|---|---|---|---|
| 100,000 | Redis | 3,007 | 4.72 | 10.28 | 13.69 |
| 100,000 | PostgreSQL | 1,497 | 5.16 | 36.20 | 55.14 |
| 1,000,000 | Redis | 2,678 | 5.21 | 12.13 | 16.35 |
| 1,000,000 | PostgreSQL | 191 | 3.37 | 351.51 | 645.33 |

### 11.5 Interpretation

1. **Rank is the gap.** Redis rank lookup stays about 1.4-1.5 ms from 100k to 1M players. That time is almost entirely the network round trip, so the operation itself is effectively constant in practice (O(log N)). PostgreSQL's `COUNT(*) WHERE score > ?` must count every row ranked above the player, so latency grows roughly in proportion to N: 11 ms to 57 ms, a 5x increase for a 10x data increase.
2. **Concurrency amplifies it.** At 1M players PostgreSQL throughput fell from 1,497 to 191 ops/s (about 8x lower) and p99 latency reached 645 ms, because slow rank queries consume CPU and contend with updates. Redis fell only about 11 % (3,007 to 2,678 ops/s) and its p99 stayed near 16 ms.
3. **Top 10 and single updates are a tie, honestly reported.** With an index on `score`, PostgreSQL can read the highest 10 rows directly and update one row by primary key about as fast as Redis. Redis's advantage is therefore not "faster at everything" but "rank stays cheap at any scale" plus a simpler, built-in model.
4. **Why Redis wins on rank:** the skip list stores span counts, so the rank of a member is computed by summing spans while descending, in O(log N), without touching other members.

### 11.6 Threats to validity (state these in the report)

- Both databases ran in Docker on Windows with Python clients, so absolute latencies include client and loopback overhead (the roughly 1.4 ms Redis floor is mostly that overhead). The trend, not the absolute values, is the evidence.
- Redis persistence was off and PostgreSQL durability was relaxed (`fsync=off`), so neither number reflects a durable production setup.
- Random integer scores cause ties; Redis orders ties by member name while SQL `COUNT(*) WHERE score > x` ranks tied players equally, so ranks of tied players may differ by a small amount.
- Table load times are not comparable: PostgreSQL loads server-side with `generate_series`, while Redis loads over the network in pipelined batches.
- One run per configuration on one machine; no repetition or confidence intervals.
- Only a B-tree index on `score` was tested for SQL (`--no-index` is available to show the un-indexed case).
- SQL could be made faster for rank with approximate or cached strategies (materialised rank tables, order-statistic trees via extensions), at the cost of complexity; Redis provides exact rank natively.

### 11.7 Reproducing

```bash
python benchmark.py --sizes 100000 1000000 --iters 500 --threads 16 --seconds 10
```

Outputs `benchmark_results.md`, `benchmark_results.json` and `benchmark_chart.png` (three bar charts, log-scale latency, Redis vs PostgreSQL, per operation and size).

---

## 12. Redis vs SQL: conceptual comparison for the report

| Aspect | Redis (key-value / data-structure store) | PostgreSQL (relational) |
|---|---|---|
| Ordering | Maintained on write (skip list) | Computed on read, or via index |
| Rank of one player | O(log N) | O(N) count (or index range scan proportional to rank) |
| Schema | Schema-less (Hash fields added freely) | Fixed columns, migrations |
| Expiry | Native `EXPIRE` on any key | Scheduled job or partition drop |
| Live push | Native Pub/Sub | LISTEN/NOTIFY exists, but a separate mechanism |
| Data location | In memory (fast, limited by RAM) | On disk with cache (larger than RAM) |
| Durability | Optional (RDB snapshots, AOF) | Strong by default (WAL) |
| Query flexibility | Limited (access by key and by rank/score) | Rich (joins, aggregates, ad-hoc SQL) |
| Best use | Leaderboards, counters, sessions, caches, rate limits | Transactional, relational, analytical data |

**Balanced conclusion:** Redis is the right store for the hot, ranked, real-time view. In production it is usually paired with a relational database as the system of record (history, accounts, anti-cheat audit), with Redis holding the live leaderboard.

---

## 13. Live demo plan

### 13.1 Setup

| Device | Runs | Role |
|---|---|---|
| Laptop A (projector) | Docker (Redis), FastAPI server, `/board` page | Server and big-screen leaderboard |
| Laptop B | `docker compose exec redis redis-cli MONITOR` | Shows raw Redis commands arriving live |
| 3 player devices | `/play` page in a browser | The three players |

- Put all devices on **one phone hotspot**. College Wi-Fi often has client isolation, which blocks device-to-device traffic.
- Players open `http://<laptop-A-IP>:8080/play`.
- Windows may need an inbound firewall rule for TCP port 8080.

### 13.2 Demo script

1. Show `redis-cli`: `ZINCRBY`, `ZREVRANGE`, `ZREVRANK`, `TTL` on a daily key.
2. Open `/board` on the projector.
3. Players join with names and wait.
4. Press **Start 30s round**. Players tap. The board re-ranks with sliding rows; `MONITOR` on Laptop B shows `zincrby`, `expire`, `hset`, `publish` streaming in.
5. When the timer ends, each player sees their all-time rank.
6. Switch the board selector to Today, This week and Click Rush to show the other keys.
7. Show the benchmark chart and the rank gap.

---

## 14. Verification performed

| Test | Method | Result |
|---|---|---|
| REST endpoints | `curl`: `/score`, `/top/5`, `/players/alice/rank`, `/around/alice?n=1`, `/top/5?board=daily` | Correct values and ordering; daily key created |
| Server-side keys | `redis-cli keys`, `ttl` on daily key | Keys `lb:global`, `lb:daily:...`, `lb:weekly:...`, `lb:game:clickrush`, `player:*` present; TTL set |
| SSE stream | `curl -N /stream` while posting a score and a start | Snapshot, live update with `last` event, and `start` event all received |
| Simulator | 1000 players, 20000 updates | Completed in 1.5 s |
| Benchmark | 100k and 1M | Results in section 11 |
| Board page | Browser screenshot with seeded bots | Rendered correctly, status "live" |
| Player flow | Browser: join, `/start?duration=6`, 40 taps | Button locked before start, unlocked with countdown, 40 on screen = 40 on server, locked after, rank #1 displayed |
| Live push to board | Read board DOM in a second tab | Row `tester 40` appeared without refresh |
| Rank-swap | Posted scores for 2-3 players | Rows swapped positions (translateY 0 and 74 px) in the correct order; new player added at #3; changed rows got the flash class |

**Not tested:** real phones over a hotspot; smoothness of the animation judged by eye; load beyond the benchmark (many simultaneous SSE clients).

---

## 15. How to run from scratch

Prerequisites: Docker Desktop, Python 3.11+.

```bash
docker compose up -d
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
.venv\Scripts\python -m uvicorn app.main:app --host 0.0.0.0 --port 8080
```

Then open `http://localhost:8080/board` and `http://localhost:8080/play`.

Optional:

```bash
.venv\Scripts\python simulator.py --players 1000 --updates 20000
.venv\Scripts\python simulator.py --live --rate 50
.venv\Scripts\python benchmark.py --sizes 100000 1000000
```

redis-cli practice:

```
ZINCRBY lb:global 10 alice
ZREVRANGE lb:global 0 9 WITHSCORES
ZREVRANK lb:global alice
ZREVRANGE lb:global 0 4 WITHSCORES
TTL lb:daily:2026-11-16
SUBSCRIBE lb:updates
```

---

## 16. Design decisions and rationale

| Decision | Reason |
|---|---|
| One transactional pipeline per score | Atomic across boards and one network round trip |
| Publish after the pipeline | Subscribers see the new state when they re-read the board |
| Subscriber per SSE connection, coalesced at 100 ms | Keeps the board smooth under many events without flooding browsers |
| Server-authoritative timer (`remaining_ms`) | Immune to client clock drift |
| Client-side batching every 200 ms | Cuts request volume; still sub-second visible latency |
| SSE instead of WebSocket | One-directional push is all that is needed; works over plain HTTP with built-in reconnect |
| Separate keys per period with TTL | Natural expiry, no cleanup job |
| `bench:lb` key and a separate `scores` table | Benchmark never touches demo data |
| Plain HTML/JS, no framework | Minimal moving parts; time goes into the NoSQL part |

---

## 17. Limitations and known issues

- **No authentication.** A player is just a name; anyone can submit any name or score. `/reset` and `/start` are open to everyone.
- **No anti-cheat.** The server does not require a round to be running to accept `/score`; only the page enforces it. Points per request are capped at 1000 but request count is not limited.
- **Name collisions.** Two players with the same name share one score.
- **Publish is not part of the transaction.** If the server crashes between the pipeline and `PUBLISH`, data is saved but no live event fires (the next event or reconnect corrects the board).
- **Pub/Sub is fire-and-forget.** A disconnected subscriber misses events (the board re-fetches the full top N on each push and on reconnect, so state self-heals).
- **Dates use the server's local time zone**, so "daily" rolls over at the server's midnight.
- **A stream follows one board.** Daily, weekly and game views reconnect with a different `board` parameter. Pub/Sub events are not filtered by board, so a score update causes a re-read even on a board that did not change.
- **Persistence is off** in the demo Redis; stopping the container loses scores.
- **Memory-bound.** Redis holds the data in RAM; 1M players is small (tens of MB) but a much larger set needs sizing or sharding.
- **Redis ties** sort by member name, not by who reached the score first.
- **Single Redis instance**, no replication or clustering.

---

## 18. Future work

- Authentication and signed score submissions; rate limiting; server-side round validation.
- Redis persistence (AOF) and replication; Redis Cluster for horizontal scale.
- PostgreSQL as a system of record with a write-behind from Redis.
- Tie-break by earliest achievement (encode timestamp into the score).
- WebSocket for bidirectional features (chat, matchmaking).
- Filter Pub/Sub by board; per-game channels.
- A friends-only leaderboard using set intersections (`ZINTERSTORE`).
- More games through `submitScore(player, points)`.
- Repeat benchmarks on native Linux, with multiple runs and confidence intervals; add `--no-index` results to the report.

---

## 19. Glossary

| Term | Meaning |
|---|---|
| NoSQL | Databases that do not use the relational table model; includes key-value, document, column and graph stores |
| Key-value store | Data is accessed by a key; the value may be a simple string or a richer structure |
| Sorted Set (ZSET) | Redis structure of unique members ordered by a numeric score |
| Skip list | Layered linked list giving O(log N) search, insertion and rank |
| Pub/Sub | Messaging where publishers send to a channel and subscribers receive from it |
| SSE | Server-Sent Events: one-way server-to-browser streaming over HTTP |
| TTL | Time to live: after it elapses a key is deleted automatically |
| Pipeline | Several Redis commands sent in one round trip |
| MULTI/EXEC | Redis transaction: commands run atomically, without interleaving |
| p95 / p99 | Latency below which 95 % / 99 % of operations complete |
| Throughput | Operations completed per second |

---

## 20. Likely examiner questions

1. **Why Redis for a leaderboard?** A Sorted Set keeps data ordered; update, rank and range are O(log N). SQL must count or sort at query time.
2. **How does `ZREVRANK` work in O(log N)?** The skip list stores the span (number of nodes skipped) on each link; rank is the sum of spans on the search path.
3. **Is Redis data lost on restart?** Not if RDB or AOF is enabled; in the demo it is disabled. In production Redis would sit beside a relational system of record.
4. **Why is SQL not slower for top 10?** With an index on `score`, reading the highest 10 entries is already cheap; the cost is in counting for rank.
5. **Why SSE and not WebSocket?** Updates flow only server to browser; SSE is simpler, works over HTTP and reconnects automatically.
6. **How do daily boards clean up?** Each is a separate key with `EXPIRE`; Redis removes it.
7. **What if two players have the same score?** Redis orders ties by member lexicographically; in SQL they share a rank under the `COUNT` query.
8. **How do you scale beyond one Redis?** Replication for reads, Redis Cluster for sharding; boards can be sharded by game.
9. **Is the benchmark fair?** PostgreSQL was indexed and tuned for speed (`fsync=off`); limitations are listed in section 11.6.
10. **Why batch clicks?** Fewer requests and Redis round trips; the board still updates within about 300 ms (200 ms batch plus up to 100 ms coalescing).
