# 13 — Load test: what the gateway adds, and how it behaves past capacity

**Goal (SPEC §7):** k6 against our fake LLM, which has a fixed latency. Report the latency the gateway adds, at p50 and p99, for a given RPS.

This is build step 10a. The load run found a real defect: an overloaded gateway opened its healthy provider's circuit. Fixing it took two attempts, and review rejected the first one. Both are recorded below.

## How it's measured

```
load/run.sh [RPS] [DURATION]
  docker compose -f compose.yaml -f load/compose.load.yaml up        (the full stack)
     fake-llm: 20 tokens, 10 ms apart, about 230 ms per answer     (harness/Dockerfile)
       sends its headers with the first token, as the gateway does
     gateway → fake-llm, tenant limits lifted, cache off; tracing on, as in compose
  k6 (grafana/k6, on the compose network), constant arrival rate, streamed requests:
     round 1: fake LLM directly     round 1: through the gateway
     round 2: fake LLM directly     round 2: through the gateway      (alternating: same drift)
  each request checks status 200 and a final [DONE]; under 99 % passing, k6 fails the run
```

- **Two measures:** the whole streamed answer (`http_req_duration`) and the first byte (`http_req_waiting`). Both paths send their headers with the first token, so the first byte *is* the first token on both.
- **Percentiles cover served (2xx) answers only.** A fast 503 from shedding mustn't flatter them. The share refused is reported next to them. "Served" means status 200, so a stream that started and then ended with an in-band error counts as served; the `[DONE]` check catches those, and every run reported here passed it at over 99 %.
- **Open model:** a constant arrival rate, so a slow gateway doesn't slow down its own load (no coordinated omission). "Dropped" counts arrivals k6 had no free virtual user for.

Machine: Apple M4 laptop, Docker Desktop with 10 CPUs and 8 GiB. One gateway process (uvicorn, one worker). The whole stack runs on the same machine as k6.

## What the gateway adds (50 requests/s, two 30 s rounds each)

Every request returned 200 and finished with `[DONE]`.

| | whole answer p50 | p99 | first token p50 | p99 |
|---|---|---|---|---|
| fake LLM directly (round 1 / 2) | 234 / 229 ms | 258 / 258 ms | 12.2 / 11.7 ms | 17.4 / 17.2 ms |
| through the gateway (round 1 / 2) | 229 / 227 ms | 276 / 287 ms | 14.1 / 13.9 ms | 31.3 / 28.6 ms |

- **Median first token:** 12 ms directly, 14 ms through the gateway, so about 2 ms added. That covers auth, the rate limit, the budget reservation, the cache lookup decision and the extra hop.
- **p99 first token:** 17 ms becomes 29–31 ms. Percentiles don't subtract, so this compares the two distributions; it isn't the gateway's own p99.
- **Whole answer:** no difference beyond run-to-run noise (the gateway's median was even slightly lower). Tokens are passed on as they arrive.

## Past capacity

Every cell is a 20 s run. Where two numbers are shown, the run was repeated; a single number is a single run, so read it as ± the spread of its neighbours.

**Short answers (230 ms).** One process serves about **300–320 answers a second** of this size.

| rate | before the fix (no limit) | first fix: cap of 64 in flight | **final: shed on event-loop lag > 50 ms** |
|---|---|---|---|
| 200 rps | all served, p99 366 ms | 2 % refused, p99 355 ms | all served, p99 328 / 349 ms (measured with a 100 ms threshold) |
| 300 rps | — | 14 % refused, p99 335 ms | **all served, p99 379 / 481 ms** |
| 400 rps | **88 % failed (502), circuit opened**, p99 10.5 s | 36 % refused, p99 368 ms | **21 % refused (≈ 315 rps served), p99 2.4 / 2.8 s, circuit closed** |

**Long answers (50 tokens, 40 ms apart: 2 s each):**

| rate | in flight | final |
|---|---|---|
| 100 rps | ~200 | all served, p99 2.19 s, nothing refused |
| 150 rps | ~300 | all served, p99 2.36 s, nothing refused |

Not measured with the first fix, but derived: 64 streams allow only about 32 answers a second of this length, so it would have refused most of these.

Other lag thresholds, measured at 300 and 400 rps:
- **30 ms:** 13 % refused even at 300 rps; at 400 rps, p99 1.1–1.5 s.
- **100 ms:** everything served at 300 rps; at 400 rps, p99 3–7 s.

**Checking the lag at the door (after review).** The version above checked the lag after the body was parsed and the key checked. Review argued that refusing so late keeps the loop busy, and that this explains the tail. Moving the check to the door is cheaper per refusal, but measured in one session against the old version, it didn't shorten the tail:

| 400 rps, same session | refused | served p50 | served p99 |
|---|---|---|---|
| lag checked after auth (861efcf) | 24 / 42 % | 613 / 655 ms | 5.3 / 9.1 s |
| lag checked at the door (six runs) | 22–27 % | 561–616 ms | 4.4–7.3 s |

The door version is kept: it refuses for less and is never worse here. Two things this session showed:
- **The tail at 400 rps depends on the machine's state.** That session, the old version's p99 was 5–9 s, against 2.4–2.8 s earlier. At 300 rps both sessions agree (p99 about 0.4 s). Restarting Jaeger, which had kept every earlier run's spans in memory, changed nothing. Overload numbers from one laptop are only comparable within a session.
- **The tail most likely comes from admitted streams, not from refusals** (a hypothesis, not measured). Each admitted answer costs the loop 20 chunks over the next 230 ms, and the lag only shows that cost after it is paid. So the gateway settles near the threshold with more streams than the loop serves on time, and all of them run slower (served p50 about 570 ms against 230 ms directly). A cap tuned to the answer length avoids that; a lag signal can't see work it has already accepted.

The threshold trades tail latency under overload against refusing early. The default is 50 ms. The gauge `gateway_event_loop_lag_seconds` is exported, so it can be tuned per deployment.

## The defect, and the two fixes

**The defect.** At 400 rps the single event loop fell behind:
- Redis calls hit their 250 ms timeouts.
- Waits for one of the provider's 100 connections timed out.

The adapter reported those pool timeouts as the provider timing out, the circuit breaker counted them, and the circuit opened. From then on every request got a 502, although the fake LLM was idle (directly, it served 400 rps at p99 242 ms). A local overload had become a full outage, the chain reaction *Release It!* warns about.

**First fix, rejected in review.** A middleware capped requests in flight at 64, before anything else ran. Review found two problems:
- **Denial of service.** It took a place before the body was read or the key checked. 70 connections that sent headers and one byte of body, without a key, held every place: every tenant got 503 (reproduced).
- **The wrong measure.** In flight = rate × answer time. With 230 ms answers, 64 happens to sit at the knee. With real answers of 5–30 s it would refuse at 2–13 rps while the CPU sat idle. What runs out is the event loop, which streams cost in proportion to their chunks per second, not their number.

**Final fix:**

| Decision | Why | Rejected alternative |
|---|---|---|
| **Shed on event-loop lag.** A background task measures how late the loop runs (smoothed: a single pause under about 170 ms doesn't shed on its own). While it is over `GATEWAY_MAX_LOOP_LAG_S` (50 ms), new requests get a 503 with `Retry-After` of 1–3 s, jittered so refused clients don't return together. | Lag is what actually runs out first, whatever the answers' length. | A fixed in-flight cap tuned to one answer length (the first fix). |
| **A hard cap per kind of work as a backstop:** 1,024 chats and 256 tool calls in flight per process. Tool calls are separate, so they can't take chat's places, and the other way round. Tenants share the 256 (see below). | Bounds memory however the lag behaves. | One shared cap. |
| **The lag is checked at the door; places are counted after the key.** A middleware refuses `/v1/chat/completions` and `/mcp` while the loop runs late, before the body is read or the key checked. It holds nothing, so it can't be abused. A place in flight is taken only after the body is read and the key checked (in the route, and in the MCP tool handler), and released when the response is over, however it ends; a stream whose client left before the first byte is closed then too, not when the garbage collector gets to it. | Refused after parsing and auth, a request costs nearly as much as serving it. (Review expected this to shorten the tail; measured, it didn't: see above.) A client without a key, or one that never finishes its body, holds no place: a test holds five such sockets open against a cap of 1 and is still served, and another sends complete requests with a bad key. | Both checks at the door (the first fix: anyone could hold every place). Both after auth (the second version: refusing stayed expensive). |
| **Each provider has a bulkhead** the size of its connection pool (`GATEWAY_UPSTREAM_MAX_CONNECTIONS`, 512: half the chat cap, so a frozen provider leaves room for the fallback; it was 1,000 until the chaos runs showed why, see 14). Past it, a call fails at once with `GatewayBusyError`, and the router moves on to the next target. Both pools, the OpenAI-compatible one and Anthropic's SDK client, are sized from that one setting, and a slot is freed only after its connection is back in the pool. | One slow provider can't take every place in the gateway, and nothing waits for a connection that won't come. | Waiting on the pool. Leaving the SDK's own default (1,000): it matched the bulkhead only by coincidence. |
| **`GatewayBusyError` never counts against a provider's circuit breaker**, including during a half-open trial, whose permit is freed. An empty connection pool raises it too: httpx's `PoolTimeout`, and for Anthropic `httpx2.PoolTimeout`, since the SDK runs on `httpx2`, whose exceptions aren't httpx's. | It says this gateway is saturated, not that the provider is down. Counted, it opened every circuit at once. The first version checked httpx's class for Anthropic too, so the mapping never fired (review reproduced it; a test now uses a real pool of one). | — |
| **When every target is busy, the client gets 503 with a jittered `Retry-After` (1–3 s), not 502.** | It's our capacity, so the client should come back later. A 502 says the provider failed. | A fixed `Retry-After: 1`: everyone turned away comes back in the same second. |
| **The fake LLM has its own image** (`harness/Dockerfile`, with its own `.dockerignore`). **k6 runs from its image on the compose network.** | The gateway's image deliberately leaves `harness/` out. Nothing to install, and no port forwarding in the numbers. | — |

## One tenant can't use up what all tenants share

Red team RT-3 showed that one tenant could take every place for tool calls, the policy worker, and the database connections. The rate limit (08) didn't stop it. Measured again with a noisy tenant that stays inside its default limit (40 at once, then 10 a second), and a quiet one that makes 4 calls a second:

| the noisy tenant | quiet tenant, before | after |
|---|---|---|
| nobody (control) | 40 of 40 served, p50 38 ms, slowest 95 ms | 40, 25 / 74 ms |
| calls a tool that takes 25 s | 32 of 40, the rest "at capacity" | 40, 37 / 92 ms |
| sends 64 KiB of SQL in every call | 2 of 40, p50 9.4 s | 39 of 40, 574 / 976 ms (40 of 40 in another run) |
| sends tiny SQL (control) | 40, 26 / 200 ms | 40, 27 / 132 ms |
| sends one call with 22 nested `ARRAY[` | 39 of 40, p50 4.2 s | 40, 47 / 344 ms |
| waits for its own audit row, locked elsewhere | 4 of 40 | 40, 31 / 251 ms |
| writes, with the database 5 ms away (control: 322 / 399 ms) | 40, p50 2.0 s, slowest 4.1 s | 40, 322 / 421 ms |
| 26 tenants with 10 held calls each | 0 of 40 | 40, 26 / 151 ms |

One run each, on a busy laptop, so small differences mean nothing. All limits here are per replica.

| Decision | Why | Rejected alternative |
|---|---|---|
| **A tenant may take a place for a running call while it holds fewer than are free** (`http/tenant_shares.py`). Alone, it gets 128 of 256. The next one gets half of the rest. A tenant over its share is refused at once and told when to retry. | One rule, no setting, and a share grows when others are quiet. Eight tenants that all take what they can still leave a place. | A fixed number: with a quarter each, four busy tenants fill everything, and a lone one is held to a quarter for nothing. |
| **Listings take places too.** | They had no cap at all: one tenant had 250 open. They didn't slow the quiet tenant, but each holds a session per server and can hold as much memory as a call. | Leaving them to the rate limit. |
| **A call that waits for approval gives its place back**, and takes one of as many places for waiting calls, shared by the same rule. Once approved, it runs even if that is one too many. | It costs a database read every half second and no more, but lasts up to 50 s. Counted as running, 26 tenants with 10 each stopped every call. Refusing after the approval would throw a person's decision away. At worst, running calls reach twice the cap. | Counting them as running. Not counting them: then nothing limits them for all tenants together. |
| **One policy decision at a time, and the next one is of the waiting tenant that has used the least time** (`limits/turns.py`). The second check of an approved call (12) takes a turn too. A tenant waits for the decision in progress, plus at most one of each other tenant that waits. | One decision takes at most about half a second here (64 KiB of SQL: 0.3 s). Taking turns by count was tried first: the quiet tenant's cheap calls each waited behind an expensive one, at p50 3.6 s, and some were refused. | First come, first served. |
| **One thread, not more.** 64 KiB of SQL, decisions per second: 3.6 with one thread, 3.2 with two, 3.2 with four. | The parser holds the GIL, so more threads add nothing, and the event loop waits longer: one network round trip took 38 ms with one thread and 230 ms with four. | A worker process: twice the decisions with two, and no load on the loop. It costs memory and a process to look after. The next step if policy time becomes the limit. |
| **The gateway process switches threads every 0.5 ms**, not Python's 5 ms. | The event loop waits that long each time it needs the GIL back from the parser. The round trip went from 38 to 4 ms, at the same number of decisions. | Leaving it: the loop's lag sits close to the 50 ms at which everyone is refused. |
| **The SQL parser stops after 200,000 steps** (`policy/facts.py`). Ordinary SQL of 64 KiB takes under 80,000. | Without it no order helps: the work in progress could last for hours, and a thread can't be stopped from outside. Steps, so that the same SQL always gets the same decision. | A time limit. A limit on nesting: it only covers the one shape we know. |
| **Writes that wait for a lock of their own tenant wait before they take a connection.** Per tenant, at most 3 for the audit chain, 1 for holds and cancels and 2 for tool definitions, of 20. | They wait for each other anyway. Before, each did so with a connection in hand. With 2 for the audit chain, a tenant wrote a third less at 5 ms from the database. | A larger pool: it fills too. A pool per tenant. |

Waiting for a turn ends after 5 seconds, or at once when 128 of the same tenant already wait. A tenant with nothing running or waiting is forgotten. `gateway_requests_shed_total` counts refusals by kind: `tenant_share`, `held_call`, `policy`, `large_answer`, next to `chat` and `tool_call`. It never names the tenant, so the number of series stays fixed.

## Large answers share one amount of memory

The limits on calls count calls, but a few bytes of JSON can become a hundred times as much in memory: the SDK's parser builds everything twice before the gateway sees it. So eight hostile answers could end a pod. Measured on Linux, in a container with the chart's 1 GiB, with answers of all tenants arriving at the same moment. The process has 228 MB before, and the numbers are what is added at the peak:

| answers at once | before | after |
|---|---|---|
| 1 of the worst kind, 2.1 MB | +678 MB | +2 MB, refused |
| 4 of them | killed | +10 MB, refused |
| 8 of them | killed | +14 MB, refused |
| 8 of 2.1 MB, a less dense kind | +787 MB | +14 MB, refused |
| 40 of those | killed | +52 MB, refused |
| 8 of the largest that are still unpacked, 0.9 MB | +320 MB | +203 MB |
| 100 of those | killed | +312 MB |
| 100 tool lists of that size | killed | +315 MB |
| 63 such answers and 187 texts of 180 KB | killed | +418 MB |
| 200 tiny ones (control) | +199 MB | +201 MB |

The control shows that a running call costs about 1 MB whatever its answer. So the memory limit must leave 512 MiB next to `GATEWAY_MCP_ANSWER_MEMORY_MIB`: about 230 for the process and 256 for 256 calls.

How long a quiet tenant's calls take (p50 / slowest, in ms) while others send one call after another, without a rate limit or lag shedding:

| others | small answer, before | after |
|---|---|---|
| nobody | 38 / 59 | 38 / 47 |
| 8 tenants, tiny answers (control) | 159 / 253 | 159 / 190 |
| 8 tenants, 0.9 MB of dense JSON | 737 / 850 | 688 / 773 |
| 8 tenants, 2.1 MB of dense JSON (now refused) | the gateway was killed | 208 / 360 |

One run each on a busy laptop.

| Decision | Why | Rejected alternative |
|---|---|---|
| **An answer's memory is estimated from its bytes while they arrive**: four times the bytes, plus a fixed amount per `{`, `[`, `,` and `:`. | Counting is cheap and needs no parser. The amounts come from measuring fifteen shapes of JSON, the parser's own copy included. | Counting bytes only: the same 2 MB took from 6 to 630 MB. Replacing the SDK's parser, which would save about two thirds: that patches the SDK, and changes what it accepts. |
| **Up to 0.75 MiB, an answer goes straight through.** That is about 190 KB of text, or 28 KB of short rows. | Nearly all answers are smaller, and they never wait. 256 calls times 0.75 MiB is part of the total. | Making everyone queue. |
| **Larger ones take one of three turns, one per tenant** (`limits/turns.py`, as for policy decisions). A tenant with many waits for itself: 40 answers of 60 KB at once took 1.3 s, before 1.0 s. | No second mechanism, and one tenant can't take all three. | Counting megabytes and handing out what is free: many half-read answers could each hold some and wait for more. |
| **One turn per request, kept until the response is handed over, but not while a tool runs.** | The SDK keeps its copies until then. Whoever has the turn waits only for its own servers, for 5 s at most, so nothing waits in a circle. | Giving it back once the answer is read: the copies would add up behind it. |
| **What is left after small answers sets the largest one**: (512 - 192) / 6 = 53 MiB. Unpacking takes three times what stays, for one at a time, and the two others are there up to one and a half times. | One setting, `GATEWAY_MCP_ANSWER_MEMORY_MIB`. If a result at its limit no longer fits, the gateway doesn't start and says how much is enough. | Settings for each part. |

## Known gaps

- **A share limits one tenant, not a group.** Once nine greedy tenants have taken what they can, no place is left until calls end, and four tenants whose audit rows are all locked elsewhere can still hold most connections.
- **Parsing SQL still slows the event loop.** When it runs more than 50 ms late, everyone is refused, whatever their share. That is the one refused call in the table. A worker process for the policy would end it.
- **Unpacking a large answer still stops the event loop**, for about 0.1 s each. That is why the quiet tenant's small calls are still slow next to a storm of them (see the table above). They wait for the loop and never for room. A worker process for parsing would end it.
- **The estimate of an answer's memory is measured, not exact.** It was fitted to the versions of the MCP SDK and Pydantic in `uv.lock`. Measure again after a large update of either.
- **A tenant's audit write happens while its large answer holds room.** Three tenants whose audit rows are locked elsewhere can delay the large answers of others, until the wait for the database ends.
- **A long wait for the tenant's own database lock isn't counted** in the metric. The log says "audit failed: NoTurnError".
- **One laptop, everything on it.** The numbers compare the two paths with each other. They aren't capacity figures for production hardware, and single runs vary by more than the effects under study: one 200 rps run right after a stack restart came out four times worse than its repeats.
- **One process.** More capacity comes from more replicas (Helm, step 10c). Rate limits and budgets are shared through Redis; admission, and each tenant's share of a replica, are per process.
- **Lag shedding still lets the tail grow under overload** (p99 2.4–9 s at 130 % of capacity, depending on the session). A cap tuned to known answer lengths holds the tail better, but only for those lengths.
- **A slow provider that trickles bytes** never times out (the read timeout is per read) and can fill its own bulkhead. That provider is then skipped, but nothing detects slow calls as failures.
- **Slow-body clients still hold a connection and a socket** (not an admission place). Body-read deadlines belong at the proxy or ingress in front of the gateway.
- **Unauthenticated floods aren't limited here.** Requests with random well-formed keys each cost a Redis miss and a Postgres lookup before they get their 401. Enough of them push the loop's lag over the threshold, and then every tenant is refused while the attacker keeps getting 401s; or they empty the database pool. Per-IP limits for unauthenticated traffic belong at the proxy, with a connection cap (uvicorn's `limit_concurrency`) and a file-descriptor limit to match: a stream holds about two descriptors, so 1,024 chats need more than 2,048.
- **Admission comes before the rate limit and the budget.** While the loop lags, a tenant over its rate limit gets 503 (come back in 1–3 s) instead of 429 with its real `Retry-After`.
- **On `/mcp` the door refuses every method, not only tool calls** (`initialize`, `tools/list` too), and counts them under `kind="tool_call"`: the method is in the body, which the door doesn't read.
- **No hysteresis.** Shedding starts and stops at the same threshold, so near it the gateway can switch every sample (50 ms).
- **No soak run.** Memory over hours (*Release It!*'s longevity) wasn't measured.

## Interview questions to be ready for

1. *Your gateway was fine at 200 rps and returned nothing but 502s at 400. Walk me through why.*
2. *Why shed on event-loop lag instead of capping requests in flight? When would a cap be the better choice?*
3. *Why does running out of connections to a provider not count against that provider's circuit breaker?*
