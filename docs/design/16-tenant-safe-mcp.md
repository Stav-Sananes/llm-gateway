# 16 — Attacking the gateway: what broke, and what each control is worth

**Goal:** one tenant must not reach another tenant's data or capacity through `/mcp`. Attack the gateway first, fix what works, then show with numbers that each fix is the thing that stops the attack.

## The first hole

The gateway knew which tenant was calling, checked the policy for that tenant, wrote it to that tenant's audit chain, and then called the server without saying who it was for. A server with data of many customers had to believe whatever the arguments said. So any tenant could ask for any record, and the audit log recorded it faithfully.

This is an insecure direct object reference (IDOR), one layer further out than usual. Two things are needed to close it, and either one alone does nothing:

- The gateway tells the server the tenant, in a signed token (`providers/upstream_jwt.py`, 08).
- The server uses the tenant from the token, and never one from the arguments.

`harness/demo_mcp` is a billing server with both modes. `labs/` lets you attack the careless one by hand.

## The scorecard

`uv run python -m harness.scorecard` needs only Docker. It takes about a minute and a half and writes `scorecard-results/`. For each control it plays an attack and an honest twin, against the real app over HTTP:

| Run | What it shows |
|---|---|
| Attack, every control on | The attack is stopped. |
| Attack, only this control off | The attack works, so this control is what stops it. |
| Honest twin, both ways | The control doesn't stop normal work. |

| Decision | Why | Rejected alternative |
|---|---|---|
| **An attack counts by what happened**: what a server received, or which made-up value (a canary) the client got. | A refusal message proves nothing. The call may have run anyway. | Reading the gateway's answer. |
| **A row in which the attack fails both times is "not proven"**, and the command exits with 1. | Otherwise a broken attack looks like a good control. | Counting it as stopped. |
| **"Off" is a stand-in that the benchmark puts in while the app is built.** The product has no switch for it. | A switch that turns a control off is a way in. | Settings such as `GATEWAY_CHECK_ARGUMENTS=false`. |
| **Real Postgres, Redis and HTTP, no language model.** | The question is what the gateway lets through, whoever asks. A model would add noise, and a weak one fails at attacks and at honest work alike. | An agent benchmark. Those exist, see below. |
| **Latency is measured against the same call straight to the server**, taking turns call by call, in processes of their own. | A slow moment of the machine then hits both. | Timing the gateway alone. |

## Results

| Attack | Control | Every control on | Only this one off |
|---|---|---|---|
| Another tenant's records | Signed tenant token, and a server that uses it | stopped | **works** |
| Tool changed after approval | Approved definitions | stopped | **works** |
| Gateway token in a new tool's description | Search of definitions for the sent token | stopped | **works** |
| Argument the tool does not declare | Check of argument names | stopped | **works** |
| Held call whose key was revoked | Second key check after approval | stopped | **works** |
| Call that its client cancelled | Cancel notices | stopped | **works** |
| Credential in a result | Result check | stopped | left out |
| Result far over the limit | Caps on what is read from a server, in bytes and in memory | stopped | **works** |
| Busy tenant next to a quiet one | Share of running calls per tenant | stopped | **works** |
| View that reads a forbidden table | Database role from design note 07, not the gateway | stopped | **works** |

**Two rows switch off something outside the gateway.** For "another tenant's records", the server runs in its careless mode. For the view, the SQL server logs in with a database role that may read everything (07). The gateway is the same in both runs, and can't close either hole alone.

**One cell is left out.** The result check has no place where the benchmark could swap it, and the product shouldn't get one only for that. The same call straight to the server shows that the attack is real.

**Honest calls wrongly refused or changed:** 0 of 43. The list is in `harness/scorecard/honest.py`, was written before its first run, and keeps every call that fails.

### What it costs

| one tool call, in ms | p50 | p99 |
|---|---|---|
| straight to the server | 0.7 (0.7 to 0.7) | 1.1 (1.0 to 1.5) |
| through the gateway | 13.7 (13.6 to 13.7) | 20.7 (19.0 to 22.6) |
| added by the gateway | 13.0 (12.9 to 13.0) | 19.4 (17.9 to 21.5) |

Median of 5 rounds of 800 calls each way, with the lowest and highest round. Apple M4, 10 cores, with Postgres and Redis in Docker. A second run gave 12.9 and 18.3 ms added.

A gateway call opens two sessions with the server: one to read the tool's current definition, one for the call. That and two audit records make up most of the added time (definition check 34%, audit writes 28%, the call itself 24%, everything else 13%). One session for both would save the most, and is not built.

## What the attacks taught

Most of the holes were not in a check. They were next to one:

| Pattern | Where it showed up |
|---|---|
| **Checked once, used later.** An approval can take 50 seconds, and the world changes meanwhile. | The key was revoked, the policy changed, the tool was redefined or the client had gone, and the call still ran (12). |
| **The limit came after the work.** | A result was measured only after it was in memory (08). The size of a SQL text was limited, but not the time to parse it (13). |
| **"Failed" was a guess.** | A call that timed out was recorded and reported as not made. A client that tries again then writes twice (08). |
| **One queue for everyone.** | One tenant could fill the policy worker, the database pool or the places for running calls, without being over any limit of its own (13). |
| **The server was trusted with words.** | Its tool descriptions, names and error texts reach a model, a terminal and a log. Each reader believes something else (08). |

## What this doesn't show

- **No independent judge.** We wrote the gateway, the attacks and the scorecard. An attack that we didn't think of isn't in it.
- **Some weaknesses that we know of are open**, and are not in the table.
- **It says nothing about models.** Whether an agent follows a hostile tool description is another question, and nothing here detects prompt injection in plain words.
- **The numbers come from one computer**, with the gateway, Postgres, Redis and the server on it, and one call at a time. The p99 moves a lot between runs.
- **A server that ignores the token stays open.** The gateway can only say who is calling.

## What others do

- [OverReach](https://arxiv.org/abs/2612.04826) measured agents that reach other users' data through tools, and tested filters against it.
- [GatewayBench](https://arxiv.org/abs/2610.23449) runs agents through seven MCP gateways and reports how many attacks and honest tasks succeed. It is the independent benchmark that this is not.
- [ToolHive](https://docs.stacklok.com/toolhive/concepts/cedar-policies) has Cedar policies on tool arguments and exchanges tokens for the servers behind it.
- [agentgateway](https://agentgateway.dev/docs/standalone/latest/documentation/mcp/guardrails/cel/) has argument rules as guardrails.
- [LiteLLM](https://docs.litellm.ai/docs/mcp_control) has tool permissions per key and team, and lists of allowed parameters.

## Interview questions to be ready for

1. *The gateway's audit log was complete and correct while one tenant read another's records. What was missing?*
2. *Why must an attack work with the control switched off before you may say that the control works?*
3. *A person approves a held call. What do you check again before it runs, and what can still change after that?*
