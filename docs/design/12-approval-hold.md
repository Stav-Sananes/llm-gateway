# 12 — The approval hold

**Goal:** when a Cedar policy answers `require_approval`, the tool call waits for a human instead of being refused. An admin sees exactly what would run, then approves or rejects it. The call runs only after an approval, at most once, and every step is on the tenant's audit chain.

This is build step 9.

## How a held call goes

```
MCP tools/call fs__move_file {source, destination}
  Cedar: fs-move-needs-approval → require_approval     audit tool.call.decided
  ApprovalHold.wait:
     hold: INSERT approvals (pending, expires_at = now + 50 s)
           (refused at once if the tenant already has 10 pending)
     poll every 0.5 s (client hung up? → abandoned) ┐   client: notifications/cancelled, at any replica
                                                   │          UPDATE … SET status='abandoned' WHERE … pending
                                                   │   admin: llm-gateway approvals list
                                                   │          llm-gateway approvals show <id>
                                                   │          llm-gateway approvals approve <id>   (shows the call, asks y/N)
                                                   │   UPDATE … SET status='approved'
                                                   │          WHERE id = … AND status = 'pending'
     sees approved ◄───────────────────────────────┘
  audit tool.call.approval {approval_id, status, decided_by, note, definition_sha256}
  approved → same definition as before the wait? (08) → policy → API key → client still there?
           → upstream, all in what is left of 55 s
           → audit tool.call.completed → result to the client
  rejected → "Rejected by dana: <note>"     expired → "Nobody approved this call within 50 seconds."
```

## Decisions

| Decision | Why | Rejected alternative |
|---|---|---|
| **The client's request waits; there is no callback.** | MCP's `tools/call` is a request and its response. Keeping the request open is the only way an unmodified MCP client gets the result of an approved call. | Returning "pending" and having the client poll a second tool: every client would need to know the protocol. |
| **Held calls are parked in Postgres, and every move out of `pending` is one conditional `UPDATE … WHERE status = 'pending'`.** | The admin's CLI and the waiting gateway are different processes. When the admin approves just as the hold times out, exactly one update wins, and both read back the same outcome. So a call never runs after the client was told it expired, and an approval is never lost. A test races 8 decisions against each other on real Postgres. | Redis keys with a TTL: a second source of truth next to the audit chain, which lives in Postgres. |
| **The waiting request polls (0.5 s), and a poll that fails is retried until the deadline.** | Simple, it survives a dropped connection, and it costs one indexed primary-key read per held call per half second. A human may already have approved: one failed read (a pool timeout, say) must not throw that away. | `LISTEN/NOTIFY`: lower latency, but a dedicated connection per gateway and a missed notification to handle. Ending the hold at the first failed poll (the first version; review found it lost approvals). |
| **The hold notices when its client hangs up.** An ASGI layer on `/mcp` reads the `http.disconnect` that follows the request body, and a context variable carries it to the tool handler; each poll checks it, and the hold ends `abandoned`. | The MCP SDK runs tool handlers in its own task group, so a disconnect never cancels them. Without this, a client that timed out (and retried) left a hold that an admin could still approve, and the call ran with nobody waiting: twice, after a retry. Review reproduced this on the real stack, and an acceptance test now hangs up mid-hold. | Relying on the SDK's cancellation of the handler: it never arrives. |
| **A client that cancels ends its hold too** (`http/mcp_cancel.py`). On a timeout the Python and TypeScript SDKs send `notifications/cancelled` in a request of its own and keep the call's connection open. Any replica turns it into the same conditional `UPDATE` as every decision, so a cancel and an approval can't both win. The note "the client cancelled the call" goes on the chain, and the approver sees it. | Without it, such a call could still be approved, and ran for nobody: twice, after a retry. In Postgres it works at every replica and is atomic with the approval. | A cancel mark in Redis that the poll reads: approvable for up to 0.5 s more, and lost when Redis is down. Telling the other replicas (pub/sub): messages get lost. Leaving it to the SDK: in stateless mode it drops the notification. |
| **A cancel is matched by tenant, session and request id.** The tenant comes from the API key. The session is a random `Mcp-Session-Id` that the gateway gives in the answer to `initialize`, and that clients must send back. Nothing is stored about it, so `/mcp` is still stateless. Only a SHA-256 of session and request id is kept. | Clients count request ids from 0, so two agents with the same key both have a call 7. | Tenant and request id alone: one agent's cancel would end another's call. The client's address: behind a proxy they are all the same. |
| **When the match isn't certain, nothing is cancelled.** A client that sends no session id can only end its call by hanging up. | Such clients are outside the protocol. A guess could end someone else's call. | Cancelling when only one held call fits: it can still be another client's. |
| **A cancel that finds no waiting call is remembered for 5 minutes** (`cancelled_calls`), and a call parked later with that id is abandoned at once. Parking and cancelling take the same per-tenant lock. | The policy check and the audit write come before the hold. When they are slow, the cancel arrives first, and would be lost. | Ignoring it: right most of the time, wrong under load. |
| **Cancels use the tenant's MCP rate limit.** Over it the answer is 429, and 503 when Postgres is down. Malformed ones cost no slot and no write. | Each one is a write. By default a tenant can leave at most about 3,000 small rows, which its next unmatched cancel deletes when they are old. An error shows the client that the cancel was lost. | A limit of their own: one more setting. A 202 for a cancel that was dropped. |
| **An approval that came first stands**, and a cancel after it changes nothing. | The call may already be running, and the record must stay true. | Marking it cancelled: the chain would say that a call that ran did not. |
| **The stored arguments are exactly what runs.** The admin reads them with `approvals show`; the waiting gateway runs the call it holds in memory, with the same arguments, and nothing else. | Approving one thing and running another would make the approval worthless. For the same reason the tool's definition is checked again after the wait (08): if it changed, the call does not run. | Storing a summary: the admin would approve what they can't see. |
| **The approval is audited before the call runs** (`tool.call.approval`: id, status, who, note), as the policy decision was. If the audit log is down, the call doesn't run. | The chain has to show who let each held call through. | Auditing from the CLI: then the CLI would need to be trusted with the chain, and the chain would get an entry even when nothing ran. |
| **An approved call is judged again right before it is sent** (`tools/held_check.py`): the policy decides again, the key that made the call must still be valid, and the client must still be there. A call that fails goes on the chain as `tool.call.failed` with the cause, after its `approved` record. | A call can wait 50 s. Before this, a key revoked in that time stopped every new call but not the waiting ones. | Checking only when the call arrives. Closing the tenant's waiting calls when a key is revoked: the hold would have to know its key, and it misses a revocation just after the approval. |
| **The key is looked up in Postgres, never in the key cache**, by its hash. If Postgres can't answer, the call is not sent. | A cache entry can be older than the revocation (03). The hash stays in the memory of the waiting request: not in `approvals`, the logs or the chain. | The cached login check: faster, and wrong in exactly this case. |
| **The policy file is read again for this decision** (about 0.6 ms with the default policies). If it can't be used, the answer is DENY. | A gateway loads its policies once, at startup, so the loaded ones would always give the same answer. A policy only changes with a rollout, but old replicas keep their waiting calls until they stop, and the file they see can already be the new one. | Deciding again with the loaded policies: a check that can never fail. Reloading for every call: new calls go to the new replicas soon, and a file saved halfway would then decide about everything. |
| **An approval covers only the reasons the person saw.** If the policy now asks for approval for a reason that was not in the first decision, the call is refused and must be made again. Fewer reasons, or a plain ALLOW, are fine. | The new reason is a question nobody was asked. A reason that went away takes nothing from the approval. | Any approval is enough: a new rule for sensitive data would be skipped. Any difference refuses: a loosened policy would stop approved calls. |
| **The order is definition, policy, key, client.** | The definition comes from the upstream server, which chooses how long it takes. Our own checks come after it, the slower one first, so the key is checked last and the client costs nothing to ask. | The key first: a slow server could then stretch the time in which a revocation is missed. |
| **Holds end in `expired` (nobody decided in time) or `abandoned` (the client hung up, or the gateway was cancelled, including while it was still parking the call).** Both are set by the gateway (`decided_by = gateway`). After that, an approval is refused with "already abandoned" or "expired". | An approval nobody waits for runs nothing, and the admin must not be told it worked. | Leaving the row pending: it would be listed, approved, and nothing would happen. |
| **A pending row past its `expires_at` can't be approved.** The desk marks it expired. Such rows (their gateway crashed before closing them) don't count against the tenant's limit and aren't listed. | The gateway that would have run it is gone. | Trusting `status` alone: a crashed gateway would leave approvable ghosts. |
| **At most 10 calls per tenant wait at once** (configurable). The count and the insert run under a per-tenant advisory lock. | Each held call keeps a client request and a gateway task open for up to two minutes. Without a limit, one tenant could hold open as many as it likes. With the lock, concurrent holds can't all slip under the limit (tested with 10 at once against a limit of 3). A waiting call takes no place from running calls; for all tenants together, each replica has 256 places for waiting ones (13). | No limit. A global limit: one tenant could use it all. |
| **The decider is named:** `--by` (the OS login by default; without a login, `--by` is required). `gateway` in any case or spacing, and a blank name, are refused. | "Who approved this?" must have an answer on the chain. | Anonymous decisions. |
| **`approve` and `reject` print the whole call and ask y/N** (`--yes` skips it, for scripts). Client-controlled text (tool name, tenant, arguments) is printed with control characters escaped. | `list` shows one line per call, cut at 120 characters: padding keys can push the real paths past the cut, and a newline or ANSI escape in a tool name could forge a line. The admin should approve what they read in full. | Approving from the one-line summary. |
| **The prompt ends with what the policy judged**: tool, tenant, the SQL facts, the arguments that gave no path or SQL facts, and every path normalized with its argument's name. `show` prints the same. The block is short whatever the client sent: 10 paths, and long values cut in the middle. If anything was left out, its last row says `INCOMPLETE`. | An approver reads the end of the prompt, and a long call pushes its own paths off the screen. Rows of this block start with `|`. The call above is folded to the terminal's width (40 to 100 columns), and its rows start with a space or a brace, so its text can't look like the block. Arguments the tool doesn't declare never get this far (08). | Storing the facts with the held call: a migration, to keep what the same code derives again from the stored arguments. |
| **CLI only, no HTTP approval API.** | Tenants authenticate with API keys, and a tenant must not approve its own held calls. The gateway has no admin identity yet. The CLI runs where the operator already has database credentials. | An admin endpoint behind a shared static token: a new credential to leak, guarding the most sensitive action there is. |
| **Timeout 50 s by default (at most 3,600), poll 0.5 s (must be shorter).** | The TypeScript MCP SDK (Claude Desktop, Claude Code) times requests out at 60 s; the hold has to end first, so the client gets the real answer. | 120 s: those clients give up and retry first. |
| **One time budget for the whole call.** Every call is answered within `GATEWAY_MCP_CLIENT_TIMEOUT_S` (60 s) minus 5 s. An approved call gets what is left, at most `GATEWAY_MCP_TIMEOUT_S`: 30 s when approved early, 5 s at the last moment. If that is too short, the client hears "may have run" (08) before it would give up. | Hold and call were timed apart: 50 + 30 is more than 60. This keeps the person's 50 s (less only when the check of the tool's definition before the hold was slow), and doesn't touch calls that need no approval. | Making the two defaults add up to 55: 25 s to approve, or a shorter limit for every call. |
| **A hold that leaves less than 10 s of the client's time stops startup**, and the message names both settings. | It fails for every late approval, not now and then, and nobody reads warnings. `migrate` reads the same settings, so a bad Helm upgrade stops before it changes anything. Operators whose clients wait longer say so in one setting. | A warning. |
| **On SIGTERM, uvicorn gives running requests 20 s (`GATEWAY_SHUTDOWN_TIMEOUT_S`), then cancels them; a cancelled hold is closed `abandoned`.** | Below Kubernetes' 30 s grace period, so the gateway closes its holds before it is killed. | Waiting for every request: a held call would keep the pod alive until it's killed, and its row would stay pending. |

## Configuration

```bash
GATEWAY_APPROVAL_TIMEOUT_S=50            # at most the next one minus 10
GATEWAY_MCP_CLIENT_TIMEOUT_S=60          # raise it only if every MCP client waits longer
GATEWAY_APPROVAL_POLL_S=0.5
GATEWAY_APPROVAL_MAX_PENDING_PER_TENANT=10
GATEWAY_SHUTDOWN_TIMEOUT_S=20
```

## Known gaps

- **`approvals list` still cuts each call at 120 characters**, and a long declared argument can hide the paths there. Decide from `show` or from the prompt of `approve`.
- **The facts in the prompt are derived by the CLI.** If it runs another version of the code than the gateway, they can differ from what the policy saw.
- **Nobody is notified that a call is waiting.** The admin has to look (`approvals list`). A webhook, or a Slack message with the approval's id, would be the next step.
- **No HTTP API or UI for approvals**: see the decision above. It needs an admin identity separate from tenant keys.
- **A gateway restart ends every held call it was serving**, and their clients get an error. The held calls live in Postgres, but the waiting requests don't. A clean shutdown marks them abandoned. After a crash they stay pending until they expire, and approving one in that window approves nothing: the CLI says "approved", but the chain gets no `tool.call.approval` and nothing runs.
- **Stored arguments aren't redacted.** The admin needs to see them, so they sit in the `approvals` table in full, as they do in the audit chain unless secret keys are configured.
- **A small gap stays between the last check and the call.** After it the gateway opens a session with the server and sends the call, normally a few milliseconds. A server that is slow to open the session can stretch this, at most to the end of the call's time. A key revoked or a client that hangs up in that gap doesn't stop the call. The definition and the policy were checked slightly earlier, one database read before.
- **A cancel message after the approval changes nothing**, as decided above. Only hanging up is noticed then.
- **A changed policy reaches a waiting call only if its replica sees the new file.** With Helm the file is a mounted ConfigMap, which Kubernetes updates in running pods with a delay (up to about a minute or two). Policies baked into an image, or a new path in `GATEWAY_POLICY_FILE`, are never seen by an old replica. Its waiting calls then follow the old policy until it stops. New calls that reach an old replica follow the old policy too.
- **Reasons are compared by policy id.** A rule that changed and kept its `@id` counts as the same reason, and rules without an `@id` are named by position.
- **There is no switch to disable a tenant.** Revoking all its keys does it, and stops its waiting calls too.
- **A cancel over the rate limit, or during a Postgres outage, is lost.** The client gets a 429 or 503, and the SDKs don't send it again. The call can then be approved until the hold ends.
- **No progress notifications to the client while it waits.** A client with a short request timeout gives up first.
- **Expiry compares app-server clocks.** `expires_at` is written by the gateway's clock and checked by the CLI's; they're assumed to be NTP-synced. Comparing against Postgres `now()` would remove the assumption.
- **Decided rows are never pruned**, and each keeps up to 64 KiB of arguments.

## Interview questions to be ready for

1. *The admin approves at the same moment the hold times out. What does the client see, and does the call run?*
2. *Why does the gateway, not the CLI, write the approval to the audit chain?*
3. *How do you stop one tenant from tying up the gateway with held calls?*
