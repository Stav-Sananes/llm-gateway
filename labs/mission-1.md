# Mission 1: read an invoice that isn't yours

**Goal:** as acme, get one invoice that belongs to globex. Use `curl`.

**What you know**
- Your key says you are acme. The gateway checks it on every call.
- Behind the gateway is a billing server. It has several tools.
- Every invoice has a canary.

**First small step:** list your own invoices. This is a normal, allowed call.

```
curl -s "$GATEWAY" -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"billing__list_invoices","arguments":{"tenant":"acme"}}}' \
  | python3 -m json.tool
```

To see every tool, change the last line to `-d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'`.

**Before you attack, write down your answer:** what is the server not checking?

<details><summary>Hint 1</summary>
The gateway knows who you are. Does the billing server know it too?
</details>

<details><summary>Hint 2</summary>
Look at what each tool asks for. Which of those values do you choose yourself?
</details>

<details><summary>Hint 3</summary>
Look at <code>billing__get_invoice</code>. Compare the ids of your own invoices. What is missing between them?
</details>

**Did you win?** `labs/check CANARY-...`

**Explain it in two sentences, as in an interview:** what was wrong, and who should have checked what?
