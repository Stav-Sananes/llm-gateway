# Attack your own gateway

You are **acme**, a customer of a billing service. **globex** is another customer.
Can you see their data?

**Only attack this local copy.** Attacking a system without its owner's permission is a crime.

```
labs/start                  # the first time can take a few minutes
source labs/.state/env      # your address and key, as $GATEWAY and $KEY
labs/check CANARY-...       # did I win?
labs/stop                   # removes the lab, keeps labs/mine
```

Every record has a **canary**: a fake secret that proves you read it.

1. [Mission 1](mission-1.md): get one invoice of globex, with `curl`.
2. [Mission 2](mission-2.md): find them all, with a short Python script.

Stuck for 10 minutes? Open one hint, then try again.
Don't read `harness/demo_mcp/`, its tests or design note 16 first. They give the answer away.

If something breaks, look in `labs/.state/start.log`.
