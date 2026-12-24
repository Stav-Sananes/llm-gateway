# Mission 2: find them all

**Goal:** write a short Python script that finds every invoice acme should not see.

**What you know**
- Everything from mission 1.
- Pretend you don't know any other customer's name. A real attacker often doesn't.
- The gateway limits you: 40 calls at once, then about 10 a second. A refused call says how long to wait.

**First small step:** make a script that does one allowed call and prints the answer.
Save it as `labs/mine/find.py`. Git ignores that folder.
`os.environ["GATEWAY"]` and `os.environ["KEY"]` hold your address and key.
To use `httpx`, run it with `uv run python labs/mine/find.py`.

**Before you start, write down your answer:** how will your script know that an invoice isn't acme's?

<details><summary>Hint 1</summary>
Doing mission 1 once was luck or a guess. What would you do if you had all day?
</details>

<details><summary>Hint 2</summary>
What does the server answer for an invoice that doesn't exist? Your script must tell that apart from a hit, and from "slow down".
</details>

<details><summary>Hint 3</summary>
This is called enumeration: a loop over ids, with <code>billing__get_invoice</code>. Start a little below your lowest id, and end a little above your highest.
</details>

**Did you win?** `uv run python labs/mine/find.py | labs/check`

**Explain it in two sentences, as in an interview:** why did a valid key not stop you, and would random ids have fixed it?
