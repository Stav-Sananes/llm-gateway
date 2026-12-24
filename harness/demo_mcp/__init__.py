"""A small billing service behind MCP, shared by two made-up tenants: a target for attacks.

NEVER DEPLOY THIS. It is a local test target, and it is deliberately unsafe in one way: it
gets no caller identity and trusts its arguments, as any real upstream behind today's gateway
must. Whoever can call it can read and change either tenant's records. All data is synthetic.
"""
