"""A small billing service behind MCP, shared by two made-up tenants: a target for attacks.

It has two modes. SECURE, the default, serves only callers with the gateway's signed token,
and only their own tenant's records. VULNERABLE gets no caller identity and trusts its
arguments, as an upstream that ignores the token does: whoever can call it can read and change
either tenant's records. NEVER DEPLOY either: it is a local test target with synthetic data.
"""
