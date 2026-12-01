# HTTP query credential binding

When a SQL submission authenticates with a password, JWT, or key-pair credential,
the server binds the query to the requested tenant, `X-DATABEND-AUTH-METHOD`, and
the exact `Authorization` header. The query record stores an HMAC computed with
a per-process random key, not the original credential.

If a user or global network policy applies at submission, the binding also
records the effective client IPv4 address that passed the policy check. Only
follow-ups from that address match. A policy-bound submission without a usable
address does not establish a binding. The effective address comes from the same
source as the network policy check; deployments using forwarding headers must
ensure a trusted proxy sets them and clients cannot bypass the proxy.

State, page, final, and kill requests that match the binding and come from the
query's client session (or both have no session) are authorized as the query
owner. They do not recheck the credential or network policy, write a login
history entry, or extend the lifetime of the client session or its temporary
tables. These requests can finish an existing query even if the submission
credential expires or the user changes or is dropped.

New SQL submissions and follow-ups that do not match the binding use ordinary
authentication and the current network policy. Credentials that change on every
request do not match a binding. The binding expires with the in-memory query
record, including when the query node restarts.
