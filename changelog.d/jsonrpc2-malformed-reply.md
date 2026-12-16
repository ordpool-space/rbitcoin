Fixed

- **A malformed JSON-RPC 2.0 request without an `id` gets an error reply.**
  A request that says `"jsonrpc": "2.0"` but has no `id` and a missing or
  non-string `method`, or `params` that are not an array or object, was
  treated as a notification and got HTTP 204 with no body. It now gets
  HTTP 200 with the JSON-RPC error and `"id": null`, alone or inside a
  batch, as in Bitcoin Core (bitcoin/bitcoin#36758). Only a valid request
  without an `id` is a notification. While another `gettxoutsetinfo`
  runs, a `gettxoutsetinfo` with bad `params` now gets the params error
  instead of `gettxoutsetinfo already running`, in 1.x too, as Core
  rejects them at parse time. A call that parsed still gets the busy reply.
