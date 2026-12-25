Security

- Outspends HTTP endpoints (`GET /tx/:txid/outspends`, `GET /txs/outspends`, and the internal unix-socket bulk outspends routes) now reserve their upper-bound share of the shared reply-byte budget before encoding (re-reserving before building if a re-plan grows past the initial estimate), release that reservation while waiting for the heavy-read turn, shrink the retained buffer and permit to the exact encoded body size once built, and hold the remaining permits until the client finishes draining or disconnects.
