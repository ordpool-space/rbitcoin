Security

- `bdz::stream_g_pages` now holds a `DrainOnDrop` guard declared after its page buffers, so a panic in the `fill` callback with reads still in flight aborts before those buffers are freed instead of unwinding into a use-after-free. Early errors continue to drain explicitly via `drain_all()`.
