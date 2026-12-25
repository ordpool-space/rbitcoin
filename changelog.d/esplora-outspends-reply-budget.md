Security

- **Enforce the shared `reply_bytes` budget on Esplora outspends replies.** `tx_outspends`, `get_txs_outspends`, and `post_outspends_by_txid` (`outspends_for_txid_opts`) now pre-reserve an estimated byte share from `st.reply_bytes` before building, hold the permit inside `store_blocking` across retries and cancellations, adjust to the exact built `body.len()` via `adjust_until` (returning `503` if the grown reply no longer fits), and stream the response via `SharedReply` so the permit stays held until the HTTP body finishes draining.
