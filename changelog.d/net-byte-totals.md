Fixed

- **`getnettotals` and the `rbitcoin_network_{receive,transmit}_bytes_total`
  metrics no longer drop when a peer disconnects.** They summed only the
  connected peers, and Prometheus `increase()` read each drop as a counter
  reset. That produced false hourly spikes larger than the host's real
  traffic. The totals now count every P2P byte since start, as Core's do,
  including IBD over IP and onion, feelers and private broadcast. Existing
  Prometheus history keeps its false spikes.
