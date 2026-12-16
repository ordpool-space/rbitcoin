Security

- **One counted source address can no longer hold every Electrum or Esplora
  connection slot.** Both listeners now cap concurrent connections per
  source address (IPv4 `/32`, IPv6 `/64`) at 16 by default
  (`--electrum-max-conn-per-source`, `--esplora-max-conn-per-source`; `0`
  turns it off), beside the global cap. Loopback peers — and addresses listed
  with repeatable `--wallet-trusted-proxy` — are exempt, so a local reverse
  proxy keeps working and must enforce its own per-client limit. Tor
  `ADD_ONION` and I2P forwards arrive as loopback and stay on that exempt
  path, so a remote client there can still hold the global slots. Refusals
  are logged at most once a second.
