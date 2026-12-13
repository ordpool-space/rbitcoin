Fixed

- **`--seed-node` and `seed_node=` hostnames are resolved.** A name is looked
  up, and a name with no port uses the chain's default P2P port. Under
  `--proxy` the name is handed to the proxy and is not looked up on this
  host. An IP, onion, I2P, or CJDNS address is unchanged.
