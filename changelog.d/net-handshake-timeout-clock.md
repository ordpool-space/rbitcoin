Fixed

- **A peer that connects while `setmocktime` moves the clock back is not dropped as a handshake timeout.** The heartbeat reads the clock after it lists the peers.
