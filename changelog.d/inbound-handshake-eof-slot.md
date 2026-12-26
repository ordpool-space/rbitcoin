Fixed

- **Closed inbound connections during magic-prefixed v2 handshakes release their slot promptly.** When an inbound peer sent the network magic followed by non-v1 bytes and closed or half-closed the socket, the handshake task no longer waits out the 60 s handshake timeout before freeing the inbound slot (#2969).
