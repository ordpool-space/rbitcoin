Fixed

- **An orphan promoted twice at once is not parked under a disconnected peer.** Two parents arriving together could each take the same orphan. The second re-park restored announcers from its stale copy, so a peer that had disconnected in between got the orphan back and kept its share of the orphan budget until expiry. Each promote now parks the orphan under the announcers of its own take that are still connected.
