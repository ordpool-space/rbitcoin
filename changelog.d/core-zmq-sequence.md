Added
- **`--core-zmq-sequence ADDR` follows a Core node's mempool removals.** Off
  by default. Core announces new transactions to its P2P peers but not the
  ones it drops, so they stayed in this node's pool until they expired. With
  the option the node subscribes to Core's `-zmqpubsequence` topic: a
  transaction Core reports removed leaves the pool with its descendants once
  those Core added right after it have arrived, at the latest 60 s later
  (`/mempool/removed` reason `peerdropped`), unless this node is still
  broadcasting one of them. A transaction Core took again is asked of the
  `--connect` or `--trust-peer` peers. Removals while no subscription is up
  are missed.
