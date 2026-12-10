Fixed

- **A `spent.delta` commit older than `spend_durable` no longer leaves those spends unspent.** Open replays from the commit's sealed tip when the marker is ahead of it, and a checkpoint with no new spends records that tip on the commit. A disconnect lowers the newest ring tip with the chain and does not publish a generation per block. The next checkpoint drops committed spends above that tip. An empty checkpoint stays below a spend annotate that failed before it noted those spends. Notes already in the open map are sealed at the chain tip. Stop the node before copying a datadir.
