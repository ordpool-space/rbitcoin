Changed

- With `RBITCOIN_IO=pread`, the default on macOS, a read batch starts its worker threads only once it has read for 200 µs on the calling thread and at least eight reads are left. A small batch whose pages are cached finishes before that and no longer pays for starting them.
