Changed

- **IBD frees a written batch on its own thread.** The confirm write
  freed each batch's decoded blocks and parent maps before it took the
  next one. It now hands the batch to `ibd-confirm-drop`. One batch
  waits there behind the one being freed, and the write blocks handing
  over a third. `ibd: perf_full` reports that wait as
  `write.free_wait_ms`.
