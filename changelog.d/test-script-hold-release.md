Fixed

- **A test that cannot park the script workers in time no longer hangs its
  binary.** The hold in the net and electrum tests now releases the workers it
  already parked when it gives up, as the esplora one does, and all three wait
  up to 30 s for workers that are busy with other tests.
