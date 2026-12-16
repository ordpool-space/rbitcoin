Fixed

- **A repeated fuse key stays a member, and a directory g-page pread stores a positive errno.**
  Two copies of one key are still that key. Five distinct keys keep the first seed. Empty fingerprint storage is empty. A g-page read of a directory reports the kernel errno as a positive os error.
