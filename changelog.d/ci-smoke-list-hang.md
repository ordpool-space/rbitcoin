Fixed

- **`ci-os-smoke.sh` no longer hangs on Windows when a test list passes 64 KiB.**
  Git Bash hangs on a here-string a little over 65535 bytes long, and the store
  suite's list is close to that.
