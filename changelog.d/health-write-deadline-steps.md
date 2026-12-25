Changed

- **The health write-deadline test steps the clock until the close arrives.**
  The deadline starts again with each byte the kernel still takes from the
  listener, so a single step could come too early and the test failed on a
  busy runner.
