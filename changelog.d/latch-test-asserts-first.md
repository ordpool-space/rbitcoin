Fixed

- **The Class A in-flight latch test asserts the held sync succeeds.**
  `class_a_sync_in_flight_does_not_pass_a_latched_failure` accepted a first
  caller that refused, so when that thread started late the failure latched
  first and the test passed without the interleaving it names. The first
  caller now arms the second caller's failure from inside its own seal,
  before it walks the files, and the test asserts that the first caller
  succeeds and that the second returns only after the held sync. No
  production behavior changes (#2048).
