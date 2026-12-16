Fixed

- **SV2 and node config tests pin the cap and bound edges the nightly
  mutants found open.** A template deadline equal to now is due. Each SV2
  timing cap starts, and shutdown aborts an earlier live session. The client
  payload cap equals the largest encoded `SubmitSolution`. A negative
  `max_tip_age` is refused, and an existing cold datadir keeps its mode.
