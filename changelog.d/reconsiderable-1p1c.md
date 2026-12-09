Fixed

- **A peer's low-fee parent and the child that pays for it enter as 1p1c
  under fee pressure.** A parent that clears the static min relay feerate
  but not the rolling floor (`mempool min fee`) is reconsiderable, as in
  Core, and enters with its paying child in either arrival order, from one
  peer or two. A parent below the static min relay feerate still enters
  only as TRUC or beside a child that spends its dust output, as Core
  `PreChecks` allows.
  A parent that carries dust pairs only with a waiting child that spends
  it, so a child that skips the dust does not take the pair's slot.
