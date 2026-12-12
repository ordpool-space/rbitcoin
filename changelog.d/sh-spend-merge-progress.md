Changed

- **The spend index's merge shows how far it is.** Its progress line
  names `scripts_done=… of … (…%) eta_s=…`, and the status (`/progress`,
  `GET /internal/sh-spend-index`) carries `done`, `total`, `percent` and
  `eta_secs` for it: tracked scripts with a complete history of all
  tracked, and the rest at the merge's rate.
