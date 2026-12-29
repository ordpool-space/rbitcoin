Fixed

- **Confirm now rejects a block whose first create `fk` is not strictly above
  its parent's last create `fk`, and stale archived descendant bodies clear
  together before planning.** `clear_archived_body_here` and tip
  revalidation's `drop_body_on_bad` share `Store::header_body_suffix` so
  clearing a header's body also drops every descendant on its `prev_fk` chain.
  `Query::clear_stale_archived_bodies` clears non-monotonic children (and
  children under a parent with no stored body) before `lookup_bind_archive_plan`
  and the IBD confirm load stage treat them as archived.
