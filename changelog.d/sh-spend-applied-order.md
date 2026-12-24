Fixed

- **The spend index's applied block on disk is never ahead of its keys file.**
  With `--sh-spend-index` a sync writes the keys file and the lists first and
  the applied height last. A disconnect writes both files itself, the lower
  height first, before it changes the lists.
