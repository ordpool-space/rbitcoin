Fixed

- **A txstat overflow blob returns each tail with its index.**
  Fewer than three bytes after a tail is a short record. Three bytes that name a longer tail are refused.
