Changed

- **The upgrade of large scripts to stored history lists reads ahead.** Eight
  threads read the next creates of a script into the page cache before the
  upgrade thread collects them, so the disk serves several reads at once.
