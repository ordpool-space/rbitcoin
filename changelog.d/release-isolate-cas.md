Fixed

- **IBD keeps a single-block isolation request made while an earlier one
  is being released.** When a confirmed tip reached the old request's last
  height, the release loaded the request and then cleared it. A rewind and
  a new multi-block reject between those two steps had its newer request
  cleared too, so confirm spent one more multi-block attempt before
  isolating again. The release now clears only the request it read (#2114).
