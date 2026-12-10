Fixed

- **A scripthash extent page count covers the boundary page when that page is still inside the extent.**
  A zero base and a boundary past the last page keep the old count.
