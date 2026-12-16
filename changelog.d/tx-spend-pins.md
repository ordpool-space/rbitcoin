Fixed

- **A second spend of one output keeps both spenders, and a repeat does not.**
  A repair refuses when the body is longer than the txid stem and the locator matches the txids. An input count that disagrees with the input stem is refused.
