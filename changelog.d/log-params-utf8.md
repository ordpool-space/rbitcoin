Fixed

- **The API call log no longer panics on non-ASCII params after an
  extended private key.** The redaction slice ended a fixed number of
  bytes past the key, and when that byte fell inside a multibyte UTF-8
  character the slice panicked. Every Electrum and JSON-RPC call runs this
  step, even with the API log off, so an Electrum client lost its
  connection and an RPC call returned HTTP 500 with the panic text. The
  slice now ends on a character boundary.
