Changed

- **P2PKH and P2WPKH inputs no longer copy script data to check a signature.**
  The P2PKH check reads the signature and public key straight from the input
  script, and the P2WPKH check builds its 25-byte BIP143 scriptCode on the
  stack. Validation results are unchanged.
