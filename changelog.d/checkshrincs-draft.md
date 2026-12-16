Added

- **OP_CHECKSHRINCS (bip-checkshrincs draft) on regtest.** In tapscript,
  0xd2–0xd4 check SHRINCS signatures under 48-byte SHRINCS keys, with key
  version 3 and the context `bitcoin/tapscript`. A non-empty signature costs
  75 validation weight, or 750 when its indicator byte is 255 (stateless).
  As in OP_CHECKSIG*, an empty key fails the script and a key of any other
  size is an unknown type that a non-empty signature passes, here at no
  validation weight. In a tapscript that holds one, witness stack elements
  and pushes may be up to 6000 bytes instead of 520, and every opcode
  treats them as any other element. It activates with P2MR, as one
  deployment: Confirm enforces it from regtest height 1, moved by
  `test_activation_height=p2mr@H`, which other networks but mainnet also
  take. The mempool applies it on every network, which only tightens what
  it admits.
- `bcs-harness` takes the flag names `P2MR` and `CHECKSHRINCS`.
