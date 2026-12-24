# SNARK signer reference vectors

`vectors.json` holds reference values for the Mithril SNARK signer, produced
by the program in `vecgen_main.rs` built as a member of the Mithril workspace
at tag `2650.0` (input-output-hk/mithril; mithril-stm 0.14.4, mithril-common,
midnight-circuits 7.2.2, midnight-curves 0.3.1) and run with the `snark`
feature. In a checkout of that tag, copy `vecgen_main.rs` to
`vecgen/src/main.rs` and `vecgen_Cargo.toml` to `vecgen/Cargo.toml`, add
`vecgen` to the workspace members, then:

    cargo build -p vecgen --release && ./target/release/vecgen > vectors.json

All keys derive from fixed ChaCha20 seeds, so the keys, registrations and
Schnorr vectors are reproducible. The SNARK signatures produced through the
signer draw their nonce from the operating system, so those signature bytes
differ between runs; the tests recover the nonce from each signature rather
than depend on its value. Each signer's record includes `bls_vk`, which the
tests use to order equal-stake signers as the reference does. The file omits
the JSON form of the Schnorr keys, which the tests do not use.
`gen_poseidon_constants.py` regenerates `../../snark_poseidon_constants.go`
from the midnight-circuits source.
