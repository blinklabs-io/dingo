# SNARK signer reference vectors

`vectors.json` holds reference values for the Mithril SNARK signer, produced
by the program in `vecgen_main.rs` (manifest `vecgen_Cargo.toml`) built as a
member of the Mithril workspace at tag `2650.0`
(input-output-hk/mithril; mithril-stm 0.14.4, mithril-common, midnight-circuits
7.2.2, midnight-curves 0.3.1) and run with the `snark` feature:

    cargo build -p vecgen --release && ./target/release/vecgen > vectors.json

All keys derive from fixed ChaCha20 seeds, so the output is reproducible; the
file here omits the BLS keys and the JSON form of the Schnorr keys, which the
tests do not use. `gen_poseidon_constants.py` regenerates
`../../snark_poseidon_constants.go` from the midnight-circuits source.
