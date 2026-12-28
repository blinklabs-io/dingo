# Single-node local DevNet

Run Dingo's bundled private network with one command:

```sh
# From a Dingo checkout, after `make build`:
./dingo devnet

# Or use the published npm package (Node.js 22+ and tar required):
npx @blinklabs/dingo devnet
```

The command starts one Dingo node with block production enabled and no outbound
peers. It uses the bundled DevNet genesis and test keys, so it does not need
Docker, a Cardano node, or a separate genesis-generation step.

Serving with `runMode: dev` always selects API storage and Dingo's regular
keyed block producer, regardless of the configured `storageMode` or
`blockProducer` values. The configuration still needs valid VRF, KES, and
operational-certificate credentials; `dingo devnet` provisions local test keys
for that purpose.

By default, configuration, test keys, and the database live in a private
temporary directory that is removed when the node exits, including after
Ctrl+C. Each invocation starts a fresh chain and leaves the current directory
untouched.

To retain and reuse a chain, give Dingo a state directory:

```sh
./dingo devnet --data-dir ./.dingo-devnet
```

Run the same command again to resume that chain. Reset it with:

```sh
./dingo devnet --data-dir ./.dingo-devnet --reset
```

The first run requires an empty directory. Dingo places a marker there before
creating its database, generated config, and test-key copies. `--reset` only
recreates those Dingo-managed paths; other files in the directory are kept.
Dingo rejects another invocation using the same directory, including attempts
to reset it while its node is running. Copied state directories are rebound to
their new database, config, and key paths when reused.

The state directory also contains transaction funding credentials:

| File | Purpose |
| --- | --- |
| `cardano/keys/faucet.skey` | Payment signing key for spending faucet funds |
| `cardano/keys/faucet.vkey` | Corresponding payment verification key |
| `cardano/keys/faucet.addr` | Bech32 payment address, funded with 900,000 test ADA at genesis |

For persistent state, read the address with:

```sh
cat ./.dingo-devnet/cardano/keys/faucet.addr
```

Use `faucet.skey` to sign transactions spending that address's UTxOs, and use
network magic `42` when querying or submitting with Cardano tooling. The
allocation is the initial balance; restarting a retained chain does not refill
spent funds. Resuming an older state directory also installs these files without
resetting the chain. Without `--data-dir`, they live in the temporary directory
printed at startup and are removed on exit along with the rest of the state.

## Node socket

The node-to-client socket is `dingo.socket` inside the private state
directory, and the startup message prints its path. Nothing is created in the
current directory, so `dingo devnet` also starts from a group-writable one. If
the state directory path is too long for a Unix socket address (104 bytes on
macOS, 108 on Linux, less room for staging), Dingo uses a private `0700`
directory named `dingo-devnet-<hash>` under the system temporary directory
instead, and removes it on exit. It fails with a clear error if no short
enough path exists; use a shorter `--data-dir`.

On Windows the node listens on a named pipe instead of a Unix socket. The
pipe is named `\\.\pipe\dingo-devnet-<hash>`, where the hash is derived from
the state directory, so it is stable across restarts of the same state and
different for each state directory. The startup message prints the pipe name.

## Faucet

`dingo devnet` serves a faucet that pays from the funded faucet key above, at
`127.0.0.1:3010` by default. Change the address with `--faucet-address`, or
pass `--faucet-address ""` to disable it. Only `dingo devnet` serves it; a
plain `dingo` run never does.

```sh
curl -X POST http://127.0.0.1:3010/fund \
  -d '{"address": "addr_test1...", "lovelace": 100000000}'
# {"tx_hash":"..."}
```

`lovelace` is an integer or a decimal string. The response is sent after the
payment is in a block, so the address can be queried right away (for example
through the Blockfrost API on `127.0.0.1:3000`). Requests are served one at a
time, so each payment can spend the change of the one before it. Each request
still gets its own status from the table below; for example, a request the
remaining funds cannot cover gets 422.

| Status | Meaning |
| --- | --- |
| 200 | `{"tx_hash": "<hex>"}`, the payment is in the ledger |
| 400 | `{"error": "..."}`: malformed body, not a payment address for network magic 42, or `lovelace` below the minimum UTxO value |
| 405 | method other than `POST` |
| 422 | the faucet cannot cover the payment |
| 500 | the faucet could not build the payment |
| 502 | the node rejected the payment, or answered a query with something the faucet cannot use, such as a ledger era other than Conway |
| 503 | the node is not ready yet, or the request was cancelled while it waited for an earlier one; retry |
| 504 | the payment was sent but did not reach the ledger in time, or the node's answer to it was lost; it may still land, so its inputs stay reserved |

These keys and this network are for local testing and must not be used with
real funds.

For multi-node consensus and reference-conformance scenarios, use the separate
[DevNet integration harness](../internal/test/devnet/README.md).
