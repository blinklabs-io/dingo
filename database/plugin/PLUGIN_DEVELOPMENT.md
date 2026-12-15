# Compiled-in Plugin Development

Dingo plugins are compiled-in Go providers registered explicitly on an
application-owned `plugin.Host`. Registration never happens in `init`, provider
configuration is decoded before construction, and the host owns `Start`/`Stop`.

Storage contracts remain in `database/plugin/blob`,
`database/plugin/metadata` and `database/plugin/immutable`; the generic
`plugin` package does not import any of these domains. The same platform also hosts consensus, mempool, and API providers.

Consensus providers implement `consensus.Provider`. One resolved instance must
make header authorization, leader scheduling, and chain comparison decisions
for the whole node. Keep ledger state and producer credentials in their owning
components: use `consensus.HeaderVerifier` for ledger-owned Praos checks and
the scheduler factory supplied by composition. A provider must return stable,
versioned network, database, and schedule identities. Register it explicitly in
`internal/plugins/register.go`; do not register from `init`.

The `storage.immutable` capability serves the ImmutableDB of promoted block
bodies. A provider returns `immutable.ImmutableDB`: the chunk directory
(`Dir`), the single writer (`Open`, returning an `immutable.Store` that
appends, syncs, reads by location, looks up points and truncates), marker reads
(`ReadBlockAt`), file listing (`ListFiles`) and streamed file reads
(`ReadFile`). The built-in `chunkfile` provider in
`database/plugin/immutable/chunkfile` is registered in every build; its
`compression: mithril` keeps completed chunks as Mithril-layout archives, and a
provider that compresses implements `ChunkArchiver` so Mithril adoption can
archive the chunks it takes in. Builds
with `dingo_extra_plugins` also register `s3` and `gcs` ImmutableDB
providers, selected automatically with the matching blob provider and reusing
its released bucket, namespace, and credentials configuration. Remote chunks
are authoritative: only the writable tail is staged under the data directory,
completed chunks are uploaded as chunk, secondary, then primary, and reads
retain at most two idle cached chunks; active reads keep their leased files
until completion. Snapshot file reads stream directly from the
selected provider. Reserved ImmutableDB objects are excluded from blob-key
iteration and blob-only backup. Remote providers require streamed
object-file operations from the matching blob provider. Provider descriptors
set `DurableClose`; host shutdown closes the open writer.

## External snapshot destinations

The SDK's `storage/backup` package exposes the `storage.backup/v0` contract.
Implement `backup.BackupDestinationServer`, embedding
`backup.UnimplementedBackupDestinationServer` by value (the interface has an
unexported method, and `backup.Implementation` panics at startup on a nil
embedded pointer), and pass `backup.Implementation(server)` to `plugin.Serve`
alongside any other capabilities the executable serves. The
[protobuf contract](../../sdk/plugin/proto/backup.proto) defines upload
publication, read bounds, pagination, deletion scope, and gRPC statuses.
Dingo streams snapshot objects by URI and basename. The server handles
object storage and credentials, and Dingo verifies signed manifests and
payloads. Configure the executable under `plugins.storage.backup`.

## Provider shape

Define a typed provider config, use the domain dependency bundle for shared
settings, and register a typed factory:

```go
type Config struct {
    Bucket string `yaml:"bucket"`
}

func RegisterProvider(host *plugin.Host) error {
    return plugin.Register(
        host,
        plugin.Descriptor{
            Capability:  plugin.CapabilityStorageBlob,
            Name:        "example",
            Description: "Example blob store",
        },
        func() Config { return Config{} },
        func(
            ctx context.Context,
            cfg Config,
            deps blob.ProviderDependencies,
        ) (*Store, plugin.Instance, error) {
            store, err := New(cfg.Bucket, deps.Logger)
            if err != nil {
                return nil, nil, err
            }
            lifecycle := plugin.Lifecycle{
                StartFunc: func(ctx context.Context) error {
                    if err := ctx.Err(); err != nil {
                        return err
                    }
                    return store.Start()
                },
                StopFunc: func(context.Context) error { return store.Stop() },
            }
            return store, lifecycle, nil
        },
    )
}
```

Keep shared node settings such as data directory, storage mode, logger, and
metrics registry in the dependency bundle. A local storage provider may expose
a typed `dataDir` override while using the injected directory as its fallback;
this preserves the application-wide database-path shortcut. Other provider
config contains only provider-specific settings. Configuration decoding rejects
unknown fields.

Register always-built providers in `internal/plugins/register.go`. Register
optional providers in `internal/plugins/register_extra.go`, guarded by
`dingo_extra_plugins`. Add the provider name to the known optional-provider
map so an untagged binary returns the actionable build-tag error.

## Configuration

```yaml
plugins:
  consensus:
    provider: praos
    config: {}
  storage:
    blob:
      provider: example
      config:
        bucket: blocks
```

Selector flags include `--consensus praos` and `--blob example`. Generic
environment paths flatten the capability and config field names, for example:

```text
DINGO_PLUGINS_STORAGE_BLOB_PROVIDER=example
DINGO_PLUGINS_STORAGE_BLOB_CONFIG_BUCKET=blocks
```

A `_FILE` suffix sets the field to the contents of a file instead, so a secret
such as a password need not appear in the environment. The contents are used
as a plain string, never parsed as YAML, with trailing line endings removed.
The file must be a regular file of at most 64 KiB whose contents are not
blank. On Unix the file and non-sticky path entries must be owned by the Dingo
user or root, directories must deny group and other writes unless they use the
sticky bit, and other users must have no file access (owner and group access is
allowed). Anything else fails configuration loading:

```text
DINGO_PLUGINS_STORAGE_METADATA_CONFIG_PASSWORD_FILE=/run/secrets/db-password
```

Orchestrators do not create such files by default. A Docker Swarm secret is
mounted with mode `0444`, so set the secret's `mode` to `0400` with a `uid`, or
to `0440` with a `gid`, matching the user Dingo runs as. A Kubernetes secret
volume defaults to `0644`, so set `defaultMode: 0400`, or `0440` with the pod's
`fsGroup`. On Windows the rule is stricter: the file's ACL may grant access only
to its owner, Administrators, SYSTEM, CREATOR OWNER and OWNER RIGHTS, so a grant
to any other user or group fails, including the group access Unix allows.

Setting both forms of one field is an error. Because the suffix is reserved, a
provider field whose name ends in `File` cannot be set from the environment.

Precedence is selector CLI flag, generic plugin environment, YAML, then
provider defaults. There are no provider-specific flags, mutable global option
destinations, or name-based storage constructors.

## Lifecycle and tests

Factories should construct resources without starting background work.
`Start` begins the provider and `Stop` must be idempotent. If startup fails,
the host stops that provider before returning the error. Composition code owns
unwinding previously started providers around their non-plugin dependents.

Most built-in storage stores expose `Start`/`Stop` with no context parameter,
so their lifecycle adapters honor cancellation only at the boundary:
`StartFunc` returns early on `ctx.Err()` before beginning work, but it cannot
interrupt a `Start` already in progress. The Badger provider is the exception:
it threads the stop context into `CloseContext`, stops periodic value-log GC,
and drains a non-cancelable in-flight rewrite through a one-time close. A
direct `CloseContext` call returns the context error at its deadline while that
close continues in the background. The provider is registered with
`DurableClose`, so the host calls it with a context that ignores the deadline
and waits for the close to finish. If a store's own start/stop accepts a
context, thread it through instead.

Composition code must not treat a context-bounded storage `Stop` as proof that
the resource has drained. A live replacement must either observe completed
cleanup or fail closed; it must never resolve a new provider against the same
path while the old provider may still be closing in the background.

Test strict configuration decoding, construction/start failures, normal stop,
and the subsystem contract. Storage providers must preserve transaction,
iterator-lifetime, optimization, and persisted-format
semantics. Run both:

```text
go test ./...
go test -tags dingo_extra_plugins ./...
```

## Conformance tests

`internal/test/storagetest` provides a shared behavioral contract for storage
plugins, including CRUD and large-payload round-trips,
transaction/rollback/iteration semantics, concurrent access, an
operation-timeout bound, and (as standalone per-plugin tests alongside it)
unreachable-endpoint, bad-credential, and resource-cleanup checks. See
[`internal/test/storagetest/README.md`](../../internal/test/storagetest/README.md)
for what each check covers, the environment variables each cloud/database
backend reads, and CI availability.

Add a new plugin's conformance test as a thin in-package test in its own
package, so it can use the plugin's real constructor, in the `_test.go` file
named for the implementation file it exercises:

```go
func TestBlobStoreConformance(t *testing.T) {
    storagetest.RunBlobStoreConformance(t, func(t *testing.T) blob.BlobStore {
        store, err := New(/* the plugin's own constructor and options */)
        require.NoError(t, err)
        require.NoError(t, store.Start())
        t.Cleanup(func() { require.NoError(t, store.Stop()) })
        return store
    })
}
```

`newStore` is called once; the harness reuses that store across every
subtest, so construction against a real bucket or database stays cheap.
Cloud- or database-backed plugins skip cleanly (never fail) when their
backend is not configured, following the same convention this repository
already uses for cloud credentials and CI database services.

`internal/integration/storage_migration_test.go` covers a distinct
concern -- migrating data between two different plugins, not just each
plugin in isolation -- by writing a small dataset through one backend's
typed API and replaying the exact retrieved values into a second backend.

## Out-of-process providers

`plugin.RegisterExternal[S, D]` registers a provider that runs as a separate
executable and serves its capability over gRPC. Its `bind` function turns the
connection into the capability's service type (typically a generated client),
so `Resolve[S, D]` returns the same typed value a compiled-in provider does;
the provider ignores `D`. Its typed configuration is `plugin.ExternalConfig`:
`command`, `args`, `env`, `runtimeDir` and the start, stop and keepalive
timeouts. The plugin's environment is exactly `env`; the host's is not
inherited. Plugin authors serve with `sdk/plugin.Serve(manifest, impls...)`
from a module that imports only the SDK.

Launch builds the process through a `plugin.CommandFunc` (`WithCommand`), the
one place that owns the command line and environment. The host creates a
private runtime directory and a random one-time token, starts the process and
writes one JSON line to its standard input: control protocol version, socket
path, token. Standard input stays open; a plugin that sees it close exits, so
a dead host leaves no orphan. The plugin serves its capability services and
the `dingo.plugin.v0.Control` service on that socket and rejects any call
other than `Negotiate` without the token. The socket path may be at most 100
bytes, for the `sun_path` limit.

`Negotiate` carries the control protocol version, the requested capability and
a nonce, and is the one call sent without the token. The plugin answers with
its protocol version, the capabilities it implements and an HMAC of the nonce
keyed by the token, which the host verifies before any call carries the token.
A different protocol version, or a capability with the same name at another
version, is a startup error naming both. A process that exits before
negotiating fails `Resolve` at once with its exit status and the tail of its
standard error. A failed start stops the process and removes the runtime
directory. A process that fails verification never receives the token, so it
is stopped with signals only.

After start the host pings the plugin every `keepaliveInterval` and watches the
process. An exit or a failed ping is logged with the capability, provider and
cause, then passed to the handler set by `Host.SetFailureHandler`. `Node.New`
installs a handler that records the failure as the node's fatal error, so
`Run` returns an error naming the plugin. Stopping a plugin first ends the
keepalive and exit watch, so an orderly stop is never reported as a failure,
then sends `Control.Stop` and SIGTERM, each bounded by `stopTimeout` and the
stop context, and finally SIGKILL. Because of that bound, `RegisterExternal`
rejects a descriptor with `DurableClose`. A relative `runtimeDir` is made
absolute before the socket path is built.

The control protocol is `sdk/plugin/proto/plugin.proto`. `make proto`
generates it into `sdk/plugin/internal/pluginrpc` and into `plugin/pluginrpc`,
because the node module does not import the SDK module. External plugins need
Unix sockets and signals; their tests skip on Windows. A thin launcher is used
instead of hashicorp/go-plugin (MPL-2.0): the handshake, token check and
process control are small, and the SDK module stays free of a copyleft
dependency.
