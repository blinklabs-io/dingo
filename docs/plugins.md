# Plugin distribution

External plugins are separate executables that provide a capability to the
node, such as a storage role or an API. They are distributed as signed OCI
artifacts. `dingo plugin` installs them and `plugins.lock` pins exactly what
the node may run.

This page covers installing and operating plugins. Writing a plugin and the
plugin protocol are in the
[plugin development reference](../database/plugin/PLUGIN_DEVELOPMENT.md#out-of-process-providers).

## What an install does

```sh
dingo plugin install ghcr.io/blinklabs-io/dingo-plugin-<name>:v0.1.0
```

1. Resolves the tag to the digest of the release's signed image index. A
   reference needs a tag or a digest; there is no implicit `latest`.
2. Looks for a Sigstore bundle stored beside that digest in the registry and
   accepts the release only if the bundle attests the digest and was signed by
   a [trusted identity](#trust-policy). A release with no bundle, or one
   signed by anyone else, is refused and nothing is written.
3. Fetches the build for this host's `os/arch` and unpacks it. Every blob is
   checked against its digest, so the unpacked files are covered by the
   signed index digest.
4. Shows the plugin, signer, capabilities and the permissions it requests,
   and asks for confirmation. `--yes` approves without asking, which
   non-interactive installs need.
5. Installs to `<dir>/<name>/<digest>/` and records the plugin in
   `plugins.lock`. Earlier releases of the same plugin are removed.

`--platform os/arch` installs the build for another platform.

## Commands

| Command | What it does |
| --- | --- |
| `dingo plugin install <ref>` | Verify and install a release, then pin it. |
| `dingo plugin list` | List locked plugins and whether their files match the lock (`ok`, `mismatch`, `missing`), plus directories the lock does not name (`unlocked`). |
| `dingo plugin remove <name>` | Delete the plugin and its lock entry. |
| `dingo plugin verify [name]` | Check files on disk against the lock, which is what the node checks at start. `--online` also fetches the locked digest, verifies its signature again, and confirms the installed files are what that signed release contains. |
| `dingo plugin update [name]` | Move to the highest `vX.Y.Z` tag, or to `--to <tag>`. Without `--to`, a release that is older than the installed one is refused, as is any update when the installed version is not vX.Y.Z and so cannot be ordered; name it with `--to` to move back. A `vX.Y.Z` tag is accepted only when the signed manifest names that same version. The new release must be signed by a trusted identity. An update that requests permissions beyond what you granted is shown and needs approval again; otherwise the new release gets what it declares, which is within your earlier grant. `verify --online` and `update` use the platform recorded in the lock. |

`verify` and `update` without a name act on every locked plugin.

## Trust policy

By default an install accepts only Blink Labs' release signing identity: the
`release.yml` workflow of `blinklabs-io/dingo-plugins` running on a `vX.Y.Z`
tag, as certified by GitHub Actions' OIDC issuer. Third-party signers are not
supported before 1.0. The policy is still configurable under
`pluginStore.trust`, so a fork can accept its own release workflow; each
identity is an issuer and a pattern that the certificate subject must match in
full.

Signature checking needs the Sigstore trusted root. By default it is fetched
over TUF, which needs network access. Set `pluginStore.trust.trustedRoot` to a
local `trusted_root.json` to verify offline.

Registries are accessed anonymously. Private registries are not supported.

## plugins.lock

`plugins.lock` (default `<dir>/plugins.lock`) is JSON and is written only by
`dingo plugin`. For each plugin it records the repository, version, platform,
the signed index digest, the SHA-256 of the installed executable and
`manifest.json`, and the permissions you granted. It is safe to commit.
Commands that change it hold an exclusive lock on `plugins.lock.guard` next to
it, so two concurrent installs cannot overwrite each other's entry.

The node resolves a plugin's executable only from the lock. At start, and in
`dingo plugin verify`, a plugin is refused unless:

- the plugin is in the lock;
- `<dir>/<name>/<digest>/` exists and holds regular files (not symlinks);
- the executable and manifest hashes equal the lock's;
- the files are not writable by group or others, and every directory from the
  release directory up to the filesystem root is owned by the current user or
  root and is not writable by group or others unless it has the sticky bit
  (Unix). A symlinked store directory is followed and both chains are checked.
  No other user can then swap the verified executable for another.

A refusal stops the node before the plugin runs. An unreadable or
unrecognised lock is also an error, never an empty lock that permits nothing
or everything.

Select an installed plugin by name where its capability is configured. The
node currently starts external providers for `plugins.storage.backup`, so that
is where a plugin's name goes: `plugins.storage.backup.provider: <name>`. Do
not set `command` or `permissions` for it: they come from the lock, and a
selection that sets them is refused so the lock cannot be bypassed.

The lock is checked for every plugin selection, whatever its capability. A
provider that sets its own `command` but is not in the lock is refused unless
`pluginStore.allowDev` is on, because nothing has verified that executable.

### Permissions

The manifest declares the most a plugin may hold, and the lock records what
you granted, which is everything the manifest declares unless you edit the
lock to narrow it. The node passes the grant to the plugin; a grant beyond the
plugin's own manifest is a start error. Permissions are not enforced by
sandboxing: the node does not confine the process.

## Development plugins

```yaml
pluginStore:
  allowDev: true
plugins:
  storage:
    backup:
      provider: file:///home/me/src/my-plugin/dingo-plugin-myplugin
```

A `file://` provider runs a local executable with no installation, signature
check or lock. It works only with `pluginStore.allowDev` (`--plugin-allow-dev`)
and logs a warning at start. The plugin's name is taken from the file name
without the `dingo-plugin-` prefix, and a backup destination URI uses that
name as its scheme (`myplugin://bucket/prefix`). Do not enable it in
production.

## Configuration

| Setting | Flag | Environment | Default |
| --- | --- | --- | --- |
| `pluginStore.dir` | `--plugin-dir` | `DINGO_PLUGIN_STORE_DIR` | `.dingo-plugins` |
| `pluginStore.lockFile` | `--plugin-lock-file` | `DINGO_PLUGIN_STORE_LOCK_FILE` | `<dir>/plugins.lock` |
| `pluginStore.allowDev` | `--plugin-allow-dev` | `DINGO_PLUGIN_STORE_ALLOW_DEV` | `false` |
| `pluginStore.trust.trustedRoot` | `--plugin-trusted-root` | `DINGO_PLUGIN_STORE_TRUSTED_ROOT` | public-good root over TUF |
| `pluginStore.trust.identities` | YAML only | | Blink Labs release workflow |

See `dingo.yaml.example` for the full block.

## Troubleshooting

- **`has no signature` or `no trusted signature`**: the release carries no
  Sigstore bundle, or none was signed by an identity in the trust policy. The
  message lists why each bundle failed.
- **`fetch Sigstore trusted root`**: the TUF root could not be fetched. Set
  `trustedRoot` for offline use.
- **`does not match the plugin lock`**: a file changed since install, a
  release directory is missing, or the files are group/world writable. Run
  `dingo plugin verify <name>`; reinstall with `dingo plugin install` to
  repair.
- **`plugin has no build for <os/arch>`**: the release does not publish your
  platform. `--platform` installs another one, which will not run here.
