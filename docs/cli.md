# CLI reference

```
minicrond [command] [flags]
```

With no arguments the binary starts the daemon (same as `daemon`).

## Connection model

- **Default (local):** CLI commands talk to the daemon over its mode-0600
  Unix socket (`$MINICROND_DATA/minicrond.sock`). No token needed — access is
  granted by filesystem permission plus local peer credentials.
- **Remote:** set `MINICROND_URL` (e.g. `http://host:7423`) and the CLI
  switches to HTTP, requiring `MINICROND_TOKEN` (a bearer token).

### Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `MINICROND_CONFIG` | `minicrond.toml` | Bootstrap config path (`daemon`, `init`, `validate`) |
| `MINICROND_DATA` | `~/.local/share/minicrond` | Data directory (`daemon`, `logs`, local CLI socket) |
| `MINICROND_PROFILE` | `default` | Runtime profile (`default` or `minimal`; `minimal` optimizes RAM, threads, wakeups, and 7 s shutdown for per-container sidecars — see [ADR-28](adr/0028-minimal-profile.md)) |
| `GOGC` | unset (daemon uses `50`) | Go garbage-collector target. The daemon collects at +50% heap growth when this is unset; set `GOGC=100` for the Go default, or see [ADR-17](adr/0017-gc-pacing.md) |
| `MINICROND_URL` | unset | Switch CLI to TCP/HTTP mode |
| `MINICROND_TOKEN` | unset | Bearer token for `MINICROND_URL` and `export` |
| `MINICROND_BASE_PATH` | unset | Serve the daemon UI and API under an absolute URL prefix (e.g. `/tools/minicrond`) |
| `MINICROND_ALLOW_IFRAME` | unset | Allow embedding the web UI in an iframe (`1`/`true`/`*`, `'self'`, or allowed origin(s)) |
| `MINICROND_INIT` | unset | Set to `0` to disable the built-in PID 1 init shim in containers |
| `MINICROND_BIN` | — | Sandbox only: binary override used by `examples/local-test` |

## Commands

### `daemon` — run the scheduler

```sh
minicrond daemon [--config PATH] [--data-dir PATH]
```

Starts the daemon (foreground). `SIGHUP` triggers a config reload;
`SIGTERM`, `SIGINT` and `SIGQUIT` shut it down cleanly. Takes the instance lock
in the data directory; a second daemon against the same directory refuses to
start. As PID 1 (a container entrypoint) it runs a built-in init that forwards
signals and reaps orphaned processes; `MINICROND_INIT=0` disables it. See
[containers](operations.md#containers).

### `init` — write a bootstrap config

```sh
minicrond init [--config PATH]
```

Creates a minimal `minicrond.toml` (mode 0600); fails if the file exists.

### `validate` — check a bootstrap config

```sh
minicrond validate [PATH]
```

Loads the config with the same strict decoder and validators the daemon
uses.

### `list` — definitions

```sh
minicrond list
```

Prints every job and worker definition (JSON) with next fire time.

### `status` — daemon metadata

```sh
minicrond status
```

Version, schema, uptime, token fingerprint, capabilities, and diagnostics such
as `diagnostics.run_history` (whether history writes are currently deferred
because the metadata database is failing).

### `healthcheck` — container probe

```sh
minicrond healthcheck
```

GETs `/readyz` over the Unix socket (or `MINICROND_URL`) within 3 s. Prints
nothing on success; exits 0 when the daemon is ready, 1 otherwise. Suitable for
Docker `HEALTHCHECK`. Readiness does not depend on the databases.

### `reload` — hot-reload bootstrap config

```sh
minicrond reload
```

Same as `SIGHUP`. Server bind changes require a restart.

### `run` — trigger a job

```sh
minicrond run NAME [--wait]
```

Triggers an immediate run; `--wait` blocks until it finishes and prints the
final status.

### `start` / `stop` / `restart` — control a worker

```sh
minicrond start NAME
minicrond stop NAME
minicrond restart NAME
```

Runtime lifecycle control for a worker definition (including config-owned
workers). `start` lifts an operator hold or exhaustion and starts the worker;
`stop` stops the active run and holds it down; `restart` stops the active run
and starts a replacement once it exits.

### `runs` — recent runs of a definition

```sh
minicrond runs NAME [--limit N]
```

Prints recent runs for `NAME` as JSON (`--limit` defaults to 50, range 1–1000).

### `delete` — remove a definition

```sh
minicrond delete NAME
```

Deletes a registry-owned job or worker definition (config-owned definitions are
rejected). Past runs and logs are kept until retention removes them.

### `logs` — read a run's logs

```sh
minicrond logs RUN_ID [--follow | -f]
```

Prints tagged frames (stderr lines are prefixed `[err] `); `--follow`
keeps polling every 2 seconds once caught up (no polling without it), reusing
one connection for the whole command. Reads merge the SQLite archive and live
buffer files transparently. When the daemon is busy with other expensive reads
(HTTP 503 `read_busy`/`read_timeout`), the command waits the advertised
`Retry-After` (clamped to 1–10 s) and retries the same page: up to 5 times in a
row, or indefinitely with `--follow`.

### `export` / `import` — definition bundles

```sh
minicrond export [--format toml|json]
minicrond import PATH
```

`export` prints every definition as a portable bundle. `import` runs a
server-side preview (hash-checked) and then applies; re-importing updates
definitions by name. Workers and jobs are included; database-backed alert
channels and their credentials are excluded. Manage them in Settings → Alert
channels or via the alert-channel API.

### `crontab` — migrate your user crontab

```sh
minicrond crontab
# To import Alice's crontab into the root system service instead:
sudo env MINICROND_DATA=/var/lib/minicrond minicrond crontab --user alice
```

Without `--user`, reads the calling user's crontab and imports into the daemon
at `$MINICROND_DATA/minicrond.sock` (default: that user's data directory). With
`--user NAME`, the CLI must run as root: it reads and comments NAME's crontab
using `crontab -u NAME`, checks that the selected local daemon supports
`run_as`, and sets `run_as = "NAME"` on every imported job so they run as NAME,
not root. Set `MINICROND_DATA=/var/lib/minicrond` to target the root system
service; without it, a root CLI would look for a socket under root's home.
The daemon's TCP port does not select a daemon for this command, and
`MINICROND_URL` is rejected. Do not run `sudo minicrond crontab` without
`--user` when intending to migrate a non-root user's crontab: that reads
root's crontab instead.

The command lists the jobs to import and waits for **Enter**; typing anything
else cancels. It uses the daemon's import preview and only after a successful
import comments out the migrated lines with `# minicrond imported: `. Other
lines, including environment settings, stay in the crontab. Names already
present at preview time cause an error rather than being overwritten. This
requires an interactive terminal and the system `crontab` command.

Cron's `%` stdin syntax, `@reboot`, and `CRON_TZ`/`TZ` settings need manual
migration; the command rejects these rather than silently changing their
behavior. Check shell, environment, timezone and command behavior before
confirming; minicrond doesn't send cron mail. If updating the crontab fails
after import, the command reports that both schedulers may run the jobs:
comment out the original entries manually. Concurrent edits made during the
final `crontab -` installation cannot be locked out; avoid editing the
crontab while migrating.

### `token` — rotate the API token

```sh
minicrond token --rotate
```

The current token cannot be recovered or displayed; rotation prints the
new one. Rotation is unavailable while `server.tcp_enabled = false`.

### `service` — install/uninstall systemd units (root)

```sh
sudo minicrond service install [--user NAME] [--port N] [--force]
sudo minicrond service uninstall [--user NAME]
```

- Root daemon: unit `minicrond`, config `/etc/minicrond/config.toml`, data
  `/var/lib/minicrond`, port 7423.
- `--user NAME` (port required): unit `minicrond@NAME`, config
  `~NAME/.minicrond/config.toml`, runs as that user.
  The installer walks `~NAME` with descriptor-relative, no-symlink operations:
  it refuses a symlinked `.minicrond` or `config.toml` (and one swapped in
  during the install), an existing directory/config not owned by NAME, and
  only ever chowns the directory and file it created.

### `schema` — print the config JSON Schema

```sh
minicrond schema
```

Emits `schema/minicrond.schema.json` (embedded in the binary) — usable to
validate configs or power editors.

### `version`

```sh
minicrond version   # minicrond VERSION (commit) os/arch
```
