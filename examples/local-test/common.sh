# shellcheck shell=bash
# Shared helpers for start.sh / stop.sh / smoke.sh / mc.
# Not executable on its own; sourced by the other scripts.

EXAMPLE_DIR=$(cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(cd -- "$EXAMPLE_DIR/../.." && pwd)

die() {
	echo "error: $*" >&2
	exit 1
}

notice() {
	echo "notice: $*" >&2
}

# Load .env (creating it from .env.example on first run), then absolutize
# path-valued variables relative to EXAMPLE_DIR and export them.
load_env() {
	if [ ! -f "$EXAMPLE_DIR/.env" ]; then
		cp "$EXAMPLE_DIR/.env.example" "$EXAMPLE_DIR/.env"
		notice "created .env from .env.example (edit it to change bind/data paths)"
	fi
	set -a
	# shellcheck disable=SC1091
	. "$EXAMPLE_DIR/.env"
	set +a
	case ${MINICROND_CONFIG:-} in
	"") die "MINICROND_CONFIG is empty in .env" ;;
	/*) ;;
	*) MINICROND_CONFIG="$EXAMPLE_DIR/$MINICROND_CONFIG" ;;
	esac
	case ${MINICROND_DATA:-} in
	"") die "MINICROND_DATA is empty in .env" ;;
	/*) ;;
	*) MINICROND_DATA="$EXAMPLE_DIR/$MINICROND_DATA" ;;
	esac
	export MINICROND_CONFIG MINICROND_DATA
}

# Resolve the minicrond binary to use and set $BIN.
# Order: $MINICROND_BIN override, then build from source, then repo bin/.
resolve_bin() {
	if [ -n "${MINICROND_BIN:-}" ]; then
		[ -x "$MINICROND_BIN" ] || die "MINICROND_BIN=$MINICROND_BIN is not executable"
		BIN=$MINICROND_BIN
		return
	fi
	if command -v cargo >/dev/null 2>&1; then
		mkdir -p "$EXAMPLE_DIR/.bin"
		if [ ! -x "$EXAMPLE_DIR/.bin/minicrond" ]; then
			notice "building minicrond from source (override with MINICROND_BIN in .env)"
		fi
		(cd "$REPO_ROOT" && cargo build --locked --release) \
			|| die "cargo build failed"
		cp --remove-destination "$REPO_ROOT/target/release/minicrond" "$EXAMPLE_DIR/.bin/minicrond"
		BIN=$EXAMPLE_DIR/.bin/minicrond
		return
	fi
	if [ -x "$REPO_ROOT/bin/minicrond" ]; then
		BIN=$REPO_ROOT/bin/minicrond
		return
	fi
	die "no usable binary: install cargo, or set MINICROND_BIN in .env, or run 'make build' first"
}

# Echo the running daemon's pid, or fail if it is not running.
# The daemon writes its pid to $MINICROND_DATA/minicrond.lock while holding flock.
daemon_pid() {
	[ -f "$MINICROND_DATA/minicrond.lock" ] || return 1
	pid=$(head -n1 "$MINICROND_DATA/minicrond.lock" 2>/dev/null)
	case $pid in
	'' | *[!0-9]*) return 1 ;;
	esac
	[ -r "/proc/$pid/comm" ] || return 1
	grep -Eq '^minicrond$' "/proc/$pid/comm" 2>/dev/null || return 1
	echo "$pid"
}

# Write env.local, consumed by the example jobs via `env_file` so they can
# locate their scripts with an absolute path ($EXAMPLE_DIR) without baking
# one into the checked-in TOML. The daemon reads env_file relative to its
# own working directory, and start.sh always starts it from EXAMPLE_DIR.
write_env_local() {
	printf 'EXAMPLE_DIR=%s\n' "$EXAMPLE_DIR" >"$EXAMPLE_DIR/env.local"
}

wait_ready() {
	i=0
	while [ "$i" -lt 15 ]; do
		if "$BIN" status >/dev/null 2>&1; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	return 1
}
