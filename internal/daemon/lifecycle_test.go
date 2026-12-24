package daemon

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/khanhicetea/minicrond/internal/executor"
	"github.com/khanhicetea/minicrond/internal/model"
)

func occupiedLoopbackBind(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String()
}

func TestBasePathEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name, old, current string
		wantBasePathError  bool
	}{
		{"legacy ignored", "invalid", "", false},
		{"new validated", "", "invalid", true},
		{"new takes precedence", "invalid", "/valid", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BASE_PATH", tc.old)
			t.Setenv("MINICROND_BASE_PATH", tc.current)
			dir := t.TempDir()
			path := filepath.Join(dir, "minicrond.toml")
			cfg := fmt.Sprintf("[server]\nbind=%q\nunix_socket=false\n", occupiedLoopbackBind(t))
			if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}
			d := &Daemon{ConfigPath: path, DataDir: filepath.Join(dir, "data")}
			err := d.Run(t.Context())
			if err == nil || strings.Contains(err.Error(), "MINICROND_BASE_PATH") != tc.wantBasePathError {
				t.Fatalf("unexpected startup error: %v", err)
			}
		})
	}
}

func TestStartupFailureStopsExecutionAndReleasesLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "minicrond.toml")
	config := fmt.Sprintf("[server]\nbind=%q\nunix_socket=false\n", occupiedLoopbackBind(t))
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	d := &Daemon{ConfigPath: path, DataDir: filepath.Join(dir, "data")}
	if err := d.Run(t.Context()); err == nil {
		t.Fatal("expected startup failure")
	}
	if d.exec == nil {
		t.Fatal("startup failed before the execution service was created")
	}
	if _, err := d.exec.Trigger(t.Context(), model.Definition{}, "", "manual", nil); !errors.Is(err, executor.ErrShutdown) {
		t.Fatalf("executor still accepts work after startup failure: %v", err)
	}
	if err := d.Reload(t.Context()); err == nil {
		t.Fatal("reload accepted after shutdown")
	}
	next := &Daemon{DataDir: d.DataDir}
	if err := next.acquireLock(); err != nil {
		t.Fatalf("startup failure leaked lock: %v", err)
	}
	next.releaseLock()
}
