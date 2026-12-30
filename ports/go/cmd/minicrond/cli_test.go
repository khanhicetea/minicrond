package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/khanhicetea/minicrond/internal/logstore"
)

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = w
	runErr := fn()
	os.Stdout = orig
	_ = w.Close()
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, r)
	_ = r.Close()
	return buf.String(), runErr
}

func TestFollowLogsStreamPrefixes(t *testing.T) {
	encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("after") == "0" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{"sequence": 1, "stream": logstore.Stdout, "payload": encode("out line")},
					{"sequence": 2, "stream": logstore.Stderr, "payload": encode("err line")},
					{"sequence": 3, "stream": logstore.System, "payload": encode("sys line")},
				},
			})
			return
		}
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	t.Cleanup(server.Close)
	t.Setenv("MINICROND_URL", server.URL)
	t.Cleanup(closeClient)

	out, err := captureStdout(t, func() error {
		return followLogs("run-1", false, func(time.Duration) error { return nil })
	})
	if err != nil {
		t.Fatalf("followLogs: %v", err)
	}
	want := "out line\n[err] err line\n[minicrond] sys line\n"
	if out != want {
		t.Fatalf("output = %q, want %q", out, want)
	}
}

func TestCLIURLEscaping(t *testing.T) {
	t.Run("trigger job name and wait run id", func(t *testing.T) {
		var requests []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests = append(requests, r.Method+" "+r.RequestURI)
			w.Header().Set("Content-Type", "application/json")
			if r.Method == "POST" {
				_, _ = w.Write([]byte(`{"run_id":"r/1?x=2","status":"queued"}`))
				return
			}
			_, _ = w.Write([]byte(`{"run_id":"r/1?x=2","status":"succeeded"}`))
		}))
		t.Cleanup(server.Close)
		t.Setenv("MINICROND_URL", server.URL)
		t.Cleanup(closeClient)

		oldSleep := triggerWaitSleep
		triggerWaitSleep = func(time.Duration) error { return nil }
		t.Cleanup(func() { triggerWaitSleep = oldSleep })

		_, err := captureStdout(t, func() error {
			return trigger([]string{"a/b?c=1", "--wait"})
		})
		if err != nil {
			t.Fatalf("trigger: %v", err)
		}
		if len(requests) != 2 {
			t.Fatalf("requests = %v, want 2", requests)
		}
		if requests[0] != "POST /api/v1/jobs/a%2Fb%3Fc=1/trigger?wait=true" {
			t.Fatalf("trigger request = %q", requests[0])
		}
		if requests[1] != "GET /api/v1/runs/r%2F1%3Fx=2" {
			t.Fatalf("poll request = %q", requests[1])
		}
	})

	t.Run("logs run id", func(t *testing.T) {
		var gotURI string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotURI = r.RequestURI
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		t.Cleanup(server.Close)
		t.Setenv("MINICROND_URL", server.URL)
		t.Cleanup(closeClient)

		if err := logs([]string{"run/1?inject=1"}); err != nil {
			t.Fatalf("logs: %v", err)
		}
		if gotURI != "/api/v1/runs/run%2F1%3Finject=1/log?after=0&limit=1000" {
			t.Fatalf("logs request URI = %q", gotURI)
		}
	})

	t.Run("export format query", func(t *testing.T) {
		var gotFormat, gotEvil string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotFormat = r.URL.Query().Get("format")
			gotEvil = r.URL.Query().Get("evil")
			_, _ = w.Write([]byte("ok\n"))
		}))
		t.Cleanup(server.Close)
		t.Setenv("MINICROND_URL", server.URL)
		t.Cleanup(closeClient)

		out, err := captureStdout(t, func() error {
			return exportConfig([]string{"--format", "json&evil=1"})
		})
		if err != nil {
			t.Fatalf("exportConfig: %v", err)
		}
		if out != "ok\n" || gotFormat != "json&evil=1" || gotEvil != "" {
			t.Fatalf("format=%q evil=%q out=%q", gotFormat, gotEvil, out)
		}
	})
}

func TestRunDaemonAndInitConfigRejectExtraPositionalArgs(t *testing.T) {
	for _, args := range [][]string{
		{"extra"},
		{"--config", "minicrond.toml", "extra"},
	} {
		err := runDaemon(args)
		if err == nil || !strings.Contains(err.Error(), "unexpected argument") {
			t.Errorf("runDaemon(%v) = %v, want unexpected argument error", args, err)
		}
	}

	cfgPath := filepath.Join(t.TempDir(), "should-not-exist.toml")
	for _, args := range [][]string{
		{"extra"},
		{"--config", cfgPath, "extra"},
	} {
		err := initConfig(args)
		if err == nil || !strings.Contains(err.Error(), "unexpected argument") {
			t.Errorf("initConfig(%v) = %v, want unexpected argument error", args, err)
		}
	}
	if _, err := os.Stat(cfgPath); !os.IsNotExist(err) {
		t.Fatalf("initConfig created file despite unexpected argument: err=%v", err)
	}
}

func TestCLIFlagParsingRejectsUnknownAndPreservesOrder(t *testing.T) {
	t.Run("trigger rejects invalid args", func(t *testing.T) {
		for _, args := range [][]string{
			nil,
			{"--wait"},
			{"job", "--wat"},
			{"--wat", "job"},
			{"job", "extra"},
			{"job", "--wait=maybe"},
		} {
			if err := trigger(args); err == nil {
				t.Errorf("trigger(%v) succeeded, want error", args)
			}
		}
	})

	t.Run("trigger accepts flag before or after name", func(t *testing.T) {
		for _, tc := range []struct {
			args     []string
			wantWait string
		}{
			{[]string{"job"}, ""},
			{[]string{"job", "--wait"}, "true"},
			{[]string{"--wait", "job"}, "true"},
			{[]string{"--wait=false", "job"}, ""},
		} {
			var gotPath, gotWait string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.Path
				gotWait = r.URL.Query().Get("wait")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"run_id":"r1","status":"succeeded"}`))
			}))
			t.Setenv("MINICROND_URL", server.URL)
			_, err := captureStdout(t, func() error { return trigger(tc.args) })
			closeClient()
			server.Close()
			if err != nil {
				t.Fatalf("trigger(%v): %v", tc.args, err)
			}
			if gotPath != "/api/v1/jobs/job/trigger" || gotWait != tc.wantWait {
				t.Fatalf("trigger(%v): path=%q wait=%q, want wait=%q", tc.args, gotPath, gotWait, tc.wantWait)
			}
		}
	})

	t.Run("logs rejects invalid args", func(t *testing.T) {
		for _, args := range [][]string{
			nil,
			{"--follow"},
			{"-f"},
			{"run-1", "--bogus"},
			{"--bogus", "run-1"},
			{"run-1", "extra"},
			{"run-1", "--follow=maybe"},
		} {
			if err := logs(args); err == nil {
				t.Errorf("logs(%v) succeeded, want error", args)
			}
		}
	})

	t.Run("logs accepts flag before or after run id", func(t *testing.T) {
		for _, args := range [][]string{
			{"run-1"},
			{"run-1", "--follow=false"},
			{"--follow=false", "run-1"},
		} {
			var gotPath string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.Path
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"items":[]}`))
			}))
			t.Setenv("MINICROND_URL", server.URL)
			err := logs(args)
			closeClient()
			server.Close()
			if err != nil || gotPath != "/api/v1/runs/run-1/log" {
				t.Fatalf("logs(%v): path=%q err=%v", args, gotPath, err)
			}
		}
		for _, args := range [][]string{
			{"run-1", "--follow"},
			{"--follow", "run-1"},
			{"run-1", "-f"},
			{"-f", "run-1"},
		} {
			var gotPath string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.Path
				w.WriteHeader(http.StatusNotFound)
			}))
			t.Setenv("MINICROND_URL", server.URL)
			err := logs(args)
			closeClient()
			server.Close()
			if err == nil || !strings.Contains(err.Error(), "404") || gotPath != "/api/v1/runs/run-1/log" {
				t.Fatalf("logs(%v): path=%q err=%v", args, gotPath, err)
			}
		}
	})

	t.Run("export rejects unknown flags and extra args", func(t *testing.T) {
		for _, args := range [][]string{
			{"--bogus"},
			{"extra"},
			{"--format", "json", "extra"},
			{"--format"},
		} {
			if err := exportConfig(args); err == nil {
				t.Errorf("exportConfig(%v) succeeded, want error", args)
			}
		}
	})

	t.Run("export accepts default and format forms", func(t *testing.T) {
		for _, tc := range []struct {
			args       []string
			wantFormat string
		}{
			{nil, "toml"},
			{[]string{"--format", "json"}, "json"},
			{[]string{"--format=json"}, "json"},
		} {
			var gotFormat string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotFormat = r.URL.Query().Get("format")
				_, _ = w.Write([]byte("exported\n"))
			}))
			t.Setenv("MINICROND_URL", server.URL)
			_, err := captureStdout(t, func() error { return exportConfig(tc.args) })
			closeClient()
			server.Close()
			if err != nil || gotFormat != tc.wantFormat {
				t.Fatalf("exportConfig(%v): format=%q err=%v", tc.args, gotFormat, err)
			}
		}
	})
}
