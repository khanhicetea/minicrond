package config

import (
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"testing"

	"github.com/khanhicetea/minicrond/internal/model"
)

func TestLoadSettingsOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[server]\nbind='127.0.0.1:9000'\n[scheduler]\ntimezone='UTC'\n")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Bind != "127.0.0.1:9000" || cfg.Scheduler.MaxConcurrentRuns != 32 || cfg.Storage.KeepRunsDefault != 10000 || cfg.Storage.KeepForDefault != 7 {
		t.Fatalf("unexpected config: %#v", cfg)
	}
}

func TestUnixOnlyConfigRequiresSocketAndIgnoresUnusedBind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[server]\ntcp_enabled=false\nbind='not a TCP address'\n")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.TCPOn() || !cfg.Server.UnixOn() {
		t.Fatalf("unexpected listeners: %+v", cfg.Server)
	}
	mustWrite(t, path, "[server]\ntcp_enabled=false\nunix_socket=false\n")
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "cannot both be false") {
		t.Fatalf("expected no-listener error, got %v", err)
	}
	mustWrite(t, path, "[server]\ntcp_enabled=true\nbind='not a TCP address'\n")
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "server.bind") {
		t.Fatalf("expected bind error, got %v", err)
	}
}

func TestLoadConfigDefinitions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[defaults]\nshell='/bin/bash'\n[[init]]\nname='prepare'\ncommand='true'\n[[job]]\nname='tick'\ncommand='true'\nschedule='@every 1m'\n[[worker]]\nname='serve'\ncommand='sleep 60'\n")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Definitions()) != 3 || !cfg.Init[0].RunOnStart || cfg.Init[0].Schedule != "" || cfg.Init[0].Source != "config" || cfg.Jobs[0].Shell != "/bin/bash" || cfg.Workers[0].Kind != model.KindWorker {
		t.Fatalf("unexpected config definitions: %+v", cfg.Definitions())
	}
	for _, content := range []string{
		"[include]\npaths=['jobs/*.toml']\n",
		"[[init]]\nname='same'\ncommand='true'\n[[job]]\nname='same'\ncommand='true'\n",
		"[[init]]\nname='bad'\ncommand='true'\nschedule='@daily'\n",
	} {
		mustWrite(t, path, content)
		if _, err := Load(path); err == nil {
			t.Fatalf("accepted invalid config %q", content)
		}
	}
}

func TestLoadJobDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[defaults]\nshell='/bin/bash'\nretries=3\nretry_delay=12\n[defaults.env]\nFOO='bar'\n")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	job := model.Definition{Name: "job", Command: "true"}
	if err := ValidateDefinition(&job, cfg.Defaults); err != nil {
		t.Fatal(err)
	}
	if job.Shell != "/bin/bash" || job.Retries != 3 || job.RetryDelay != 12 || job.Env["FOO"] != "bar" {
		t.Fatalf("job defaults not applied: %#v", job)
	}
	worker := model.Definition{Name: "worker", Kind: model.KindWorker, Command: "true"}
	if err := ValidateDefinition(&worker, cfg.Defaults); err != nil {
		t.Fatal(err)
	}
	if worker.Shell != "/bin/bash" || worker.Retries != 0 || worker.RetryDelay != 0 {
		t.Fatalf("worker common defaults/retry isolation incorrect: %#v", worker)
	}
	for _, invalid := range []string{"[defaults]\nretries=-1", "[defaults]\ncommand='true'", "[defaults]\nunknown=1"} {
		mustWrite(t, path, invalid)
		if _, err := Load(path); err == nil {
			t.Errorf("expected invalid defaults: %s", invalid)
		}
	}
}

func TestParseImportGlobalDefaults(t *testing.T) {
	global := model.Definition{Shell: "/bin/bash", Grace: 40, RetryDelay: 15}
	content := "[defaults]\nshell='/bin/zsh'\n[[job]]\nname='first'\ncommand='true'\n[[job]]\nname='second'\ncommand='true'\ngrace=3\n[[worker]]\nname='worker'\ncommand='true'\n"
	defs, err := ParseImport([]byte(content), global)
	if err != nil {
		t.Fatal(err)
	}
	if defs[0].Shell != "/bin/zsh" || defs[0].Grace != 40 || defs[0].RetryDelay != 15 || defs[1].Grace != 3 || defs[2].Grace != 40 {
		t.Fatalf("unexpected merged defaults: %#v", defs)
	}
}

func TestParseImportAppliesDefaults(t *testing.T) {
	defs, err := ParseImport([]byte("[defaults]\nshell='/bin/bash'\n\n[[job]]\nname='hello'\ncommand='echo hi'\n\n[[worker]]\nname='worker'\nargv=['sleep','10']\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(defs) != 2 || defs[0].Kind != model.KindJob || defs[1].Kind != model.KindWorker {
		t.Fatalf("unexpected definitions: %#v", defs)
	}
	if defs[0].Shell != "/bin/bash" || defs[1].Shell != "/bin/bash" {
		t.Fatalf("defaults not applied: %#v", defs)
	}
}

func TestParseImportStrictAndAtomic(t *testing.T) {
	cases := []string{
		"unknown=true\n",
		"[[job]]\nname='same'\ncommand='true'\n[[worker]]\nname='same'\ncommand='true'\n",
		"[[job]]\nname='bad name'\ncommand='true'\n",
	}
	for _, content := range cases {
		if _, err := ParseImport([]byte(content)); err == nil {
			t.Fatalf("expected error for %q", content)
		}
	}
}

func TestLogArchiveDefaultsAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Logs.WorkerFlushInterval != 15 || cfg.Logs.DBKeepFor != 30 || cfg.Logs.DBPruneAt != "03:30" || cfg.Logs.DBMaxSize != 0 || cfg.Logs.Durability != "batch" {
		t.Fatalf("unexpected log defaults: %#v", cfg.Logs)
	}
	if cfg.Storage.Synchronous != "full" {
		t.Fatalf("storage.synchronous default = %q", cfg.Storage.Synchronous)
	}
	for _, logs := range []string{"worker_flush_interval=-1", "worker_flush_interval='15m'", "db_keep_for=-1", "db_keep_for='720h'", "db_prune_at='25:00'", "db_max_size=-1", "durability='always'"} {
		mustWrite(t, path, "[logs]\n"+logs+"\n")
		if _, err := Load(path); err == nil {
			t.Fatalf("expected invalid logs config for %s", logs)
		}
	}
	mustWrite(t, path, "[storage]\nsynchronous='off'\n")
	if _, err := Load(path); err == nil {
		t.Fatal("expected invalid storage.synchronous")
	}
	mustWrite(t, path, "[storage]\nsynchronous='normal'\n[logs]\ndurability='frame'\ndb_max_size=2048\n")
	cfg, err = Load(path)
	if err != nil || cfg.Storage.Synchronous != "normal" || cfg.Logs.Durability != "frame" || cfg.Logs.DBMaxSize != 2048 {
		t.Fatalf("explicit settings: %#v %#v, error %v", cfg.Storage, cfg.Logs, err)
	}
}

func TestLogSyncWindowDefaultsAndValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "")
	cfg, err := Load(path)
	if err != nil || cfg.Logs.SyncInterval != 2000 || cfg.Logs.SyncMaxDirty != 1024 {
		t.Fatalf("sync window defaults: %#v, error %v", cfg.Logs, err)
	}
	mustWrite(t, path, "[logs]\nsync_interval=500\nsync_max_dirty=4096\n")
	cfg, err = Load(path)
	if err != nil || cfg.Logs.SyncInterval != 500 || cfg.Logs.SyncMaxDirty != 4096 {
		t.Fatalf("explicit sync window: %#v, error %v", cfg.Logs, err)
	}
	for _, logs := range []string{"sync_interval=-1", "sync_interval=99", "sync_interval=60001", "sync_interval='2s'", "sync_max_dirty=-1", "sync_max_dirty=65537"} {
		mustWrite(t, path, "[logs]\n"+logs+"\n")
		if _, err := Load(path); err == nil {
			t.Fatalf("expected invalid logs config for %s", logs)
		}
	}
}

func TestFileAlertChannelsAreRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[[alert_channel]]\nname='ops'\ntype='telegram'\nbot_token='env:BOT_TOKEN'\nchat_id='123'\n")
	if _, err := Load(path); err == nil {
		t.Fatal("expected removed alert_channel field to be rejected")
	}
}

func TestSizeUnits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	mustWrite(t, path, "[logs]\nmax_line=256\n")
	cfg, err := Load(path)
	if err != nil || cfg.Logs.MaxLine != 256 {
		t.Fatalf("logs.max_line = %d, %v", cfg.Logs.MaxLine, err)
	}
	for _, value := range []string{"-1", "16385", "'256KiB'"} {
		mustWrite(t, path, "[logs]\nmax_line="+value+"\n")
		if _, err := Load(path); err == nil {
			t.Errorf("expected invalid max_line %s", value)
		}
	}
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{"0", true}, {"1", true}, {"1048576", true}, {"-1", false}, {"1048577", false}, {"'10MiB'", false},
	} {
		_, err := ParseImport([]byte("[[job]]\nname='job'\ncommand='true'\nlog_max=" + tc.value + "\n"))
		if (err == nil) != tc.valid {
			t.Errorf("log_max=%s: error = %v, valid = %v", tc.value, err, tc.valid)
		}
	}
}

func TestParseImportRejectsDurationStrings(t *testing.T) {
	_, err := ParseImport([]byte("[[job]]\nname='legacy'\ncommand='true'\ntimeout='10s'\n"))
	if err == nil {
		t.Fatal("expected legacy duration string to be rejected")
	}
}

func TestValidateDefinition(t *testing.T) {
	d := model.Definition{Name: "hello", Command: "true"}
	if err := ValidateDefinition(&d); err != nil {
		t.Fatal(err)
	}
	if d.Kind != model.KindJob || d.Shell != "/bin/sh" || d.Timezone != "UTC" {
		t.Fatalf("defaults not applied: %#v", d)
	}
	bad := d
	bad.Command = ""
	bad.Argv = nil
	if err := ValidateDefinition(&bad); err == nil || !strings.Contains(err.Error(), "exactly one") {
		t.Fatalf("unexpected validation result: %v", err)
	}
}

func TestValidateDefinitionKind(t *testing.T) {
	tests := []struct {
		name    string
		kind    string
		wantErr bool
	}{
		{"empty defaults to job", "", false},
		{"job", model.KindJob, false},
		{"worker", model.KindWorker, false},
		{"bogus", "bogus", true},
		{"uppercase JOB", "JOB", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := model.Definition{Name: "example", Kind: tt.kind, Command: "true"}
			err := ValidateDefinition(&d)
			if (err != nil) != tt.wantErr {
				t.Fatalf("ValidateDefinition(kind=%q) err = %v, wantErr %v", tt.kind, err, tt.wantErr)
			}
			if tt.wantErr && !strings.Contains(err.Error(), ".kind") {
				t.Fatalf("error should identify kind: %v", err)
			}
		})
	}
}

func TestValidateRunAsGroupAndUser(t *testing.T) {
	cur, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	grp, err := user.LookupGroupId(cur.Gid)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		value   string
		euid    int
		wantErr bool
	}{
		{"empty non-root", "", 1000, false},
		{"non-empty non-root rejected", cur.Username, 1000, true},
		{"valid username", cur.Username, 0, false},
		{"valid uid", cur.Uid, 0, false},
		{"valid user and group name", cur.Username + ":" + grp.Name, 0, false},
		{"valid user and gid", cur.Username + ":" + cur.Gid, 0, false},
		{"valid uid and gid", cur.Uid + ":" + cur.Gid, 0, false},
		{"empty group after colon", cur.Username + ":", 0, true},
		{"empty user before colon", ":" + grp.Name, 0, true},
		{"only colon", ":", 0, true},
		{"unknown user", "definitely-not-a-user-xyz", 0, true},
		{"unknown group", cur.Username + ":definitely-not-a-group-xyz", 0, true},
		{"unknown numeric group", cur.Username + ":99999999", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRunAsForEUID(tt.value, tt.euid)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateRunAsForEUID(%q, %d) err = %v, wantErr %v", tt.value, tt.euid, err, tt.wantErr)
			}
		})
	}
}

func TestValidateServerBindPort(t *testing.T) {
	path := filepath.Join(t.TempDir(), "minicrond.toml")
	tests := []struct {
		name    string
		bind    string
		wantErr bool
	}{
		{"default port", "127.0.0.1:7423", false},
		{"min port", "127.0.0.1:1", false},
		{"max port", "127.0.0.1:65535", false},
		{"localhost", "localhost:8080", false},
		{"ipv6 loopback", "[::1]:7423", false},
		{"zero port", "127.0.0.1:0", true},
		{"negative port", "127.0.0.1:-1", true},
		{"port above 65535", "127.0.0.1:65536", true},
		{"port 99999", "127.0.0.1:99999", true},
		{"non-numeric port", "127.0.0.1:abc", true},
		{"empty port", "127.0.0.1:", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mustWrite(t, path, "[server]\nbind="+`"`+tt.bind+`"`+"\n")
			_, err := Load(path)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load(bind=%q) err = %v, wantErr %v", tt.bind, err, tt.wantErr)
			}
			if tt.wantErr && !strings.Contains(err.Error(), "server.bind") {
				t.Fatalf("error should identify server.bind: %v", err)
			}
		})
	}
}

func TestValidateDefinitionArgv0AndEnvKeys(t *testing.T) {
	t.Run("argv0", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			argv    []string
			wantErr bool
		}{
			{"valid executable with empty arg", []string{"/bin/echo", ""}, false},
			{"empty argv0 only", []string{""}, true},
			{"empty argv0 with args", []string{"", "arg"}, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := model.Definition{Name: "exec", Argv: tc.argv}
				err := ValidateDefinition(&d)
				if (err != nil) != tc.wantErr {
					t.Fatalf("ValidateDefinition(argv=%q) err = %v, wantErr %v", tc.argv, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("env keys", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			key     string
			wantErr bool
		}{
			{"valid key", "MY_VAR", false},
			{"empty key", "", true},
			{"equals in key", "BAD=KEY", true},
			{"nul in key", "BAD\x00KEY", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d := model.Definition{Name: "envjob", Command: "true", Env: map[string]string{tc.key: "v"}}
				err := ValidateDefinition(&d)
				if (err != nil) != tc.wantErr {
					t.Fatalf("ValidateDefinition(env key=%q) err = %v, wantErr %v", tc.key, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("secret_env keys", func(t *testing.T) {
		for _, badKey := range []string{"", "BAD=KEY", "BAD\x00KEY"} {
			d := model.Definition{Name: "secjob", Command: "true", SecretEnv: map[string]string{badKey: "env:OK"}}
			if err := ValidateDefinition(&d); err == nil {
				t.Fatalf("accepted invalid secret_env key %q", badKey)
			}
		}
	})
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
