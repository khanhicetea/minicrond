import assert from 'node:assert/strict';
import { test } from 'node:test';
import { definitionToToml } from '../src/lib/toml.ts';

test('definitionToToml emits env_file before env and secret_env sub-tables', () => {
  const { text, lineOf } = definitionToToml({
    name: 'backup',
    kind: 'job',
    command: 'echo ok',
    schedule: '0 2 * * *',
    env_file: '/etc/minicrond/backup.env',
    env: { APP_ENV: 'prod' },
    secret_env: { DB_PASS: 'file:/run/secrets/db' },
  });

  const envFileIdx = text.indexOf("env_file = '/etc/minicrond/backup.env'");
  const envTableIdx = text.indexOf('[job.env]');
  const secretTableIdx = text.indexOf('[job.secret_env]');
  assert.ok(envFileIdx > 0, `expected env_file in:\n${text}`);
  assert.ok(envTableIdx > envFileIdx, `expected env_file before [job.env] in:\n${text}`);
  assert.ok(secretTableIdx > envFileIdx, `expected env_file before [job.secret_env] in:\n${text}`);
  assert.ok(lineOf.env_file < lineOf.env);
  assert.ok(lineOf.env_file < lineOf.secret_env);
});

test('definitionToToml emits enabled = false only when disabled', () => {
  const disabled = definitionToToml({
    name: 'paused-worker',
    kind: 'worker',
    command: 'sleep 60',
    enabled: false,
    env_file: '/etc/minicrond/worker.env',
    env: { MODE: 'worker' },
  });
  assert.match(disabled.text, /^\[\[worker\]\]\nname = 'paused-worker'\nenabled = false\n/);
  assert.equal(disabled.lineOf.enabled, 3);
  assert.ok(disabled.text.indexOf('env_file =') < disabled.text.indexOf('[worker.env]'));

  const enabled = definitionToToml({
    name: 'active-job',
    kind: 'job',
    command: 'true',
    schedule: '@hourly',
    enabled: true,
  });
  assert.doesNotMatch(enabled.text, /\benabled\s*=/);

  const defaultEnabled = definitionToToml({
    name: 'default-job',
    kind: 'job',
    command: 'true',
    schedule: '@hourly',
  });
  assert.doesNotMatch(defaultEnabled.text, /\benabled\s*=/);
});
