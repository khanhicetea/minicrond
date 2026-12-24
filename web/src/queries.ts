import { queryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { api } from './api';
import type { Definition, WorkerState } from './types';
import { isActiveRun } from './types';

/**
 * Shared limit for the global recent-runs list.
 *
 * Jobs, Settings, and global search share the same "latest N runs" feed;
 * fetching it through one identical query (same key, same limit) lets
 * react-query reuse a single request/cache entry across those pages instead
 * of pulling overlapping ?limit=… payloads per page.
 */
export const RECENT_RUNS_LIMIT = 200;

export const keys = {
  daemon: ['daemon'] as const,
  jobs: ['jobs'] as const,
  alertChannels: ['alert-channels'] as const,
  job: (name: string) => ['job', name] as const,
  runs: (job: string, limit: number) => ['runs', job, limit] as const,
  runMetrics: (range: string, buckets: number) => ['run-metrics', range, buckets] as const,
  run: (id: string) => ['run', id] as const,
  runAlerts: (id: string) => ['run-alerts', id] as const,
  workerStates: ['worker-states'] as const,
};

export const daemonQuery = () =>
  queryOptions({ queryKey: keys.daemon, queryFn: ({ signal }) => api.daemon(signal), staleTime: 15_000, refetchInterval: 30_000 });

export const jobsQuery = () =>
  queryOptions({ queryKey: keys.jobs, queryFn: ({ signal }) => api.listJobs(signal), select: data => data.items });

export const alertChannelsQuery = () =>
  queryOptions({ queryKey: keys.alertChannels, queryFn: api.listAlertChannels, select: data => data.items });

export const jobQuery = (name: string) => queryOptions({ queryKey: keys.job(name), queryFn: () => api.getJob(name) });

export const runMetricsQuery = (range = '1h', buckets = 48) =>
  queryOptions({
    queryKey: keys.runMetrics(range, buckets),
    queryFn: ({ signal }) => api.runMetrics(range, buckets, signal),
    refetchInterval: range === '15m' || range === '1h' ? 10_000 : range === '24h' ? 30_000 : 60_000,
  });

export const runsQuery = (job = '', limit = 50) =>
  queryOptions({
    queryKey: keys.runs(job, limit),
    queryFn: ({ signal }) => api.listRuns(job, limit, signal),
    select: data => data.items,
    refetchInterval: query => (query.state.data?.items?.some(isActiveRun) ? 4_000 : false),
  });

/** Poll the run detail only while it can still change. */
export const runQuery = (id: string) =>
  queryOptions({
    queryKey: keys.run(id),
    queryFn: () => api.getRun(id),
    refetchInterval: query => (query.state.data && isActiveRun(query.state.data) ? 3_000 : false),
  });

export const runAlertsQuery = (id: string, active = false) =>
  queryOptions({
    queryKey: keys.runAlerts(id),
    queryFn: () => api.runAlerts(id),
    select: data => data.items,
    refetchInterval: query => {
      if (active) return 5_000;
      return query.state.data?.items?.some(item => item.status === 'queued' || item.status === 'sending') ? 5_000 : false;
    },
  });

/**
 * Fetch worker runtime state (active/held/failures) in a single request.
 * Used by the jobs list and metrics pages.
 */
export function useWorkerStates(names: string[]): Record<string, WorkerState | undefined> {
  const query = useQuery({
    queryKey: keys.workerStates,
    queryFn: ({ signal }) => api.workerStates(signal),
    enabled: names.length > 0,
    staleTime: 10_000,
    refetchInterval: 15_000,
  });
  const states: Record<string, WorkerState | undefined> = {};
  for (const name of names) states[name] = query.data?.items[name];
  return states;
}

function invalidateRuns(client: ReturnType<typeof useQueryClient>) {
  void client.invalidateQueries({ queryKey: ['runs'] });
  void client.invalidateQueries({ queryKey: ['run-pages'] });
  void client.invalidateQueries({ queryKey: ['run'] });
  void client.invalidateQueries({ queryKey: ['active-runs'] });
  void client.invalidateQueries({ queryKey: ['run-metrics'] });
}

export const useReloadDaemon = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: api.reload,
    onSuccess: () => void client.invalidateQueries(),
  });
};

export const useTriggerJob = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => api.triggerJob(name),
    onSuccess: () => invalidateRuns(client),
  });
};

export const useSetJobEnabled = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ name, enabled }: { name: string; enabled: boolean }) => api.setJobEnabled(name, enabled),
    onSuccess: (_data, variables) => {
      void client.invalidateQueries({ queryKey: ['jobs'] });
      void client.invalidateQueries({ queryKey: keys.job(variables.name) });
      void client.invalidateQueries({ queryKey: keys.workerStates });
    },
  });
};

export const useSaveJob = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ name, definition, revision }: { name?: string; definition: Definition; revision?: number }) =>
      name ? api.updateJob(name, definition, revision) : api.createJob(definition),
    onSuccess: saved => {
      void client.invalidateQueries({ queryKey: ['jobs'] });
      void client.invalidateQueries({ queryKey: keys.job(saved.name) });
      void client.invalidateQueries({ queryKey: keys.workerStates });
    },
  });
};

export const useDeleteJob = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => api.deleteJob(name),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: ['jobs'] });
      void client.invalidateQueries({ queryKey: keys.workerStates });
      invalidateRuns(client);
    },
  });
};

export const useWorkerAction = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ name, action }: { name: string; action: 'start' | 'stop' | 'restart' }) =>
      api.workerAction(name, action),
    onSuccess: (_data, variables) => {
      void client.invalidateQueries({ queryKey: keys.job(variables.name) });
      void client.invalidateQueries({ queryKey: keys.workerStates });
      invalidateRuns(client);
    },
  });
};

export const useStopRun = () => {
  const client = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.stopRun(id),
    onSuccess: () => invalidateRuns(client),
  });
};
