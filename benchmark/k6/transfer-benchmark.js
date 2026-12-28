import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const PROFILE_NAME = __ENV.PROFILE || 'normal';
const MODE = __ENV.MODE || 'kafka';
const TARGET_URL = (__ENV.TARGET_URL || 'http://127.0.0.1:28082').replace(/\/+$/, '');
const MANIFEST_PATH = __ENV.MANIFEST_PATH || './manifest.json';
const SUMMARY_OUT = __ENV.SUMMARY_OUT || './k6-summary.json';

const profile = JSON.parse(open(`./profiles/${PROFILE_NAME}.json`));
const metadata = new SharedArray('metadata', () => [JSON.parse(open(MANIFEST_PATH)).metadata])[0];
const manifest = new SharedArray('pairs', function () {
  const data = JSON.parse(open(MANIFEST_PATH));
  if (!Array.isArray(data.pairs) || data.pairs.length === 0) {
    throw new Error(`Manifest ${MANIFEST_PATH} has no pairs`);
  }
  return data.pairs;
});

export function setup() {
  if (!/^http:\/\/(127\.0\.0\.1|localhost|host\.docker\.internal):\d+$/.test(TARGET_URL)) {
    throw new Error('Only a local benchmark target is supported');
  }
  const marker = http.get(`${TARGET_URL}/internal/benchmark/info`, { redirects: 0, timeout: '5s' }).json();
  if (!metadata.benchmarkId || metadata.benchmarkId !== marker.benchmarkId ||
      marker.service !== 'transaction-service' || marker.isolated !== true ||
      marker.transferMode !== MODE || metadata.mode !== MODE) {
    throw new Error('Manifest and service must target the same isolated benchmark and mode');
  }
}

function buildScenario() {
  if (profile.executor === 'ramping-arrival-rate') {
    return {
      executor: 'ramping-arrival-rate',
      startRate: Number(__ENV.START_RATE || profile.startRate || 5),
      timeUnit: profile.timeUnit || '1s',
      stages: profile.stages,
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || profile.preAllocatedVUs),
      maxVUs: Number(__ENV.MAX_VUS || profile.maxVUs),
      gracefulStop: '30s',
    };
  }
  return {
    executor: 'constant-arrival-rate',
    rate: Number(__ENV.RATE || profile.rate),
    timeUnit: profile.timeUnit || '1s',
    duration: __ENV.DURATION || profile.duration,
    preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || profile.preAllocatedVUs),
    maxVUs: Number(__ENV.MAX_VUS || profile.maxVUs),
    gracefulStop: '30s',
  };
}

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    transfers: buildScenario(),
  },
  thresholds: {
    manifest_exhausted: ['count==0'],
    dropped_iterations: ['count==0'],
    transfer_failed_other: ['count==0'],
    transfer_failed_503: ['count==0'],
    transfer_failed_rate_limited: ['count==0'],
  },
};

const acceptDuration = new Trend('transfer_accept_duration', true);
const acceptedProcessing = new Counter('transfer_accepted_processing');
const acceptedCompleted = new Counter('transfer_accepted_completed');
const acceptedPendingVerification = new Counter('transfer_accepted_pending_verification');
const submitted = new Counter('transfer_attempted');
const accepted = new Counter('transfer_accepted');
const failedUnavailable = new Counter('transfer_failed_503');
const failedRateLimited = new Counter('transfer_failed_rate_limited');
const failedOther = new Counter('transfer_failed_other');
const manifestExhausted = new Counter('manifest_exhausted');

export default function () {
  const idx = exec.scenario.iterationInTest;
  if (idx >= manifest.length) {
    manifestExhausted.add(1);
    return;
  }

  const pair = manifest[idx];
  const payload = JSON.stringify({
    senderAccountNumber: pair.sender,
    receiverAccountNumber: pair.receiver,
    amount: Number(pair.amount),
    description: `bench-${MODE}-${PROFILE_NAME}-${pair.pair_index}`,
  });

  submitted.add(1);
  const res = http.post(`${TARGET_URL}/api/v1/transactions/transfer`, payload, {
    redirects: 0,
    headers: { 'Content-Type': 'application/json' },
    timeout: __ENV.REQUEST_TIMEOUT || '15s',
    tags: { mode: MODE, profile: PROFILE_NAME },
  });

  if (res.status === 429) {
    failedRateLimited.add(1);
    return;
  }
  if (res.status === 503) {
    failedUnavailable.add(1);
    return;
  }
  if (res.status !== 201 && res.status !== 200) {
    failedOther.add(1);
    return;
  }

  let body = null;
  try {
    body = JSON.parse(res.body);
  } catch (_) {
    failedOther.add(1);
    return;
  }

  const expected = MODE === 'kafka' ? 'PROCESSING' : pair.expect_otp ? 'PENDING_VERIFICATION' : 'COMPLETED';
  if (!body || !body.id || body.status !== expected) {
    failedOther.add(1);
    return;
  }
  acceptDuration.add(res.timings.duration);
  accepted.add(1);
  if (body.status === 'PROCESSING') {
    acceptedProcessing.add(1);
  } else if (body.status === 'COMPLETED') {
    acceptedCompleted.add(1);
  } else if (body.status === 'PENDING_VERIFICATION') {
    acceptedPendingVerification.add(1);
  }
}

export function handleSummary(data) {
  const m = data.metrics || {};
  const countOf = (name) => (m[name] && m[name].values ? m[name].values.count || 0 : 0);
  const trendOf = (name) => {
    if (!m[name] || !m[name].values) return null;
    const v = m[name].values;
    return {
      min: v.min ?? null,
      avg: v.avg ?? null,
      p50: v.med ?? null,
      p90: v['p(90)'] ?? null,
      p95: v['p(95)'] ?? null,
      p99: v['p(99)'] ?? null,
      max: v.max ?? null,
    };
  };

  const summary = {
    mode: MODE,
    tag: metadata.tag,
    profile: PROFILE_NAME,
    target_url: TARGET_URL,
    manifest_pairs: manifest.length,
    iterations_started: countOf('transfer_attempted'),
    iterations_finished: countOf('iterations'),
    dropped_iterations: countOf('dropped_iterations'),
    manifest_exhausted: countOf('manifest_exhausted'),
    accept_latency_ms: trendOf('transfer_accept_duration'),
    outcomes: {
      accepted_processing: countOf('transfer_accepted_processing'),
      accepted_completed: countOf('transfer_accepted_completed'),
      accepted_pending_verification: countOf('transfer_accepted_pending_verification'),
      failed_503: countOf('transfer_failed_503'),
      failed_rate_limited_429: countOf('transfer_failed_rate_limited'),
      failed_other: countOf('transfer_failed_other'),
    },
    http_reqs: countOf('transfer_attempted'),
    http_req_rate: m.transfer_attempted ? m.transfer_attempted.values.rate : null,
    accepted_per_s: m.transfer_accepted ? m.transfer_accepted.values.rate : 0,
    http_req_failed_rate: countOf('transfer_attempted') ?
      1 - countOf('transfer_accepted') / countOf('transfer_attempted') : null,
    raw_k6_metrics: m,
  };

  const out = {
    stdout: JSON.stringify(
      {
        mode: summary.mode,
        profile: summary.profile,
        iterations_started: summary.iterations_started,
        dropped_iterations: summary.dropped_iterations,
        manifest_exhausted: summary.manifest_exhausted,
        outcomes: summary.outcomes,
        accept_latency_ms: summary.accept_latency_ms,
        http_req_rate: summary.http_req_rate,
      },
      null,
      2
    ) + '\n',
  };
  out[SUMMARY_OUT] = JSON.stringify(summary, null, 2);
  return out;
}
