import consola from "consola"
import fs from "node:fs"
import path from "node:path"

import { HTTPError } from "./error"
import { PATHS } from "./paths"
import { requestContext } from "./request-context"
import { state } from "./state"
import {
  computeCostUsd,
  computePremiumRequests,
  mergeUsageInto,
  recordMatchesFilter,
  resolveModelBilling,
  round6,
  truncateError,
  type AggregateBucket,
  type HealthReport,
  type LatencyStats,
  type ModelAggregateBucket,
  type ModelDetailBucket,
  type PeriodBucket,
  type RequestInitiator,
  type TelemetryQueryFilter,
  type TelemetryRecord,
  type UpstreamApiKind,
  type UsageSnapshot,
  type WindowTrafficSummary,
} from "./telemetry-extract"

export {
  type AggregateBucket,
  computeCostUsd,
  computePremiumRequests,
  extractAnthropicUsage,
  extractChatCompletionUsage,
  extractCopilotNanoAiu,
  extractEmbeddingUsage,
  extractRequestHeaders,
  extractResponsesUsage,
  type HealthReport,
  type LatencyStats,
  type ModelAggregateBucket,
  type ModelDetailBucket,
  type PeriodBucket,
  type RequestInitiator,
  resolveModelBilling,
  type TelemetryQueryFilter,
  type TelemetryRecord,
  type UpstreamApiKind,
  type UsageSnapshot,
  type WindowTrafficSummary,
} from "./telemetry-extract"

export interface BeginRequestInput {
  endpoint: string
  upstreamApi: UpstreamApiKind
  model: string
  stream: boolean
  initiator?: RequestInitiator
  traceId?: string
  runId?: string | null
  clientHost?: string | null
}

export interface FinishRequestInput {
  statusCode: number
  errorType?: string | null
  errorMessage?: string | null
}

export interface RequestTelemetryHandle {
  setModel: (model: string) => void
  setInitiator: (initiator: RequestInitiator) => void
  setUpstreamApi: (api: UpstreamApiKind) => void
  setStream: (stream: boolean) => void
  markFirstToken: () => void
  mergeUsage: (snapshot: Partial<UsageSnapshot> | null | undefined) => void
  finish: (input: FinishRequestInput) => TelemetryRecord
  finishWithError: (error: unknown, fallbackStatus?: number) => TelemetryRecord
}

export function computeLatencyStats(values: Array<number>): LatencyStats {
  if (values.length === 0) {
    return {
      count: 0,
      min_ms: null,
      avg_ms: null,
      p50_ms: null,
      p95_ms: null,
      max_ms: null,
    }
  }
  const sorted = [...values].sort((a, b) => a - b)
  const sum = sorted.reduce((acc, v) => acc + v, 0)
  const percentile = (p: number): number => {
    const idx = Math.min(
      sorted.length - 1,
      Math.max(0, Math.ceil((p / 100) * sorted.length) - 1),
    )
    return Math.round(sorted[idx])
  }
  return {
    count: sorted.length,
    min_ms: Math.round(sorted[0]),
    avg_ms: Math.round(sum / sorted.length),
    p50_ms: percentile(50),
    p95_ms: percentile(95),
    max_ms: Math.round(sorted.at(-1) ?? 0),
  }
}

export function aggregateRecords(
  records: Array<TelemetryRecord>,
): AggregateBucket {
  let okRequests = 0
  let errorRequests = 0
  let rateLimited429 = 0
  let serverErrors5xx = 0
  let clientErrors4xx = 0
  let userInitiated = 0
  let agentInitiated = 0
  let inputTokens = 0
  let outputTokens = 0
  let cachedInputTokens = 0
  let cacheCreationTokens = 0
  let reasoningTokens = 0
  let totalTokens = 0
  let usageReportedRequests = 0
  let copilotNanoAiu = 0
  let premiumRequests = 0
  let costUsdSum = 0
  let pricedRequests = 0

  const durations: Array<number> = []
  const ttfts: Array<number> = []

  for (const record of records) {
    if (record.ok) okRequests += 1
    else errorRequests += 1

    if (record.status_code === 429) rateLimited429 += 1
    if (record.status_code >= 500) serverErrors5xx += 1
    else if (record.status_code >= 400) clientErrors4xx += 1

    if (record.initiator === "user") userInitiated += 1
    else if (record.initiator === "agent") agentInitiated += 1

    inputTokens += record.input_tokens
    outputTokens += record.output_tokens
    cachedInputTokens += record.cached_input_tokens
    cacheCreationTokens += record.cache_creation_tokens
    reasoningTokens += record.reasoning_tokens
    totalTokens += record.total_tokens
    if (record.usage_reported) usageReportedRequests += 1
    if (record.copilot_nano_aiu !== null) {
      copilotNanoAiu += record.copilot_nano_aiu
    }
    premiumRequests += record.premium_requests
    if (record.cost_usd !== null) {
      costUsdSum += record.cost_usd
      pricedRequests += 1
    }
    durations.push(record.duration_ms)
    if (record.ttft_ms !== null) ttfts.push(record.ttft_ms)
  }

  return {
    requests: records.length,
    ok_requests: okRequests,
    error_requests: errorRequests,
    rate_limited_429: rateLimited429,
    server_errors_5xx: serverErrors5xx,
    client_errors_4xx: clientErrors4xx,
    user_initiated_requests: userInitiated,
    agent_initiated_requests: agentInitiated,
    input_tokens: inputTokens,
    output_tokens: outputTokens,
    cached_input_tokens: cachedInputTokens,
    cache_creation_tokens: cacheCreationTokens,
    reasoning_tokens: reasoningTokens,
    total_tokens: totalTokens,
    usage_reported_requests: usageReportedRequests,
    copilot_nano_aiu: copilotNanoAiu,
    copilot_aiu: round6(copilotNanoAiu / 1_000_000_000),
    premium_requests: round6(premiumRequests),
    cost_usd: pricedRequests > 0 ? round6(costUsdSum) : null,
    priced_requests: pricedRequests,
    latency_ms: computeLatencyStats(durations),
    ttft_ms: computeLatencyStats(ttfts),
  }
}

function groupByKey(
  records: Array<TelemetryRecord>,
  keyFn: (record: TelemetryRecord) => string,
): Map<string, Array<TelemetryRecord>> {
  const groups = new Map<string, Array<TelemetryRecord>>()
  for (const record of records) {
    const key = keyFn(record)
    const bucket = groups.get(key)
    if (bucket) {
      bucket.push(record)
    } else {
      groups.set(key, [record])
    }
  }
  return groups
}

function buildModelBuckets(
  records: Array<TelemetryRecord>,
): Array<ModelAggregateBucket> {
  const grouped = groupByKey(records, (r) => r.model)
  const buckets: Array<ModelAggregateBucket> = []

  for (const [model, modelRecords] of grouped) {
    const agg = aggregateRecords(modelRecords)
    const billing = resolveModelBilling(model)
    const lastRecord = modelRecords.at(-1)
    buckets.push({
      model,
      billing_multiplier:
        billing.multiplier ?? lastRecord?.billing_multiplier ?? null,
      billing_discount_percent:
        billing.multiplier !== null ?
          billing.discountPercent
        : (lastRecord?.billing_discount_percent ?? 0),
      ...agg,
    })
  }

  return buckets.sort(
    (a, b) =>
      b.total_tokens - a.total_tokens
      || b.requests - a.requests
      || a.model.localeCompare(b.model),
  )
}

function buildPeriodBuckets(
  records: Array<TelemetryRecord>,
  keyFn: (record: TelemetryRecord) => string,
  limit?: number,
): Array<PeriodBucket> {
  const grouped = groupByKey(records, keyFn)
  const periods = [...grouped.keys()].sort((a, b) => b.localeCompare(a))
  const selected = limit !== undefined ? periods.slice(0, limit) : periods
  return selected.map((period) => {
    const periodRecords = grouped.get(period) ?? []
    return {
      period,
      summary: aggregateRecords(periodRecords),
      by_model: buildModelBuckets(periodRecords),
    }
  })
}

function buildWindowSummary(
  records: Array<TelemetryRecord>,
  nowMs: number,
  windowSeconds: number,
): WindowTrafficSummary {
  const cutoffMs = nowMs - windowSeconds * 1000
  const windowRecords = records.filter(
    (record) => Date.parse(record.timestamp) >= cutoffMs,
  )
  const agg = aggregateRecords(windowRecords)
  return {
    window_seconds: windowSeconds,
    requests: agg.requests,
    ok_requests: agg.ok_requests,
    error_requests: agg.error_requests,
    rate_limited_429: agg.rate_limited_429,
    server_errors_5xx: agg.server_errors_5xx,
    input_tokens: agg.input_tokens,
    output_tokens: agg.output_tokens,
    total_tokens: agg.total_tokens,
    avg_duration_ms: agg.latency_ms.avg_ms,
    p95_duration_ms: agg.latency_ms.p95_ms,
  }
}

function summarizeTrafficTotals(records: Array<TelemetryRecord>) {
  let count2xx = 0
  let count4xx = 0
  let count429 = 0
  let count5xx = 0
  let okRequests = 0
  let errorRequests = 0
  let lastError: TelemetryRecord | null = null

  for (const record of records) {
    if (record.ok) {
      okRequests += 1
    } else {
      errorRequests += 1
      lastError = record
    }
    if (record.status_code >= 200 && record.status_code < 300) count2xx += 1
    else if (record.status_code === 429) {
      count429 += 1
      count4xx += 1
    } else if (record.status_code >= 400 && record.status_code < 500) {
      count4xx += 1
    } else if (record.status_code >= 500) {
      count5xx += 1
    }
  }

  return {
    okRequests,
    errorRequests,
    lastError,
    statusCounts: {
      "2xx": count2xx,
      "4xx": count4xx,
      "429": count429,
      "5xx": count5xx,
    },
  }
}

function buildFinalRecord(params: {
  input: BeginRequestInput
  model: string
  initiator: RequestInitiator
  upstreamApi: UpstreamApiKind
  stream: boolean
  startMs: number
  ttftMs: number | null
  usage: UsageSnapshot
  result: FinishRequestInput
}): TelemetryRecord {
  const {
    input,
    model,
    initiator,
    upstreamApi,
    stream,
    startMs,
    ttftMs,
    usage,
  } = params
  const { result } = params
  const timestamp = new Date().toISOString()
  const ok = result.statusCode >= 200 && result.statusCode < 300

  if (
    usage.total_tokens === 0
    && (usage.input_tokens > 0 || usage.output_tokens > 0)
  ) {
    usage.total_tokens =
      usage.input_tokens + usage.output_tokens + usage.cache_creation_tokens
  }

  const billing = computePremiumRequests(model, initiator, ok)
  const costUsd = computeCostUsd(model, usage)

  return {
    timestamp,
    date: timestamp.slice(0, 10),
    month: timestamp.slice(0, 7),
    trace_id: input.traceId ?? requestContext.getStore()?.traceId ?? "unknown",
    endpoint: input.endpoint,
    upstream_api: upstreamApi,
    model,
    stream,
    initiator,
    run_id: input.runId ?? null,
    client_host: input.clientHost ?? null,
    status_code: result.statusCode,
    ok,
    error_type: ok ? null : (result.errorType ?? `http_${result.statusCode}`),
    error_message: ok ? null : truncateError(result.errorMessage),
    duration_ms: Math.max(0, Date.now() - startMs),
    ttft_ms: ttftMs,
    input_tokens: usage.input_tokens,
    output_tokens: usage.output_tokens,
    cached_input_tokens: usage.cached_input_tokens,
    cache_creation_tokens: usage.cache_creation_tokens,
    reasoning_tokens: usage.reasoning_tokens,
    total_tokens: usage.total_tokens,
    usage_reported: usage.usage_reported,
    copilot_nano_aiu: usage.copilot_nano_aiu,
    billing_multiplier: billing.multiplier,
    billing_discount_percent: billing.discountPercent,
    premium_requests: billing.premiumRequests,
    cost_usd: costUsd,
  }
}

function determineHealthStatus(params: {
  githubPresent: boolean
  copilotPresent: boolean
  modelsCount: number
  recent5m: WindowTrafficSummary
}): "ok" | "degraded" | "unhealthy" {
  const { githubPresent, copilotPresent, modelsCount, recent5m } = params
  if (!githubPresent || !copilotPresent || modelsCount === 0) {
    return "unhealthy"
  }
  if (
    Boolean(state.lastTokenRefreshError)
    || recent5m.server_errors_5xx > 0
    || recent5m.rate_limited_429 > 0
  ) {
    return "degraded"
  }
  return "ok"
}

function buildAuthHealth() {
  return {
    github_token_present: Boolean(state.githubToken),
    copilot_token_present: Boolean(state.copilotToken),
    account_type: state.accountType,
    last_token_refresh_at: state.lastTokenRefreshAt ?? null,
    next_token_refresh_at: state.nextTokenRefreshAt ?? null,
    token_refresh_success_count: state.tokenRefreshSuccessCount,
    token_refresh_failure_count: state.tokenRefreshFailureCount,
    last_token_refresh_error: state.lastTokenRefreshError ?? null,
  }
}

export class TelemetryStore {
  records: Array<TelemetryRecord>
  inFlightRequests: number
  logPath: string | null

  constructor(logPath: string | null = null) {
    this.records = []
    this.inFlightRequests = 0
    this.logPath = logPath
  }

  configurePersistence(logPath: string | null): void {
    this.logPath = logPath
  }

  reset(logPath: string | null = this.logPath): void {
    this.records = []
    this.inFlightRequests = 0
    this.logPath = logPath
  }

  loadFromDisk(logPath: string = PATHS.TELEMETRY_LOG_PATH): number {
    this.logPath = logPath
    this.records = []

    if (!fs.existsSync(logPath)) {
      return 0
    }

    const raw = fs.readFileSync(logPath, "utf8")
    let skipped = 0

    for (const line of raw.split("\n")) {
      const trimmed = line.trim()
      if (!trimmed) continue
      try {
        const parsed = JSON.parse(trimmed) as TelemetryRecord
        if (
          typeof parsed.timestamp === "string"
          && typeof parsed.model === "string"
        ) {
          this.records.push(parsed)
        } else {
          skipped += 1
        }
      } catch {
        skipped += 1
      }
    }

    if (skipped > 0) {
      consola.warn(
        `Skipped ${skipped} malformed line(s) while loading telemetry log ${logPath}`,
      )
    }

    return this.records.length
  }

  appendRecord(record: TelemetryRecord): void {
    this.records.push(record)
    if (!this.logPath) return

    try {
      fs.mkdirSync(path.dirname(this.logPath), { recursive: true })
      fs.appendFileSync(this.logPath, `${JSON.stringify(record)}\n`, {
        encoding: "utf8",
        mode: 0o600,
      })
    } catch (error) {
      consola.error("Failed to append telemetry record to disk:", error)
    }
  }

  beginRequest(input: BeginRequestInput): RequestTelemetryHandle {
    const startMs = Date.now()
    let model = input.model
    let initiator: RequestInitiator = input.initiator ?? "unknown"
    let upstreamApi: UpstreamApiKind = input.upstreamApi
    let stream = input.stream
    let ttftMs: number | null = null
    let finalRecord: TelemetryRecord | null = null

    const usage: UsageSnapshot = {
      input_tokens: 0,
      output_tokens: 0,
      cached_input_tokens: 0,
      cache_creation_tokens: 0,
      reasoning_tokens: 0,
      total_tokens: 0,
      usage_reported: false,
      copilot_nano_aiu: null,
    }

    this.inFlightRequests += 1

    const finalize = (result: FinishRequestInput): TelemetryRecord => {
      if (finalRecord) return finalRecord
      this.inFlightRequests = Math.max(0, this.inFlightRequests - 1)
      finalRecord = buildFinalRecord({
        input,
        model,
        initiator,
        upstreamApi,
        stream,
        startMs,
        ttftMs,
        usage,
        result,
      })
      this.appendRecord(finalRecord)
      return finalRecord
    }

    return {
      setModel(nextModel: string) {
        if (nextModel) model = nextModel
      },
      setInitiator(nextInitiator: RequestInitiator) {
        initiator = nextInitiator
      },
      setUpstreamApi(nextApi: UpstreamApiKind) {
        upstreamApi = nextApi
      },
      setStream(nextStream: boolean) {
        stream = nextStream
      },
      markFirstToken() {
        if (ttftMs === null) {
          ttftMs = Math.max(0, Date.now() - startMs)
        }
      },
      mergeUsage(snapshot: Partial<UsageSnapshot> | null | undefined) {
        mergeUsageInto(usage, snapshot)
      },
      finish: finalize,
      finishWithError(error: unknown, fallbackStatus = 500): TelemetryRecord {
        if (error instanceof HTTPError) {
          return finalize({
            statusCode: error.response.status,
            errorType: `http_${error.response.status}`,
            errorMessage: error.message,
          })
        }
        return finalize({
          statusCode: fallbackStatus,
          errorType: error instanceof Error ? error.name : "error",
          errorMessage: error instanceof Error ? error.message : String(error),
        })
      },
    }
  }

  filterRecords(filter: TelemetryQueryFilter = {}): Array<TelemetryRecord> {
    return this.records.filter((record) => recordMatchesFilter(record, filter))
  }

  getStats(filter: TelemetryQueryFilter = {}) {
    const matched = this.filterRecords(filter)

    const byEndpoint = [...groupByKey(matched, (r) => r.endpoint).entries()]
      .map(([endpoint, recs]) => ({ endpoint, ...aggregateRecords(recs) }))
      .sort((a, b) => b.requests - a.requests)

    const byRunId = [
      ...groupByKey(matched, (r) => r.run_id ?? "(untagged)").entries(),
    ]
      .map(([runId, recs]) => ({ run_id: runId, ...aggregateRecords(recs) }))
      .sort(
        (a, b) => b.total_tokens - a.total_tokens || b.requests - a.requests,
      )

    const byClientHost = [
      ...groupByKey(matched, (r) => r.client_host ?? "(unknown)").entries(),
    ]
      .map(([clientHost, recs]) => ({
        client_host: clientHost,
        ...aggregateRecords(recs),
      }))
      .sort((a, b) => b.requests - a.requests)

    return {
      filters: filter,
      summary: aggregateRecords(matched),
      by_model: buildModelBuckets(matched),
      by_endpoint: byEndpoint,
      by_run_id: byRunId,
      by_client_host: byClientHost,
      by_day: buildPeriodBuckets(matched, (r) => r.date),
      by_month: buildPeriodBuckets(matched, (r) => r.month),
    }
  }

  getDailyBreakdown(
    filter: TelemetryQueryFilter = {},
    days?: number,
  ): Array<PeriodBucket> {
    return buildPeriodBuckets(this.filterRecords(filter), (r) => r.date, days)
  }

  getMonthlyBreakdown(
    filter: TelemetryQueryFilter = {},
    months?: number,
  ): Array<PeriodBucket> {
    return buildPeriodBuckets(
      this.filterRecords(filter),
      (r) => r.month,
      months,
    )
  }

  getModelBreakdown(
    filter: TelemetryQueryFilter = {},
  ): Array<ModelDetailBucket> {
    const matched = this.filterRecords(filter)
    const groupedByModel = groupByKey(matched, (r) => r.model)

    return buildModelBuckets(matched).map((bucket) => {
      const modelRecords = groupedByModel.get(bucket.model) ?? []
      const byDayMap = groupByKey(modelRecords, (r) => r.date)
      const dates = [...byDayMap.keys()].sort((a, b) => b.localeCompare(a))
      return {
        ...bucket,
        by_day: dates.map((date) => ({
          date,
          summary: aggregateRecords(byDayMap.get(date) ?? []),
        })),
      }
    })
  }

  getRecentRequests(
    filter: TelemetryQueryFilter = {},
    limit = 100,
  ): Array<TelemetryRecord> {
    const matched = this.filterRecords(filter)
    const boundedLimit = Math.max(1, Math.min(limit, 1000))
    return matched.slice(-boundedLimit).reverse()
  }

  getHealth(nowMs: number = Date.now()): HealthReport {
    const startedMs = Date.parse(state.startedAt)
    const uptimeSeconds =
      Number.isFinite(startedMs) ?
        Math.max(0, Math.floor((nowMs - startedMs) / 1000))
      : 0

    const modelsCount = state.models?.data.length ?? 0
    const auth = buildAuthHealth()
    const totals = summarizeTrafficTotals(this.records)
    const recent5m = buildWindowSummary(this.records, nowMs, 300)
    const recent1h = buildWindowSummary(this.records, nowMs, 3600)

    const status = determineHealthStatus({
      githubPresent: auth.github_token_present,
      copilotPresent: auth.copilot_token_present,
      modelsCount,
      recent5m,
    })

    const lastRequest = this.records.at(-1) ?? null

    return {
      status,
      timestamp: new Date(nowMs).toISOString(),
      started_at: state.startedAt,
      uptime_seconds: uptimeSeconds,
      auth,
      models: {
        loaded_count: modelsCount,
        last_refreshed_at: state.modelsLastRefreshedAt ?? null,
      },
      traffic: {
        in_flight_requests: this.inFlightRequests,
        total_requests: this.records.length,
        ok_requests: totals.okRequests,
        error_requests: totals.errorRequests,
        status_counts: totals.statusCounts,
        last_request_at: lastRequest?.timestamp ?? null,
        last_error_at: totals.lastError?.timestamp ?? null,
        last_error_status: totals.lastError?.status_code ?? null,
        last_error_message: totals.lastError?.error_message ?? null,
        recent_5m: recent5m,
        recent_1h: recent1h,
      },
    }
  }
}

export const telemetryStore = new TelemetryStore()
