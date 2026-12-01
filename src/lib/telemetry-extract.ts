import type { Context } from "hono"

import type { Model } from "~/services/copilot/get-models"

import { getModelPricing } from "./config"
import { requestContext } from "./request-context"
import { state } from "./state"

export type RequestInitiator = "user" | "agent" | "unknown"

export type UpstreamApiKind =
  | "chat_completions"
  | "responses"
  | "messages"
  | "embeddings"
  | "provider_messages"

export interface UsageSnapshot {
  input_tokens: number
  output_tokens: number
  cached_input_tokens: number
  cache_creation_tokens: number
  reasoning_tokens: number
  total_tokens: number
  usage_reported: boolean
  copilot_nano_aiu: number | null
}

export interface TelemetryRecord {
  timestamp: string
  date: string
  month: string
  trace_id: string
  endpoint: string
  upstream_api: UpstreamApiKind
  model: string
  stream: boolean
  initiator: RequestInitiator
  run_id: string | null
  client_host: string | null
  status_code: number
  ok: boolean
  error_type: string | null
  error_message: string | null
  duration_ms: number
  ttft_ms: number | null
  input_tokens: number
  output_tokens: number
  cached_input_tokens: number
  cache_creation_tokens: number
  reasoning_tokens: number
  total_tokens: number
  usage_reported: boolean
  copilot_nano_aiu: number | null
  billing_multiplier: number | null
  billing_discount_percent: number
  premium_requests: number
  cost_usd: number | null
}

export interface LatencyStats {
  count: number
  min_ms: number | null
  avg_ms: number | null
  p50_ms: number | null
  p95_ms: number | null
  max_ms: number | null
}

export interface AggregateBucket {
  requests: number
  ok_requests: number
  error_requests: number
  rate_limited_429: number
  server_errors_5xx: number
  client_errors_4xx: number
  user_initiated_requests: number
  agent_initiated_requests: number
  input_tokens: number
  output_tokens: number
  cached_input_tokens: number
  cache_creation_tokens: number
  reasoning_tokens: number
  total_tokens: number
  usage_reported_requests: number
  copilot_nano_aiu: number
  copilot_aiu: number
  premium_requests: number
  cost_usd: number | null
  priced_requests: number
  latency_ms: LatencyStats
  ttft_ms: LatencyStats
}

export interface ModelAggregateBucket extends AggregateBucket {
  model: string
  billing_multiplier: number | null
  billing_discount_percent: number
}

export interface PeriodBucket {
  period: string
  summary: AggregateBucket
  by_model: Array<ModelAggregateBucket>
}

export interface ModelDetailBucket extends ModelAggregateBucket {
  by_day: Array<{
    date: string
    summary: AggregateBucket
  }>
}

export interface TelemetryQueryFilter {
  from?: string
  to?: string
  date?: string
  month?: string
  model?: string
  endpoint?: string
  runId?: string
  clientHost?: string
  initiator?: RequestInitiator
  status?: number
  errorsOnly?: boolean
}

export interface WindowTrafficSummary {
  window_seconds: number
  requests: number
  ok_requests: number
  error_requests: number
  rate_limited_429: number
  server_errors_5xx: number
  input_tokens: number
  output_tokens: number
  total_tokens: number
  avg_duration_ms: number | null
  p95_duration_ms: number | null
}

export interface HealthReport {
  status: "ok" | "degraded" | "unhealthy"
  timestamp: string
  started_at: string
  uptime_seconds: number
  auth: {
    github_token_present: boolean
    copilot_token_present: boolean
    account_type: string
    last_token_refresh_at: string | null
    next_token_refresh_at: string | null
    token_refresh_success_count: number
    token_refresh_failure_count: number
    last_token_refresh_error: string | null
  }
  models: {
    loaded_count: number
    last_refreshed_at: string | null
  }
  traffic: {
    in_flight_requests: number
    total_requests: number
    ok_requests: number
    error_requests: number
    status_counts: {
      "2xx": number
      "4xx": number
      "429": number
      "5xx": number
    }
    last_request_at: string | null
    last_error_at: string | null
    last_error_status: number | null
    last_error_message: string | null
    recent_5m: WindowTrafficSummary
    recent_1h: WindowTrafficSummary
  }
}

const MAX_ERROR_MESSAGE_LENGTH = 512

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null

const toFiniteNumber = (value: unknown): number | null =>
  typeof value === "number" && Number.isFinite(value) ? value : null

const getNum = (obj: Record<string, unknown> | null, key: string): number =>
  toFiniteNumber(obj?.[key]) ?? 0

const getSubObject = (
  obj: Record<string, unknown>,
  key: string,
): Record<string, unknown> | null => {
  const value = obj[key]
  return isObject(value) ? value : null
}

export const round6 = (value: number): number =>
  Math.round(value * 1_000_000) / 1_000_000

export const truncateError = (
  message: string | null | undefined,
): string | null => {
  if (!message) return null
  const trimmed = message.trim()
  if (!trimmed) return null
  return trimmed.length > MAX_ERROR_MESSAGE_LENGTH ?
      `${trimmed.slice(0, MAX_ERROR_MESSAGE_LENGTH)}...`
    : trimmed
}

export function extractCopilotNanoAiu(payload: unknown): number | null {
  if (!isObject(payload)) return null
  const copilotUsage = getSubObject(payload, "copilot_usage")
  return copilotUsage ? toFiniteNumber(copilotUsage.total_nano_aiu) : null
}

export function extractChatCompletionUsage(
  payload: unknown,
): Partial<UsageSnapshot> | null {
  if (!isObject(payload)) return null
  const nanoAiu = extractCopilotNanoAiu(payload)
  const usage = getSubObject(payload, "usage")
  if (!usage) {
    return nanoAiu !== null ? { copilot_nano_aiu: nanoAiu } : null
  }

  const promptTokens = getNum(usage, "prompt_tokens")
  const completionTokens = getNum(usage, "completion_tokens")
  const totalTokens =
    toFiniteNumber(usage.total_tokens) ?? promptTokens + completionTokens
  const promptDetails = getSubObject(usage, "prompt_tokens_details")
  const completionDetails = getSubObject(usage, "completion_tokens_details")
  const cachedTokens = getNum(promptDetails, "cached_tokens")
  const cacheCreationTokens = getNum(promptDetails, "cache_write_tokens")
  const reasoningTokens =
    toFiniteNumber(usage.reasoning_tokens)
    ?? getNum(completionDetails, "reasoning_tokens")

  const usageReported =
    promptTokens
      + completionTokens
      + totalTokens
      + cachedTokens
      + reasoningTokens
      > 0 || nanoAiu !== null

  return {
    input_tokens: promptTokens,
    output_tokens: completionTokens,
    cached_input_tokens: cachedTokens,
    cache_creation_tokens: cacheCreationTokens,
    reasoning_tokens: reasoningTokens,
    total_tokens: totalTokens,
    usage_reported: usageReported,
    ...(nanoAiu !== null ? { copilot_nano_aiu: nanoAiu } : {}),
  }
}

export function extractResponsesUsage(
  payload: unknown,
): Partial<UsageSnapshot> | null {
  if (!isObject(payload)) return null
  const responseObj = getSubObject(payload, "response") ?? payload
  const nanoAiu =
    extractCopilotNanoAiu(payload) ?? extractCopilotNanoAiu(responseObj)
  const usage = getSubObject(responseObj, "usage")

  if (!usage) {
    return nanoAiu !== null ? { copilot_nano_aiu: nanoAiu } : null
  }

  const inputTokens = getNum(usage, "input_tokens")
  const outputTokens = getNum(usage, "output_tokens")
  const totalTokens =
    toFiniteNumber(usage.total_tokens) ?? inputTokens + outputTokens
  const inputDetails = getSubObject(usage, "input_tokens_details")
  const outputDetails = getSubObject(usage, "output_tokens_details")

  return {
    input_tokens: inputTokens,
    output_tokens: outputTokens,
    cached_input_tokens: getNum(inputDetails, "cached_tokens"),
    cache_creation_tokens: getNum(inputDetails, "cache_write_tokens"),
    reasoning_tokens: getNum(outputDetails, "reasoning_tokens"),
    total_tokens: totalTokens,
    usage_reported: true,
    ...(nanoAiu !== null ? { copilot_nano_aiu: nanoAiu } : {}),
  }
}

export function extractAnthropicUsage(
  payload: unknown,
): Partial<UsageSnapshot> | null {
  if (!isObject(payload)) return null
  const nanoAiu = extractCopilotNanoAiu(payload)
  const messageObj = getSubObject(payload, "message")
  const usageObj =
    getSubObject(payload, "usage")
    ?? (messageObj ? getSubObject(messageObj, "usage") : null)

  if (!usageObj) {
    return nanoAiu !== null ? { copilot_nano_aiu: nanoAiu } : null
  }

  const rawUncachedInput = toFiniteNumber(usageObj.input_tokens)
  const outputTokens = toFiniteNumber(usageObj.output_tokens)
  const cacheReadTokens = toFiniteNumber(usageObj.cache_read_input_tokens)
  const cacheCreationTokens = toFiniteNumber(
    usageObj.cache_creation_input_tokens,
  )

  const partial: Partial<UsageSnapshot> = { usage_reported: true }
  // Normalize Anthropic input_tokens (excludes cache_read_input_tokens) to
  // match OpenAI/Responses where input_tokens includes cached reads.
  if (rawUncachedInput !== null || cacheReadTokens !== null) {
    partial.input_tokens = (rawUncachedInput ?? 0) + (cacheReadTokens ?? 0)
  }
  if (outputTokens !== null) partial.output_tokens = outputTokens
  if (cacheReadTokens !== null) partial.cached_input_tokens = cacheReadTokens
  if (cacheCreationTokens !== null) {
    partial.cache_creation_tokens = cacheCreationTokens
  }
  if (nanoAiu !== null) partial.copilot_nano_aiu = nanoAiu

  return partial
}

export function extractEmbeddingUsage(
  payload: unknown,
): Partial<UsageSnapshot> | null {
  if (!isObject(payload)) return null
  const usage = getSubObject(payload, "usage")
  if (!usage) return null
  const promptTokens = getNum(usage, "prompt_tokens")
  const totalTokens = toFiniteNumber(usage.total_tokens) ?? promptTokens
  return {
    input_tokens: promptTokens,
    output_tokens: 0,
    cached_input_tokens: 0,
    cache_creation_tokens: 0,
    reasoning_tokens: 0,
    total_tokens: totalTokens,
    usage_reported: true,
  }
}

export function mergeUsageInto(
  target: UsageSnapshot,
  snapshot: Partial<UsageSnapshot> | null | undefined,
): void {
  if (!snapshot) return
  const numericFields = [
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_creation_tokens",
    "reasoning_tokens",
    "total_tokens",
  ] as const

  for (const field of numericFields) {
    const nextVal = snapshot[field]
    if (nextVal !== undefined && nextVal > 0) {
      target[field] = nextVal
    }
  }
  if (snapshot.usage_reported) {
    target.usage_reported = true
  }
  if (
    snapshot.copilot_nano_aiu !== undefined
    && snapshot.copilot_nano_aiu !== null
    && (target.copilot_nano_aiu === null || snapshot.copilot_nano_aiu > 0)
  ) {
    target.copilot_nano_aiu = snapshot.copilot_nano_aiu
  }
}

export function resolveModelBilling(modelId: string): {
  isPremium: boolean
  multiplier: number | null
  discountPercent: number
} {
  const model: Model | undefined = state.models?.data.find(
    (entry) => entry.id === modelId,
  )
  const billing = model?.billing
  if (!billing) {
    return { isPremium: false, multiplier: null, discountPercent: 0 }
  }
  const discountPercent = billing.promo?.discount_percent ?? 0
  return {
    isPremium: Boolean(billing.is_premium),
    multiplier: toFiniteNumber(billing.multiplier),
    discountPercent:
      Number.isFinite(discountPercent) && discountPercent >= 0 ?
        discountPercent
      : 0,
  }
}

export function computePremiumRequests(
  modelId: string,
  initiator: RequestInitiator,
  ok: boolean,
): {
  multiplier: number | null
  discountPercent: number
  premiumRequests: number
} {
  const billing = resolveModelBilling(modelId)
  if (
    !ok
    || initiator !== "user"
    || !billing.isPremium
    || billing.multiplier === null
  ) {
    return {
      multiplier: billing.multiplier,
      discountPercent: billing.discountPercent,
      premiumRequests: 0,
    }
  }
  const factor = Math.max(0, 1 - billing.discountPercent / 100)
  return {
    multiplier: billing.multiplier,
    discountPercent: billing.discountPercent,
    premiumRequests: round6(billing.multiplier * factor),
  }
}

export function computeCostUsd(
  modelId: string,
  usage: UsageSnapshot,
): number | null {
  if (!usage.usage_reported) return null
  const pricing = getModelPricing(modelId)
  if (!pricing) return null

  const cachedInput = Math.min(usage.cached_input_tokens, usage.input_tokens)
  const uncachedInput = Math.max(0, usage.input_tokens - cachedInput)
  const cachedRate = pricing.cachedInputPer1M ?? pricing.inputPer1M
  const cacheCreationRate = pricing.cacheCreationPer1M ?? pricing.inputPer1M

  const usd =
    (uncachedInput * pricing.inputPer1M
      + cachedInput * cachedRate
      + usage.cache_creation_tokens * cacheCreationRate
      + usage.output_tokens * pricing.outputPer1M)
    / 1_000_000
  return round6(usd)
}

export function extractRequestHeaders(c: Context): {
  traceId: string
  runId: string | null
  clientHost: string | null
} {
  const traceId =
    requestContext.getStore()?.traceId
    ?? c.req.header("x-trace-id")?.trim()
    ?? "unknown"
  const runId = c.req.header("x-run-id")?.trim() || null
  const forwardedFor = c.req.header("x-forwarded-for")?.split(",")[0]?.trim()
  const clientHost =
    c.req.header("x-client-host")?.trim() || forwardedFor || null
  return { traceId, runId, clientHost }
}

export function recordMatchesFilter(
  record: TelemetryRecord,
  filter: TelemetryQueryFilter,
): boolean {
  const stringChecks: Array<[string | undefined, string | null]> = [
    [filter.date, record.date],
    [filter.month, record.month],
    [filter.model, record.model],
    [filter.endpoint, record.endpoint],
    [filter.runId, record.run_id],
    [filter.clientHost, record.client_host],
    [filter.initiator, record.initiator],
  ]
  for (const [expected, actual] of stringChecks) {
    if (expected && actual !== expected) return false
  }
  if (filter.from && record.date < filter.from) return false
  if (filter.to && record.date > filter.to) return false
  if (filter.status !== undefined && record.status_code !== filter.status) {
    return false
  }
  if (filter.errorsOnly && record.ok) return false
  return true
}
