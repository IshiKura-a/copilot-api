import { afterEach, beforeEach, describe, expect, test } from "bun:test"
import fs from "node:fs"
import os from "node:os"
import path from "node:path"

import { state } from "~/lib/state"
import {
  computePremiumRequests,
  extractAnthropicUsage,
  extractChatCompletionUsage,
  extractEmbeddingUsage,
  extractResponsesUsage,
  TelemetryStore,
  telemetryStore,
  type TelemetryRecord,
} from "~/lib/telemetry"
import { server } from "~/server"

const makeRecord = (overrides: Partial<TelemetryRecord>): TelemetryRecord => ({
  timestamp: "2026-12-01T10:00:00.000Z",
  date: "2026-12-01",
  month: "2026-12",
  trace_id: "trace-1",
  endpoint: "/v1/responses",
  upstream_api: "responses",
  model: "gpt-5.6-sol",
  stream: true,
  initiator: "user",
  run_id: "ptb-gsm8k-run1",
  client_host: "node-1",
  status_code: 200,
  ok: true,
  error_type: null,
  error_message: null,
  duration_ms: 400,
  ttft_ms: 120,
  input_tokens: 1000,
  output_tokens: 250,
  cached_input_tokens: 400,
  cache_creation_tokens: 0,
  reasoning_tokens: 100,
  total_tokens: 1250,
  usage_reported: true,
  copilot_nano_aiu: 5_000_000,
  billing_multiplier: 1,
  billing_discount_percent: 0,
  premium_requests: 1,
  cost_usd: null,
  ...overrides,
})

describe("telemetry usage extraction", () => {
  test("extracts chat completions usage including top-level reasoning_tokens and copilot_usage", () => {
    const usage = extractChatCompletionUsage({
      usage: {
        prompt_tokens: 30,
        completion_tokens: 12,
        total_tokens: 42,
        reasoning_tokens: 8,
        prompt_tokens_details: { cached_tokens: 10 },
      },
      copilot_usage: { total_nano_aiu: 4_725_000 },
    })

    expect(usage).toEqual({
      input_tokens: 30,
      output_tokens: 12,
      cached_input_tokens: 10,
      cache_creation_tokens: 0,
      reasoning_tokens: 8,
      total_tokens: 42,
      usage_reported: true,
      copilot_nano_aiu: 4_725_000,
    })
  })

  test("extracts responses streaming completion usage and cache_write_tokens", () => {
    const usage = extractResponsesUsage({
      type: "response.completed",
      copilot_usage: { total_nano_aiu: 170_000 },
      response: {
        usage: {
          input_tokens: 90,
          input_tokens_details: { cached_tokens: 20, cache_write_tokens: 15 },
          output_tokens: 40,
          output_tokens_details: { reasoning_tokens: 25 },
          total_tokens: 130,
        },
      },
    })

    expect(usage).toEqual({
      input_tokens: 90,
      output_tokens: 40,
      cached_input_tokens: 20,
      cache_creation_tokens: 15,
      reasoning_tokens: 25,
      total_tokens: 130,
      usage_reported: true,
      copilot_nano_aiu: 170_000,
    })
  })

  test("normalizes anthropic message_start and message_delta usage", () => {
    const startUsage = extractAnthropicUsage({
      type: "message_start",
      message: {
        usage: {
          input_tokens: 100,
          cache_read_input_tokens: 500,
          cache_creation_input_tokens: 50,
        },
      },
    })
    const deltaUsage = extractAnthropicUsage({
      type: "message_delta",
      usage: { output_tokens: 75 },
    })

    expect(startUsage).toEqual({
      input_tokens: 600,
      cached_input_tokens: 500,
      cache_creation_tokens: 50,
      usage_reported: true,
    })
    expect(deltaUsage).toEqual({
      output_tokens: 75,
      usage_reported: true,
    })
  })

  test("extracts embedding usage", () => {
    const usage = extractEmbeddingUsage({
      usage: { prompt_tokens: 64, total_tokens: 64 },
    })
    expect(usage?.input_tokens).toBe(64)
    expect(usage?.total_tokens).toBe(64)
    expect(usage?.output_tokens).toBe(0)
  })
})

describe("premium request billing and store aggregation", () => {
  const originalModels = state.models
  const originalGithubToken = state.githubToken
  const originalCopilotToken = state.copilotToken
  const originalRefreshErr = state.lastTokenRefreshError

  beforeEach(() => {
    state.models = {
      object: "list",
      data: [
        {
          id: "mai-code-2-flash",
          name: "MAI Code 2 Flash",
          object: "model",
          preview: false,
          vendor: "microsoft",
          version: "1",
          model_picker_enabled: true,
          billing: {
            is_premium: true,
            multiplier: 1,
            promo: { discount_percent: 50 },
          },
          capabilities: {
            family: "mai",
            limits: {},
            object: "model_capabilities",
            supports: {},
            tokenizer: "o200k_base",
            type: "chat",
          },
        },
      ],
    }
    state.githubToken = "gho_test"
    state.copilotToken = "cop_test"
    state.lastTokenRefreshError = undefined
  })

  afterEach(() => {
    state.models = originalModels
    state.githubToken = originalGithubToken
    state.copilotToken = originalCopilotToken
    state.lastTokenRefreshError = originalRefreshErr
    telemetryStore.reset(null)
  })

  test("applies promo discount for user-initiated premium requests and 0 for agent calls", () => {
    const userBilling = computePremiumRequests("mai-code-2-flash", "user", true)
    const agentBilling = computePremiumRequests(
      "mai-code-2-flash",
      "agent",
      true,
    )
    const failedBilling = computePremiumRequests(
      "mai-code-2-flash",
      "user",
      false,
    )

    expect(userBilling.premiumRequests).toBe(0.5)
    expect(agentBilling.premiumRequests).toBe(0)
    expect(failedBilling.premiumRequests).toBe(0)
  })

  test("persists JSONL records and aggregates daily, monthly, and per-model breakdowns", () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "copilot-telemetry-"))
    const logPath = path.join(tmpDir, "telemetry.jsonl")

    try {
      const store = new TelemetryStore(logPath)
      store.appendRecord(
        makeRecord({
          timestamp: "2026-11-30T12:00:00.000Z",
          date: "2026-11-30",
          month: "2026-11",
          model: "gpt-5.6-sol",
          input_tokens: 1000,
          output_tokens: 200,
          total_tokens: 1200,
          premium_requests: 1,
          copilot_nano_aiu: 2_000_000,
        }),
      )
      store.appendRecord(
        makeRecord({
          timestamp: "2026-12-01T08:00:00.000Z",
          date: "2026-12-01",
          month: "2026-12",
          model: "mai-code-2-flash",
          input_tokens: 500,
          output_tokens: 100,
          total_tokens: 600,
          premium_requests: 0.5,
          copilot_nano_aiu: 500_000,
          run_id: "ptb-aime-run2",
          client_host: "node-2",
        }),
      )
      store.appendRecord(
        makeRecord({
          timestamp: "2026-12-01T09:00:00.000Z",
          date: "2026-12-01",
          month: "2026-12",
          model: "mai-code-2-flash",
          status_code: 429,
          ok: false,
          error_type: "http_429",
          error_message: "rate limited",
          input_tokens: 0,
          output_tokens: 0,
          total_tokens: 0,
          usage_reported: false,
          premium_requests: 0,
          copilot_nano_aiu: null,
          run_id: "ptb-aime-run2",
          client_host: "node-2",
        }),
      )

      const reloaded = new TelemetryStore()
      expect(reloaded.loadFromDisk(logPath)).toBe(3)

      const daily = reloaded.getDailyBreakdown()
      expect(daily.map((d) => d.period)).toEqual(["2026-12-01", "2026-11-30"])
      expect(daily[0]?.summary.requests).toBe(2)
      expect(daily[0]?.summary.rate_limited_429).toBe(1)
      expect(daily[0]?.by_model[0]?.model).toBe("mai-code-2-flash")

      const monthly = reloaded.getMonthlyBreakdown()
      expect(monthly.map((m) => m.period)).toEqual(["2026-12", "2026-11"])

      const models = reloaded.getModelBreakdown()
      expect(models).toHaveLength(2)
      expect(models[0]?.model).toBe("gpt-5.6-sol")
      expect(models[1]?.model).toBe("mai-code-2-flash")
      expect(models[1]?.by_day).toHaveLength(1)

      const filteredByRun = reloaded.getStats({ runId: "ptb-aime-run2" })
      expect(filteredByRun.summary.requests).toBe(2)
      expect(filteredByRun.summary.total_tokens).toBe(600)
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true })
    }
  })

  test("reports health transitions ok -> degraded -> unhealthy", () => {
    const store = new TelemetryStore(null)
    const nowMs = Date.parse("2026-12-01T10:05:00.000Z")

    store.appendRecord(
      makeRecord({ timestamp: "2026-12-01T10:04:00.000Z", status_code: 200 }),
    )
    expect(store.getHealth(nowMs).status).toBe("ok")

    store.appendRecord(
      makeRecord({
        timestamp: "2026-12-01T10:04:30.000Z",
        status_code: 429,
        ok: false,
        error_message: "Too Many Requests",
      }),
    )
    const degraded = store.getHealth(nowMs)
    expect(degraded.status).toBe("degraded")
    expect(degraded.traffic.recent_5m.rate_limited_429).toBe(1)

    state.copilotToken = undefined
    expect(store.getHealth(nowMs).status).toBe("unhealthy")
  })

  test("serves /health without auth and returns 503 when unhealthy", async () => {
    telemetryStore.reset(null)
    const okRes = await server.request("http://localhost/health")
    expect(okRes.status).toBe(200)
    const okBody = (await okRes.json()) as { status: string }
    expect(okBody.status).toBe("ok")

    state.copilotToken = undefined
    const badRes = await server.request("http://localhost/health")
    expect(badRes.status).toBe(503)
    const badBody = (await badRes.json()) as { status: string }
    expect(badBody.status).toBe("unhealthy")
  })
})
