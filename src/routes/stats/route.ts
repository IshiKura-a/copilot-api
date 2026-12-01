import type { Context } from "hono"

import { Hono } from "hono"

import {
  telemetryStore,
  type RequestInitiator,
  type TelemetryQueryFilter,
} from "~/lib/telemetry"

const parseOptionalPositiveInt = (
  raw: string | undefined,
): number | undefined => {
  if (!raw) return undefined
  const parsed = Number.parseInt(raw, 10)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined
}

const queryStr = (c: Context, key: string): string | undefined => {
  const val = c.req.query(key)?.trim()
  return val || undefined
}

const VALID_INITIATORS = new Set<string>(["user", "agent", "unknown"])

const parseInitiator = (
  raw: string | undefined,
): RequestInitiator | undefined =>
  raw && VALID_INITIATORS.has(raw) ? (raw as RequestInitiator) : undefined

const parseFilter = (c: Context): TelemetryQueryFilter => {
  const errorsOnlyRaw = queryStr(c, "errors_only")?.toLowerCase()
  const errorsOnly = errorsOnlyRaw === "true" || errorsOnlyRaw === "1"

  return {
    from: queryStr(c, "from"),
    to: queryStr(c, "to"),
    date: queryStr(c, "date"),
    month: queryStr(c, "month"),
    model: queryStr(c, "model"),
    endpoint: queryStr(c, "endpoint"),
    runId: queryStr(c, "run_id"),
    clientHost: queryStr(c, "client_host"),
    initiator: parseInitiator(queryStr(c, "initiator")),
    status: parseOptionalPositiveInt(queryStr(c, "status")),
    errorsOnly: errorsOnly || undefined,
  }
}

export const statsRoute = new Hono()

statsRoute.get("/", (c) => {
  const filter = parseFilter(c)
  return c.json(telemetryStore.getStats(filter))
})

statsRoute.get("/daily", (c) => {
  const filter = parseFilter(c)
  const days = parseOptionalPositiveInt(c.req.query("days")) ?? 30
  return c.json({
    filters: filter,
    days_limit: days,
    data: telemetryStore.getDailyBreakdown(filter, days),
  })
})

statsRoute.get("/monthly", (c) => {
  const filter = parseFilter(c)
  const months = parseOptionalPositiveInt(c.req.query("months")) ?? 12
  return c.json({
    filters: filter,
    months_limit: months,
    data: telemetryStore.getMonthlyBreakdown(filter, months),
  })
})

statsRoute.get("/models", (c) => {
  const filter = parseFilter(c)
  return c.json({
    filters: filter,
    data: telemetryStore.getModelBreakdown(filter),
  })
})

statsRoute.get("/requests", (c) => {
  const filter = parseFilter(c)
  const limit = parseOptionalPositiveInt(c.req.query("limit")) ?? 100
  const data = telemetryStore.getRecentRequests(filter, limit)
  return c.json({
    filters: filter,
    limit,
    count: data.length,
    data,
  })
})
