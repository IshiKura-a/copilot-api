import { Hono } from "hono"

import { telemetryStore } from "~/lib/telemetry"

export const healthRoute = new Hono()

healthRoute.get("/", (c) => {
  const report = telemetryStore.getHealth()
  const httpStatus = report.status === "unhealthy" ? 503 : 200
  return c.json(report, httpStatus)
})
