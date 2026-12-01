import { Hono } from "hono"

import { forwardError } from "~/lib/error"
import {
  extractEmbeddingUsage,
  extractRequestHeaders,
  telemetryStore,
} from "~/lib/telemetry"
import {
  createEmbeddings,
  type EmbeddingRequest,
} from "~/services/copilot/create-embeddings"

export const embeddingRoutes = new Hono()

embeddingRoutes.post("/", async (c) => {
  let tracker: ReturnType<typeof telemetryStore.beginRequest> | null = null
  try {
    const paylod = await c.req.json<EmbeddingRequest>()
    tracker = telemetryStore.beginRequest({
      endpoint: c.req.path,
      upstreamApi: "embeddings",
      model: paylod.model,
      stream: false,
      initiator: "user",
      ...extractRequestHeaders(c),
    })
    const response = await createEmbeddings(paylod)
    tracker.mergeUsage(extractEmbeddingUsage(response))
    tracker.finish({ statusCode: 200 })

    return c.json(response)
  } catch (error) {
    tracker?.finishWithError(error)
    return await forwardError(c, error)
  }
})
