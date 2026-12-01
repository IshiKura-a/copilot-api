import type { Context } from "hono"

import { streamSSE } from "hono/streaming"

import { awaitApproval } from "~/lib/approval"
import { getConfig, isResponsesApiWebSearchEnabled } from "~/lib/config"
import { createHandlerLogger, debugJson, debugJsonTail } from "~/lib/logger"
import { checkRateLimit } from "~/lib/rate-limit"
import { state } from "~/lib/state"
import {
  extractRequestHeaders,
  extractResponsesUsage,
  telemetryStore,
  type RequestTelemetryHandle,
} from "~/lib/telemetry"
import { generateRequestIdFromPayload, getUUID } from "~/lib/utils"
import {
  createResponses,
  type ResponsesPayload,
  type ResponsesResult,
} from "~/services/copilot/create-responses"

import { createStreamIdTracker, fixStreamIds } from "./stream-id-sync"
import {
  applyResponsesApiContextManagement,
  compactInputByLatestCompaction,
  getResponsesRequestOptions,
} from "./utils"

const logger = createHandlerLogger("responses-handler")

const RESPONSES_ENDPOINT = "/responses"

export const handleResponses = async (c: Context) => {
  await checkRateLimit(state)

  const payload = await c.req.json<ResponsesPayload>()
  debugJson(logger, "Responses request payload:", payload)

  const tracker = telemetryStore.beginRequest({
    endpoint: c.req.path,
    upstreamApi: "responses",
    model: payload.model,
    stream: Boolean(payload.stream),
    ...extractRequestHeaders(c),
  })

  try {
    // not support subagent marker for now , set sessionId = getUUID(requestId)
    const requestId = generateRequestIdFromPayload({ messages: payload.input })
    logger.debug("Generated request ID:", requestId)

    const sessionId = getUUID(requestId)
    logger.debug("Extracted session ID:", sessionId)

    useFunctionApplyPatch(payload)

    if (!isResponsesApiWebSearchEnabled()) {
      removeWebSearchTool(payload)
    }

    compactInputByLatestCompaction(payload)

    const selectedModel = state.models?.data.find(
      (model) => model.id === payload.model,
    )
    const supportsResponses =
      selectedModel?.supported_endpoints?.includes(RESPONSES_ENDPOINT) ?? false

    if (!supportsResponses) {
      const errorMessage =
        "This model does not support the responses endpoint. Please choose a different model."
      tracker.finish({
        statusCode: 400,
        errorType: "invalid_request_error",
        errorMessage,
      })
      return c.json(
        {
          error: {
            message: errorMessage,
            type: "invalid_request_error",
          },
        },
        400,
      )
    }

    applyResponsesApiContextManagement(
      payload,
      selectedModel?.capabilities.limits.max_prompt_tokens,
    )

    debugJson(logger, "Translated Responses payload:", payload)

    const { vision, initiator } = getResponsesRequestOptions(payload)
    tracker.setInitiator(initiator)

    if (state.manualApprove) {
      await awaitApproval()
    }

    const response = await createResponses(payload, {
      vision,
      initiator,
      requestId,
      sessionId: sessionId,
    })

    if (isStreamingRequested(payload) && isAsyncIterable(response)) {
      logger.debug("Forwarding native Responses stream")
      return forwardResponsesStream(c, response, tracker)
    }

    debugJsonTail(logger, "Forwarding native Responses result:", {
      value: response,
      tailLength: 400,
    })
    tracker.mergeUsage(extractResponsesUsage(response))
    tracker.finish({ statusCode: 200 })
    return c.json(response as ResponsesResult)
  } catch (error) {
    tracker.finishWithError(error)
    throw error
  }
}

const forwardResponsesStream = (
  c: Context,
  response: AsyncIterable<unknown>,
  tracker: RequestTelemetryHandle,
) =>
  streamSSE(c, async (stream) => {
    const idTracker = createStreamIdTracker()

    try {
      for await (const chunk of response) {
        tracker.markFirstToken()
        debugJson(logger, "Responses stream chunk:", chunk)

        const eventName = (chunk as { event?: string }).event
        const processedData = fixStreamIds(
          (chunk as { data?: string }).data ?? "",
          eventName,
          idTracker,
        )

        recordResponsesStreamChunkUsage(processedData, eventName, tracker)

        await stream.writeSSE({
          id: (chunk as { id?: string }).id,
          event: eventName,
          data: processedData,
        })
      }
      tracker.finish({ statusCode: 200 })
    } catch (error) {
      tracker.finishWithError(error)
      throw error
    } finally {
      tracker.finish({ statusCode: 200 })
    }
  })

const recordResponsesStreamChunkUsage = (
  processedData: string,
  eventName: string | undefined,
  tracker: RequestTelemetryHandle,
): void => {
  if (
    !processedData
    || (eventName !== "response.completed"
      && eventName !== "response.incomplete"
      && !processedData.includes('"usage"'))
  ) {
    return
  }
  try {
    const parsed = JSON.parse(processedData) as unknown
    tracker.mergeUsage(extractResponsesUsage(parsed))
  } catch {
    // Non-JSON chunk; forward untouched
  }
}

const isAsyncIterable = <T>(value: unknown): value is AsyncIterable<T> =>
  Boolean(value)
  && typeof (value as AsyncIterable<T>)[Symbol.asyncIterator] === "function"

const isStreamingRequested = (payload: ResponsesPayload): boolean =>
  Boolean(payload.stream)

const useFunctionApplyPatch = (payload: ResponsesPayload): void => {
  const config = getConfig()
  const useFunctionApplyPatch = config.useFunctionApplyPatch ?? true
  if (useFunctionApplyPatch) {
    logger.debug("Using function tool apply_patch for responses")
    if (Array.isArray(payload.tools)) {
      const toolsArr = payload.tools
      for (let i = 0; i < toolsArr.length; i++) {
        const t = toolsArr[i]
        if (t.type === "custom" && t.name === "apply_patch") {
          toolsArr[i] = {
            type: "function",
            name: t.name,
            description: "Use the `apply_patch` tool to edit files",
            parameters: {
              type: "object",
              properties: {
                input: {
                  type: "string",
                  description: "The entire contents of the apply_patch command",
                },
              },
              required: ["input"],
            },
            strict: false,
          }
        }
      }
    }
  }
}

const removeWebSearchTool = (payload: ResponsesPayload): void => {
  if (!Array.isArray(payload.tools) || payload.tools.length === 0) return

  payload.tools = payload.tools.filter((t) => {
    return t.type !== "web_search"
  })
}
