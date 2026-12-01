import type { Context } from "hono"

import { streamSSE, type SSEMessage } from "hono/streaming"

import { awaitApproval } from "~/lib/approval"
import { createHandlerLogger, debugJson, debugJsonTail } from "~/lib/logger"
import { checkRateLimit } from "~/lib/rate-limit"
import { state } from "~/lib/state"
import {
  extractChatCompletionUsage,
  extractRequestHeaders,
  telemetryStore,
} from "~/lib/telemetry"
import { generateRequestIdFromPayload, getUUID, isNullish } from "~/lib/utils"
import {
  createChatCompletions,
  type ChatCompletionResponse,
  type ChatCompletionsPayload,
} from "~/services/copilot/create-chat-completions"

const logger = createHandlerLogger("chat-completions-handler")

export async function handleCompletion(c: Context) {
  await checkRateLimit(state)

  let payload = await c.req.json<ChatCompletionsPayload>()
  debugJsonTail(logger, "Request payload:", { value: payload, tailLength: 400 })

  const lastMessage = payload.messages.at(-1)
  const isAgentCall =
    lastMessage !== undefined
    && ["assistant", "tool"].includes(lastMessage.role)
  const tracker = telemetryStore.beginRequest({
    endpoint: c.req.path,
    upstreamApi: "chat_completions",
    model: payload.model,
    stream: Boolean(payload.stream),
    initiator: isAgentCall ? "agent" : "user",
    ...extractRequestHeaders(c),
  })

  // Find the selected model
  const selectedModel = state.models?.data.find(
    (model) => model.id === payload.model,
  )

  if (selectedModel?.id === "gpt-5.4") {
    const errorMessage = "Please use `/v1/responses` or `/v1/messages` API"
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

  try {
    if (state.manualApprove) await awaitApproval()

    if (isNullish(payload.max_tokens)) {
      payload = {
        ...payload,
        max_tokens: selectedModel?.capabilities.limits.max_output_tokens,
      }
      debugJson(logger, "Set max_tokens to:", payload.max_tokens)
    }

    // not support subagent marker for now , set sessionId = getUUID(requestId)
    const requestId = generateRequestIdFromPayload(payload)
    logger.debug("Generated request ID:", requestId)

    const sessionId = getUUID(requestId)
    logger.debug("Extracted session ID:", sessionId)

    const response = await createChatCompletions(payload, {
      requestId,
      sessionId,
    })

    if (isNonStreaming(response)) {
      debugJson(logger, "Non-streaming response:", response)
      tracker.mergeUsage(extractChatCompletionUsage(response))
      tracker.finish({ statusCode: 200 })
      return c.json(response)
    }

    logger.debug("Streaming response")
    return streamSSE(c, async (stream) => {
      try {
        for await (const chunk of response) {
          tracker.markFirstToken()
          debugJson(logger, "Streaming chunk:", chunk)
          if (chunk.data && chunk.data !== "[DONE]") {
            try {
              const parsed = JSON.parse(chunk.data) as unknown
              tracker.mergeUsage(extractChatCompletionUsage(parsed))
            } catch {
              // Non-JSON keepalive SSE chunk; forward untouched
            }
          }
          await stream.writeSSE(chunk as SSEMessage)
        }
        tracker.finish({ statusCode: 200 })
      } catch (error) {
        tracker.finishWithError(error)
        throw error
      } finally {
        tracker.finish({ statusCode: 200 })
      }
    })
  } catch (error) {
    tracker.finishWithError(error)
    throw error
  }
}

const isNonStreaming = (
  response: Awaited<ReturnType<typeof createChatCompletions>>,
): response is ChatCompletionResponse => Object.hasOwn(response, "choices")
