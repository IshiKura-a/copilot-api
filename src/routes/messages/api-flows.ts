import type { ConsolaInstance } from "consola"
import type { Context } from "hono"

import { streamSSE } from "hono/streaming"

import type { CompactType } from "~/lib/compact"
import type { SubagentMarker } from "~/lib/subagent"
import type { RequestTelemetryHandle } from "~/lib/telemetry"
import type { Model } from "~/services/copilot/get-models"

import { debugJson, debugJsonTail, debugLazy } from "~/lib/logger"
import {
  extractAnthropicUsage,
  extractChatCompletionUsage,
  extractResponsesUsage,
} from "~/lib/telemetry"
import {
  buildErrorEvent,
  createResponsesStreamState,
  translateResponsesStreamEvent,
} from "~/routes/messages/responses-stream-translation"
import {
  translateAnthropicMessagesToResponsesPayload,
  translateResponsesResultToAnthropic,
} from "~/routes/messages/responses-translation"
import {
  applyResponsesApiContextManagement,
  compactInputByLatestCompaction,
  getResponsesRequestOptions,
} from "~/routes/responses/utils"
import {
  createChatCompletions,
  type ChatCompletionChunk,
  type ChatCompletionResponse,
} from "~/services/copilot/create-chat-completions"
import { createMessages } from "~/services/copilot/create-messages"
import {
  createResponses,
  type ResponsesResult,
  type ResponseStreamEvent,
} from "~/services/copilot/create-responses"

import {
  type AnthropicMessagesPayload,
  type AnthropicStreamState,
} from "./anthropic-types"
import {
  translateToAnthropic,
  translateToOpenAI,
} from "./non-stream-translation"
import { prepareMessagesApiPayload } from "./preprocess"
import { translateChunkToAnthropicEvents } from "./stream-translation"

export interface FlowBaseOptions {
  logger: ConsolaInstance
  subagentMarker?: SubagentMarker | null
  requestId: string
  sessionId?: string
  compactType?: CompactType
  telemetry?: RequestTelemetryHandle
}

interface ResponsesFlowOptions extends FlowBaseOptions {
  selectedModel?: Model
}

interface MessagesFlowOptions extends FlowBaseOptions {
  anthropicBetaHeader?: string
  selectedModel?: Model
}

export const handleWithChatCompletions = async (
  c: Context,
  anthropicPayload: AnthropicMessagesPayload,
  options: FlowBaseOptions,
) => {
  const {
    logger,
    subagentMarker,
    requestId,
    sessionId,
    compactType,
    telemetry,
  } = options
  const openAIPayload = translateToOpenAI(anthropicPayload)
  debugJson(logger, "Translated OpenAI request payload:", openAIPayload)

  telemetry?.setUpstreamApi("chat_completions")
  const lastMsg = openAIPayload.messages.at(-1)
  const isAgent =
    Boolean(compactType)
    || (lastMsg !== undefined && ["assistant", "tool"].includes(lastMsg.role))
  telemetry?.setInitiator(isAgent ? "agent" : "user")

  const response = await createChatCompletions(openAIPayload, {
    subagentMarker,
    requestId,
    sessionId,
    compactType,
  })

  if (isNonStreaming(response)) {
    debugJson(logger, "Non-streaming response from Copilot:", response)
    telemetry?.mergeUsage(extractChatCompletionUsage(response))
    telemetry?.finish({ statusCode: 200 })
    const anthropicResponse = translateToAnthropic(response)
    debugJson(logger, "Translated Anthropic response:", anthropicResponse)
    return c.json(anthropicResponse)
  }

  logger.debug("Streaming response from Copilot")
  return streamSSE(c, async (stream) => {
    const streamState: AnthropicStreamState = {
      messageStartSent: false,
      contentBlockIndex: 0,
      contentBlockOpen: false,
      toolCalls: {},
      thinkingBlockOpen: false,
    }

    try {
      for await (const rawEvent of response) {
        telemetry?.markFirstToken()
        debugJson(logger, "Copilot raw stream event:", rawEvent)
        if (rawEvent.data === "[DONE]") {
          break
        }

        if (!rawEvent.data) {
          continue
        }

        const chunk = JSON.parse(rawEvent.data) as ChatCompletionChunk
        telemetry?.mergeUsage(extractChatCompletionUsage(chunk))
        const events = translateChunkToAnthropicEvents(chunk, streamState)

        for (const event of events) {
          const eventData = JSON.stringify(event)
          debugLazy(logger, () => ["Translated Anthropic event:", eventData])
          await stream.writeSSE({
            event: event.type,
            data: eventData,
          })
        }
      }
      telemetry?.finish({ statusCode: 200 })
    } catch (error) {
      telemetry?.finishWithError(error)
      throw error
    } finally {
      telemetry?.finish({ statusCode: 200 })
    }
  })
}

export const handleWithResponsesApi = async (
  c: Context,
  anthropicPayload: AnthropicMessagesPayload,
  options: ResponsesFlowOptions,
) => {
  const {
    logger,
    subagentMarker,
    selectedModel,
    requestId,
    sessionId,
    compactType,
    telemetry,
  } = options

  const responsesPayload =
    translateAnthropicMessagesToResponsesPayload(anthropicPayload)

  applyResponsesApiContextManagement(
    responsesPayload,
    selectedModel?.capabilities.limits.max_prompt_tokens,
  )

  compactInputByLatestCompaction(responsesPayload)

  debugJson(logger, "Translated Responses payload:", responsesPayload)

  const { vision, initiator } = getResponsesRequestOptions(responsesPayload)
  telemetry?.setUpstreamApi("responses")
  telemetry?.setInitiator(compactType ? "agent" : initiator)

  const response = await createResponses(responsesPayload, {
    vision,
    initiator,
    subagentMarker,
    requestId,
    sessionId,
    compactType,
  })

  if (responsesPayload.stream && isAsyncIterable(response)) {
    logger.debug("Streaming response from Copilot (Responses API)")
    return forwardResponsesApiToAnthropicStream({
      c,
      response,
      logger,
      telemetry,
    })
  }

  debugJsonTail(logger, "Non-streaming Responses result:", {
    value: response,
    tailLength: 400,
  })
  telemetry?.mergeUsage(extractResponsesUsage(response))
  telemetry?.finish({ statusCode: 200 })
  const anthropicResponse = translateResponsesResultToAnthropic(
    response as ResponsesResult,
  )
  debugJson(logger, "Translated Anthropic response:", anthropicResponse)
  return c.json(anthropicResponse)
}

const forwardResponsesApiToAnthropicStream = (params: {
  c: Context
  response: AsyncIterable<{ event?: string; data?: string }>
  logger: ConsolaInstance
  telemetry?: RequestTelemetryHandle
}) => {
  const { c, response, logger, telemetry } = params
  return streamSSE(c, async (stream) => {
    const streamState = createResponsesStreamState()

    try {
      for await (const chunk of response) {
        const eventName = chunk.event
        if (eventName === "ping") {
          await stream.writeSSE({ event: "ping", data: '{"type":"ping"}' })
          continue
        }

        const data = chunk.data
        if (!data) continue

        telemetry?.markFirstToken()
        debugLazy(logger, () => ["Responses raw stream event:", data])

        const parsedEvent = JSON.parse(data) as ResponseStreamEvent
        telemetry?.mergeUsage(extractResponsesUsage(parsedEvent))

        for (const event of translateResponsesStreamEvent(
          parsedEvent,
          streamState,
        )) {
          const eventData = JSON.stringify(event)
          debugLazy(logger, () => ["Translated Anthropic event:", eventData])
          await stream.writeSSE({ event: event.type, data: eventData })
        }

        if (streamState.messageCompleted) {
          logger.debug("Message completed, ending stream")
          break
        }
      }

      if (!streamState.messageCompleted) {
        logger.warn(
          "Responses stream ended without completion; sending error event",
        )
        const errorEvent = buildErrorEvent(
          "Responses stream ended without completion",
        )
        await stream.writeSSE({
          event: errorEvent.type,
          data: JSON.stringify(errorEvent),
        })
        telemetry?.finish({
          statusCode: 502,
          errorType: "incomplete_stream",
          errorMessage: "Responses stream ended without completion",
        })
      } else {
        telemetry?.finish({ statusCode: 200 })
      }
    } catch (error) {
      telemetry?.finishWithError(error)
      throw error
    } finally {
      telemetry?.finish({ statusCode: 200 })
    }
  })
}

const recordMessagesEventUsage = (
  eventName: string | undefined,
  data: string,
  telemetry?: RequestTelemetryHandle,
): void => {
  if (!telemetry || eventName === "ping" || !data) return
  telemetry.markFirstToken()
  if (
    eventName !== "message_start"
    && eventName !== "message_delta"
    && !data.includes('"usage"')
  ) {
    return
  }
  try {
    const parsed = JSON.parse(data) as unknown
    telemetry.mergeUsage(extractAnthropicUsage(parsed))
  } catch {
    // Non-JSON chunk; forward untouched
  }
}

export const handleWithMessagesApi = async (
  c: Context,
  anthropicPayload: AnthropicMessagesPayload,
  options: MessagesFlowOptions,
) => {
  const {
    logger,
    anthropicBetaHeader,
    subagentMarker,
    selectedModel,
    requestId,
    sessionId,
    compactType,
    telemetry,
  } = options

  prepareMessagesApiPayload(anthropicPayload, selectedModel)

  debugJson(logger, "Translated Messages payload:", anthropicPayload)

  telemetry?.setUpstreamApi("messages")
  const lastMsg = anthropicPayload.messages.at(-1)
  let isUserInitiated = false
  if (lastMsg?.role === "user") {
    isUserInitiated =
      Array.isArray(lastMsg.content) ?
        lastMsg.content.some((block) => block.type !== "tool_result")
      : true
  }
  telemetry?.setInitiator(isUserInitiated && !compactType ? "user" : "agent")

  const response = await createMessages(anthropicPayload, anthropicBetaHeader, {
    subagentMarker,
    requestId,
    sessionId,
    compactType,
  })

  if (isAsyncIterable(response)) {
    logger.debug("Streaming response from Copilot (Messages API)")
    return streamSSE(c, async (stream) => {
      try {
        for await (const event of response) {
          const eventName = event.event
          const data = event.data ?? ""
          recordMessagesEventUsage(eventName, data, telemetry)
          debugLazy(logger, () => ["Messages raw stream event:", data])
          await stream.writeSSE({
            event: eventName,
            data,
          })
        }
        telemetry?.finish({ statusCode: 200 })
      } catch (error) {
        telemetry?.finishWithError(error)
        throw error
      } finally {
        telemetry?.finish({ statusCode: 200 })
      }
    })
  }

  debugJsonTail(logger, "Non-streaming Messages result:", {
    value: response,
    tailLength: 400,
  })
  telemetry?.mergeUsage(extractAnthropicUsage(response))
  telemetry?.finish({ statusCode: 200 })
  return c.json(response)
}

const isNonStreaming = (
  response: Awaited<ReturnType<typeof createChatCompletions>>,
): response is ChatCompletionResponse => Object.hasOwn(response, "choices")

const isAsyncIterable = <T>(value: unknown): value is AsyncIterable<T> =>
  Boolean(value)
  && typeof (value as AsyncIterable<T>)[Symbol.asyncIterator] === "function"
