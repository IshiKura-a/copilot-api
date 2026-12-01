import type { Context } from "hono"

import { events } from "fetch-event-stream"
import { streamSSE } from "hono/streaming"

import type {
  AnthropicMessagesPayload,
  AnthropicResponse,
  AnthropicStreamEventData,
} from "~/routes/messages/anthropic-types"

import { getProviderConfig, type ResolvedProviderConfig } from "~/lib/config"
import { HTTPError } from "~/lib/error"
import { createHandlerLogger, debugJson } from "~/lib/logger"
import {
  extractAnthropicUsage,
  extractRequestHeaders,
  telemetryStore,
  type RequestTelemetryHandle,
} from "~/lib/telemetry"
import { forwardProviderMessages } from "~/services/providers/anthropic-proxy"

const logger = createHandlerLogger("provider-messages-handler")

export async function handleProviderMessages(c: Context): Promise<Response> {
  const provider = c.req.param("provider")
  const providerConfig = getProviderConfig(provider)
  if (!providerConfig) {
    return c.json(
      {
        error: {
          message: `Provider '${provider}' not found or disabled`,
          type: "invalid_request_error",
        },
      },
      404,
    )
  }

  let tracker: ReturnType<typeof telemetryStore.beginRequest> | null = null
  try {
    const payload = await c.req.json<AnthropicMessagesPayload>()
    tracker = telemetryStore.beginRequest({
      endpoint: c.req.path,
      upstreamApi: "provider_messages",
      model: `${provider}/${payload.model}`,
      stream: Boolean(payload.stream),
      initiator: "user",
      ...extractRequestHeaders(c),
    })

    const modelConfig = providerConfig.models?.[payload.model]
    payload.temperature ??= modelConfig?.temperature
    payload.top_p ??= modelConfig?.topP
    payload.top_k ??= modelConfig?.topK

    debugJson(logger, "provider.messages.request", { payload, provider })

    const upstreamResponse = await forwardProviderMessages(
      providerConfig,
      payload,
      c.req.raw.headers,
    )

    if (!upstreamResponse.ok) {
      logger.error("Failed to create responses", upstreamResponse)
      throw new HTTPError("Failed to create responses", upstreamResponse)
    }

    const contentType = upstreamResponse.headers.get("content-type") ?? ""
    const isStreamingResponse =
      Boolean(payload.stream) && contentType.includes("text/event-stream")

    if (isStreamingResponse) {
      logger.debug("provider.messages.streaming")
      return streamProviderMessages({
        c,
        upstreamResponse,
        providerConfig,
        streamTracker: tracker,
      })
    }

    const jsonBody = (await upstreamResponse.json()) as AnthropicResponse

    adjustInputTokens(providerConfig, jsonBody.usage)
    tracker.mergeUsage(extractAnthropicUsage(jsonBody))
    tracker.finish({ statusCode: 200 })

    debugJson(logger, "provider.messages.no_stream result:", jsonBody)
    return c.json(jsonBody)
  } catch (error) {
    tracker?.finishWithError(error)
    logger.error("provider.messages.error", {
      provider,
      error,
    })
    throw error
  }
}

const streamProviderMessages = (params: {
  c: Context
  upstreamResponse: Response
  providerConfig: ResolvedProviderConfig
  streamTracker: RequestTelemetryHandle
}) => {
  const { c, upstreamResponse, providerConfig, streamTracker } = params
  return streamSSE(c, async (stream) => {
    try {
      for await (const chunk of events(upstreamResponse)) {
        logger.debug("provider.messages.raw_stream_event:", chunk.data)
        const eventName = chunk.event
        if (eventName === "ping") {
          await stream.writeSSE({ event: "ping", data: '{"type":"ping"}' })
          continue
        }

        let data = chunk.data
        if (!data) continue
        if (chunk.data === "[DONE]") break

        streamTracker.markFirstToken()

        try {
          const parsed = JSON.parse(data) as AnthropicStreamEventData
          if (parsed.type === "message_start") {
            adjustInputTokens(providerConfig, parsed.message.usage)
            streamTracker.mergeUsage(extractAnthropicUsage(parsed))
          } else if (parsed.type === "message_delta") {
            adjustInputTokens(providerConfig, parsed.usage)
            streamTracker.mergeUsage(extractAnthropicUsage(parsed))
          }
          data = JSON.stringify(parsed)
        } catch (error) {
          logger.error("provider.messages.streaming.adjust_tokens_error", {
            error,
            originalData: data,
          })
        }
        await stream.writeSSE({ event: eventName, data })
      }
      streamTracker.finish({ statusCode: 200 })
    } catch (error) {
      streamTracker.finishWithError(error)
      throw error
    } finally {
      streamTracker.finish({ statusCode: 200 })
    }
  })
}

const adjustInputTokens = (
  providerConfig: ResolvedProviderConfig,
  usage?: {
    input_tokens?: number
    cache_read_input_tokens?: number
    cache_creation_input_tokens?: number
  },
): void => {
  if (!providerConfig.adjustInputTokens || !usage) {
    return
  }
  const adjustedInput = Math.max(
    0,
    (usage.input_tokens ?? 0)
      - (usage.cache_read_input_tokens ?? 0)
      - (usage.cache_creation_input_tokens ?? 0),
  )
  usage.input_tokens = adjustedInput
  debugJson(logger, "provider.messages.adjusted_usage:", usage)
}
