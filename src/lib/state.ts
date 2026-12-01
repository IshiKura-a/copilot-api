import { randomUUID } from "node:crypto"

import type { ModelsResponse } from "~/services/copilot/get-models"

export interface State {
  githubToken?: string
  copilotToken?: string

  accountType: string
  models?: ModelsResponse
  vsCodeVersion?: string

  macMachineId?: string
  vsCodeSessionId?: string
  vsCodeDeviceId: string

  manualApprove: boolean
  rateLimitWait: boolean
  showToken: boolean

  // Rate limiting configuration
  rateLimitSeconds?: number
  lastRequestTimestamp?: number
  verbose: boolean

  copilotApiUrl?: string

  // Service health & refresh telemetry
  startedAt: string
  lastTokenRefreshAt?: string
  nextTokenRefreshAt?: string
  tokenRefreshSuccessCount: number
  tokenRefreshFailureCount: number
  lastTokenRefreshError?: string
  modelsLastRefreshedAt?: string
}

export const state: State = {
  accountType: "individual",
  manualApprove: false,
  rateLimitWait: false,
  showToken: false,
  verbose: false,
  vsCodeDeviceId: randomUUID(),
  startedAt: new Date().toISOString(),
  tokenRefreshSuccessCount: 0,
  tokenRefreshFailureCount: 0,
}
