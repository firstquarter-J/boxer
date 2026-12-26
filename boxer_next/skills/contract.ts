import { z } from 'zod'
import type { ProductAccess } from '../knowledge/products.js'
import type { SearchDocuments } from '../knowledge/search.js'

/** 대상 미확정과 권한 거절은 업무를 실행하기 전의 판정이다. */
export type Resolution<T> =
  | { status: 'resolved'; input: T; verifiedDate?: Temporal.PlainDate; verifiedScope?: string }
  | { status: 'needs_input'; question: string }
  | { status: 'denied' }

export type SkillResult<T> = {
  status: 'success' | 'partial' | 'failed' | 'timeout'
  data: T | null
  sources: string[]
  error: string | null
}

export type ExecutionContext = {
  knowledge: ProductAccess
  searchDocuments?: SearchDocuments
  requestedAt?: number
  timeZone?: string
  signal: AbortSignal
}

export const definitionSchema = z.strictObject({
  name: z.string().regex(/^[a-z][a-z0-9_]{0,63}$/),
  description: z.string().trim().min(1),
  mode: z.enum(['agent', 'direct']),
  permissions: z.array(z.string().min(1)).min(1),
  channels: z
    .array(z.enum(['slack', 'web']))
    .min(1)
    .optional(),
  input: z.instanceof(z.ZodObject),
  data: z.instanceof(z.ZodObject),
  display_fields: z.record(z.string(), z.string().min(1)),
  timeout: z.number().int().positive().optional(),
})

/** 자동 발견한 모듈 경계에서만 동적 타입을 사용하고, 입출력은 해당 스킬의 Zod 규격으로 검사한다. */
export type Skill = {
  definition: z.infer<typeof definitionSchema>
  resolve?: (
    candidate: unknown,
    context: ExecutionContext & { message: string },
  ) => Resolution<unknown> | Promise<Resolution<unknown>>
  execute: (input: unknown, context: ExecutionContext) => Promise<SkillResult<unknown>>
}

/** 실패 시 결괏값을 노출하거나 조회하지 못한 값을 0으로 대체하지 않도록 상태별로 검사한다. */
export function resultSchema(data: z.ZodObject) {
  const sources = z.array(z.string().trim().min(1))
  const error = z.string().trim().min(1)
  return z.discriminatedUnion('status', [
    z.strictObject({ status: z.literal('success'), data, sources, error: z.null() }),
    z.strictObject({ status: z.literal('partial'), data, sources, error }),
    z.strictObject({
      status: z.enum(['failed', 'timeout']),
      data: z.null(),
      sources: z.array(z.never()),
      error,
    }),
  ])
}
