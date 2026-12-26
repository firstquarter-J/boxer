import { isDeepStrictEqual } from 'node:util'
import { z } from 'zod'
import type { Tool } from '../agent/model.js'
import type { Display, Execution } from '../agent/run.js'
import type { Caller, Limits } from '../config.js'
import { type ExecutionContext, type Resolution, resultSchema, type Skill } from '../skills/contract.js'

export type OnExecution = (name: string, input: unknown) => void
export type Evidence = {
  verified: string[]
  dates: Temporal.PlainDate[]
  display: Display
  labels: Record<string, string>
  failure?: 'failed' | 'timeout' | 'invalid' | 'limit'
}

/** 취소 신호를 따르지 않는 구현이 있어도 늦게 도착한 값을 채택하지 않는다. */
export async function within<T>(signal: AbortSignal, promise: Promise<T>): Promise<T> {
  signal.throwIfAborted()
  const timeout = Promise.withResolvers<never>()
  const cancel = () => timeout.reject(signal.reason)
  signal.addEventListener('abort', cancel, { once: true })
  try {
    return await Promise.race([promise, timeout.promise])
  } finally {
    signal.removeEventListener('abort', cancel)
  }
}

const failureReason = {
  failed: '조회 결과를 확인할 수 없어.',
  timeout: '조회 시간이 초과됐어.',
  invalid: '인자의 형식만 질문 원문에 맞게 수정해.',
  limit: '추가 조회 한도에 도달했어.',
}

/** 조회 결과에서 직접 표시해도 되는 단일 값 또는 사용자가 선택한 항목만 추린다. */
function selectDisplay(fields: Record<string, string>, selected: unknown, data: Record<string, unknown>) {
  const keys = Array.isArray(selected) ? selected : Object.keys(fields)
  const display: Display = {}
  for (const key of keys) {
    const value = data[key]
    if (
      !Object.hasOwn(fields, key) ||
      (typeof value !== 'number' && typeof value !== 'boolean' && typeof value !== 'string')
    ) {
      return undefined
    }
    display[key] = value
  }
  return keys.length ? display : undefined
}

/** 한 요청의 권한, 취소 신호와 실행 이력을 공유한다. 실행 후보와 도구 공개에 같은 정책을 적용한다. */
export function createExecution(
  skills: Map<string, Skill>,
  caller: Pick<Caller, 'permissions' | 'channel'>,
  message: string,
  context: ExecutionContext,
  limits: Limits,
  onExecution?: OnExecution,
) {
  type Pending = { name: string; input: unknown; result: Promise<Execution> }
  const candidates: Pending[] = []
  const queries: Pending[] = []
  const evidence: Evidence = { verified: [], dates: [], display: {}, labels: {} }
  function failure(status: keyof typeof failureReason): Execution {
    evidence.failure = status
    return { status, content: JSON.stringify({ status, error: failureReason[status] }) }
  }

  // 실제로 읽을 수 있는 문서가 있어야 모델에 검색 도구를 제공한다.
  const permissions = new Set(caller.permissions)
  if (context.knowledge.hasProducts) permissions.add('knowledge.products.read')
  else permissions.delete('knowledge.products.read')
  if (context.searchDocuments) permissions.add('knowledge.documents.read')
  else permissions.delete('knowledge.documents.read')
  function allowed({ definition }: Skill) {
    return (
      definition.mode === 'agent' &&
      (!definition.channels || definition.channels.includes(caller.channel)) &&
      definition.permissions.every((p) => permissions.has(p))
    )
  }

  const availableSkills: Tool[] = []
  for (const skill of skills.values()) {
    if (!allowed(skill)) continue
    const { name, description, input, display_fields } = skill.definition
    const fields = Object.entries(display_fields).map(([key, label]) => `${key} (${label})`)
    availableSkills.push({
      name,
      canDisplayResult: fields.length > 0,
      description: fields.length ? `${description} 표시 가능한 항목은 ${fields.join(', ')}` : description,
      inputSchema: z.toJSONSchema(input, { target: 'draft-7' }),
    })
  }

  /** 실행 직후 결과 계약을 검사한다. 원본 예외와 미검증 결과는 모델에도 전달하지 않는다. */
  async function execute(
    skill: Skill,
    { input, verifiedDate, verifiedScope }: Extract<Resolution<unknown>, { status: 'resolved' }>,
    selected: unknown,
    signal: AbortSignal,
  ): Promise<Execution> {
    try {
      signal.throwIfAborted()
      onExecution?.(skill.definition.name, input)
      const raw = await within(signal, skill.execute(input, { ...context, signal }))
      const result = resultSchema(skill.definition.data).parse(raw)
      if (!result.data) return failure(result.status)
      const display = selectDisplay(skill.definition.display_fields, selected, result.data)
      // 직접 표시할 항목을 선택하는 스킬에서는 선택하지 않은 다른 필드를 모델에도 보내지 않는다.
      if (Object.keys(skill.definition.display_fields).length && !display) return failure('failed')
      const content = JSON.stringify({ ...result, data: display ?? result.data })
      // 실패했거나 검증되지 않은 조회의 날짜는 근거로 추가하지 않는다.
      if (verifiedDate) evidence.dates.push(verifiedDate)
      // 최종 답변 검증에는 근거 값만 남긴다. 출처의 버전 번호나 상태를 답변의 수치로 인정하지 않는다.
      evidence.verified.push(
        ...Object.values(display ?? result.data)
          .flat()
          .map(String),
      )
      if (display) {
        Object.assign(evidence.display, display)
        // 사용자가 약칭으로 조회해도 실제로 선택한 대상을 알 수 있게 검증된 이름을 붙인다.
        // 모델에 전달하는 근거와 API의 구조화된 값에는 이름이나 내부 ID를 추가하지 않는다.
        for (const key of Object.keys(display)) {
          const label = skill.definition.display_fields[key]
          if (label) evidence.labels[key] = verifiedScope ? `${verifiedScope} ${label}` : label
        }
      }
      return { status: result.status, content, display }
    } catch {
      return failure(signal.aborted ? 'timeout' : 'failed')
    }
  }

  /** 호출마다 권한과 입력을 확인한다. 같은 후보의 대상 확인에 필요한 외부 조회도 한 번만 수행한다. */
  async function executeSkill(name: string, args: Record<string, unknown>): Promise<Execution> {
    const skill = skills.get(name)
    if (!skill || !allowed(skill)) return { status: 'denied' }
    const { input, display_fields } = skill.definition
    const candidate = input.safeParse(args)
    if (!candidate.success) {
      const missing = candidate.error.issues.some(
        (issue) => issue.code === 'invalid_type' && !Object.hasOwn(args, String(issue.path[0])),
      )
      if (missing) return { status: 'needs_input', question: '조회할 대상이나 조건을 알려줄래?' }
      return failure('invalid')
    }
    const selected = candidate.data.fields
    if (Array.isArray(selected) && selected.some((key) => !Object.hasOwn(display_fields, key)))
      return { status: 'denied' }
    if (Object.keys(display_fields).length > 1 && (!Array.isArray(selected) || selected.length === 0)) {
      return { status: 'needs_input', question: '어떤 항목을 확인할까?' }
    }

    if (!skill.resolve) return resolveAndExecute(skill, candidate.data)
    const pending = candidates.find((q) => q.name === name && isDeepStrictEqual(q.input, candidate.data))
    if (pending) return pending.result
    const result = resolveAndExecute(skill, candidate.data)
    candidates.push({ name, input: candidate.data, result })
    return result
  }

  /** 서로 다른 후보라도 같은 대상으로 확정되면 진행 중인 조회나 요청 안에서 확인한 결과를 재사용한다. */
  async function resolveAndExecute(skill: Skill, candidate: Record<string, unknown>): Promise<Execution> {
    const { name, timeout } = skill.definition
    const signal = AbortSignal.any([context.signal, AbortSignal.timeout(timeout ?? limits.skillMs)])
    try {
      signal.throwIfAborted()
      const resolution = skill.resolve
        ? await within(signal, Promise.resolve(skill.resolve(candidate, { ...context, signal, message })))
        : { status: 'resolved' as const, input: candidate }
      if (resolution.status !== 'resolved') return resolution

      // 실행 수가 작아 직렬화 없이 구조를 비교한다. 중복 확인부터 등록까지 await 없이 처리한다.
      const previous = queries.find((q) => q.name === name && isDeepStrictEqual(q.input, resolution.input))
      if (previous) return previous.result
      if (queries.length >= limits.maxExecutions) return failure('limit')
      const result = execute(skill, resolution, candidate.fields, signal)
      queries.push({ name, input: resolution.input, result })
      return result
    } catch {
      return failure(signal.aborted ? 'timeout' : 'failed')
    }
  }

  return {
    evidence,
    availableSkills,
    executeSkill,
    canInvestigate: (rounds: number) => rounds < limits.maxRounds && queries.length < limits.maxExecutions,
  }
}
