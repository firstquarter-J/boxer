import { createHash, timingSafeEqual } from 'node:crypto'
import type { Model } from '../../agent/model.js'
import { run } from '../../agent/run.js'
import type { Caller, Config } from '../../config.js'
import type { loadProducts } from '../../knowledge/products.js'
import type { createSearch, DocumentAccess } from '../../knowledge/search.js'
import type { Skill } from '../../skills/contract.js'
import { createExecution, type Evidence, type OnExecution, within } from '../execute-skill.js'
import { type Answer, answerSchema, canDeliver, type Question, questionSchema } from './questions.schema.js'

type Request = { authorization?: string; country?: string | string[]; body: unknown }
type Result = Answer | 400 | 401 | 403 | 409 | 429

/** 모델이 설명을 작성하는 동안 또는 재전송 전에 원본 접근이 달라졌다면 이전 답변을 폐기한다. */
async function checkedAnswer(result: Answer, documents: DocumentAccess | undefined, signal: AbortSignal) {
  if (!documents) return result
  try {
    if (await within(signal, Promise.resolve(documents.revalidate(signal)))) return result
  } catch {
    // 접근 여부를 확인할 수 없는 경우에도 보호된 문서를 그대로 전달하지 않는다.
  }
  return {
    request_id: result.request_id,
    message: '문서의 최신 상태나 접근 권한을 확인할 수 없어.',
    data: null,
  }
}

function digest(value: string) {
  return createHash('sha256').update(value).digest()
}

/** 모델은 표시용 값을 만들지 않는다. 직접 표시와 시간 초과 안내에도 검증한 값만 넣는다. */
function answer(id: string, message: string, evidence: Evidence): Answer {
  const { display, labels } = evidence
  const lines = Object.entries(display).map(([key, value]) => `${labels[key]} ${value}`)
  const parsed = answerSchema.safeParse({
    request_id: id,
    message: [...lines, message].filter(Boolean).join('\n'),
    data: lines.length ? display : null,
  })
  if (parsed.success) return parsed.data
  return { request_id: id, message: '답변 형식을 확인할 수 없어.', data: null }
}

/** 권한을 확인한 요청만 에이전트에 전달한다. 모델에는 서비스 토큰이나 호출자 정보가 들어가지 않는다. */
export function createQuestionsService(
  config: Config,
  model: Model,
  skills: Map<string, Skill>,
  knowledge: Awaited<ReturnType<typeof loadProducts>> & { forSections?: ReturnType<typeof createSearch> },
  onExecution?: OnExecution,
) {
  const credentials = config.callers.map((caller) => ({ caller, hash: digest(caller.token) }))
  const recent = new Map<
    string,
    { fingerprint: Buffer; result: Promise<Answer>; expires: number; documents?: DocumentAccess }
  >()

  async function ask(caller: Caller, question: Question, requestedAt: number, documents?: DocumentAccess) {
    const { message, context, request_id } = question
    const signal = AbortSignal.timeout(config.limits.requestMs)
    const execution = createExecution(
      skills,
      { permissions: caller.permissions, channel: caller.channel },
      message,
      // 모델 호출 중 자정이 지나도 상대 날짜는 요청을 접수한 시점으로 고정한다.
      {
        knowledge: knowledge.forProducts(caller.products),
        searchDocuments: documents?.search,
        requestedAt,
        timeZone: config.timeZone,
        signal,
      },
      config.limits,
      onExecution,
    )
    const { evidence, ...controls } = execution
    try {
      const result = await within(signal, run({ model, message, context, ...controls, signal }))
      // 형식 오류를 수정한 다음 조회 범위를 다시 검사한 결과가 이전 오류보다 우선한다.
      if ('status' in result) {
        if (result.status === 'denied')
          return answer(request_id, '허용된 범위에서 요청한 대상을 조회할 수 없어.', evidence)
        if (result.status === 'needs_input') return answer(request_id, result.question, evidence)
        return answer(request_id, '', evidence)
      }
      if (!evidence.verified.length && evidence.failure) {
        const reason =
          evidence.failure === 'timeout' ? '조회 시간이 초과됐어.' : '조회 결과를 확인할 수 없어.'
        return answer(request_id, reason, evidence)
      }
      if (!canDeliver(result.content, evidence.verified, evidence.dates))
        return answer(request_id, '답변의 근거를 확인할 수 없어.', evidence)
      return checkedAnswer(answer(request_id, result.content, evidence), documents, signal)
    } catch {
      const reason = signal.aborted ? '처리 시간이 지나 답변을 확인하지 못했어.' : '답변을 생성하지 못했어.'
      return answer(request_id, reason, evidence)
    }
  }

  return async ({ authorization, country, body }: Request): Promise<Result> => {
    if (!authorization?.startsWith('Bearer ')) return 401
    const hash = digest(authorization.slice(7))
    const caller = credentials.find((entry) => timingSafeEqual(hash, entry.hash))?.caller
    if (!caller) return 401
    if (country !== config.country || !caller.permissions.includes('assistant.turn.read')) return 403
    const parsed = questionSchema.safeParse(body)
    if (!parsed.success) return 400
    if (parsed.data.message.includes(caller.token)) return 400
    const { channel, user, request_id } = parsed.data
    if (
      channel.type !== caller.channel ||
      channel.organization !== caller.organization ||
      user.id !== caller.user ||
      channel.conversation !== caller.conversation
    )
      return 403

    // 한 프로세스에서 짧은 재전송만 합친다. 동일 ID를 다른 질문이나 다른 권한으로 재사용할 수 없다.
    const now = Date.now()
    for (const [key, entry] of recent) {
      if (entry.expires > now) break
      recent.delete(key)
    }
    const key = JSON.stringify([caller.organization, request_id])
    const fingerprint = digest(JSON.stringify([hash.toString('hex'), parsed.data]))
    const cached = recent.get(key)
    if (cached) {
      if (!cached.fingerprint.equals(fingerprint)) return 409
      if (!cached.documents) return cached.result
      return checkedAnswer(
        await cached.result,
        cached.documents,
        AbortSignal.timeout(config.limits.requestMs),
      )
    }
    if (recent.size >= 1024) return 429
    const documents = caller.knowledgeSections?.length
      ? knowledge.forSections?.(caller.knowledgeSections)
      : undefined
    const result = ask(caller, parsed.data, now, documents)
    recent.set(key, { fingerprint, result, expires: now + config.limits.requestMs * 2, documents })
    return result
  }
}
