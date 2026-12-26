import { z } from 'zod'
import type { Model, ModelReply, Tool, ToolResult } from '../../agent/model.js'
import { postModelJson } from './client.js'

// 추론 서명과 공급자별 부가 필드는 다음 요청에서 그대로 돌려줘야 한다.
const responseSchema = z.object({
  stop_reason: z.enum(['end_turn', 'tool_use']),
  content: z.array(
    z.discriminatedUnion('type', [
      z.looseObject({ type: z.literal('text'), text: z.string() }),
      z.looseObject({ type: z.enum(['thinking', 'redacted_thinking']) }),
      z.looseObject({
        type: z.literal('tool_use'),
        id: z.string().min(1),
        name: z.string().min(1),
        input: z.record(z.string(), z.unknown()),
      }),
    ]),
  ),
})

/** 첫 조사에서만 공통 답변 방식을 안내한다. 같은 도구를 병렬 호출할 수 있어 필수 여부는 응답 순서로 검증한다. */
function toTool({ name, description, inputSchema, canDisplayResult }: Tool, first: boolean) {
  if (!first) return { name, description, input_schema: inputSchema }
  const properties = inputSchema.properties
  return {
    name,
    description,
    input_schema: {
      ...inputSchema,
      properties: {
        ...(typeof properties === 'object' && properties),
        response_mode: {
          type: 'string',
          // 직접 표시할 필드가 없는 스킬은 짧은 값 하나를 묻는 경우에도 근거 해석이 필요하다.
          enum: canDisplayResult ? ['result', 'analysis'] : ['analysis'],
          description: canDisplayResult
            ? '첫 도구 호출에만 반드시 지정한다. 값만 표시하면 result, 설명이나 분석이 필요하면 analysis.'
            : '이 도구가 첫 호출이면 반드시 analysis를 지정한다. 이후 호출에서는 생략한다.',
        },
      },
    },
  }
}

/** 이전 호출마다 결과가 하나씩 있어야 한다. ID가 누락되거나 중복되면 불완전한 대화를 보내지 않는다. */
function toToolResults(pending: string[], results: ToolResult[]) {
  if (results.length !== pending.length) throw new Error('도구 호출과 결과 수가 일치하지 않아.')
  const byId = new Map(results.map((result) => [result.id, result]))
  return pending.map((id) => {
    const result = byId.get(id)
    if (!result) throw new Error('도구 호출에 대응하는 결과가 없어.')
    return { type: 'tool_result', tool_use_id: id, content: result.content, is_error: result.isError }
  })
}

/** 응답 전체를 확인한 뒤 정상 종료된 답변과 도구 호출만 반환한다. 중간 안내와 추론 내용은 사용자에게 보내지 않는다. */
function toReply(response: z.infer<typeof responseSchema>, first: boolean, tools: Tool[]): ModelReply {
  const blocks = response.content.filter((block) => block.type === 'tool_use')
  if (response.stop_reason === 'end_turn') {
    const content = response.content
      .filter((block) => block.type === 'text')
      .map((block) => block.text)
      .join('\n')
      .trim()
    if (!content || blocks.length) throw new Error('모델 답변이 완결되지 않았어.')
    return { type: 'message', content }
  }

  if (!blocks.length || new Set(blocks.map((block) => block.id)).size !== blocks.length) {
    throw new Error('도구 호출 ID를 확인할 수 없어.')
  }
  const reply: Extract<ModelReply, { type: 'tool_call' }> = { type: 'tool_call', calls: [] }
  for (const block of blocks) {
    if (!tools.some((tool) => tool.name === block.name)) throw new Error('허용되지 않은 도구 호출이야.')
    // 공급자 원본 input은 보존하고 실행 인자에서만 공통 필드를 제외한다.
    const { response_mode, ...args } = block.input
    if (first && !reply.calls.length) {
      if (response_mode !== 'result' && response_mode !== 'analysis') {
        throw new Error('답변 방식이 올바르지 않아.')
      }
      reply.response_mode = response_mode
    } else if (response_mode !== undefined) {
      throw new Error('추가 호출에 답변 방식을 지정할 수 없어.')
    }
    reply.calls.push({ id: block.id, name: block.name, arguments: args })
  }
  return reply
}

/** 모델 설정은 공유하되 질문마다 새 대화를 만든다. 다른 요청의 근거와 추론 블록은 섞이지 않는다. */
export function createAnthropicModel(apiKey: string, request: typeof fetch = fetch): Model {
  return () => {
    const history: { role: 'user' | 'assistant'; content: string | unknown[] }[] = []
    let pending: string[] = []

    return async ({ system, message, tools, results, signal }) => {
      const first = history.length === 0
      const toolResults = toToolResults(pending, results)
      const user = { role: 'user' as const, content: first ? message : toolResults }
      const body = await postModelJson(
        request,
        'https://api.anthropic.com/v1/messages',
        { 'x-api-key': apiKey, 'anthropic-version': '2023-06-01' },
        {
          model: 'claude-sonnet-5-5',
          max_tokens: 2048,
          output_config: { effort: 'medium' },
          system,
          messages: [...history, user],
          tools: tools.map((tool) => toTool(tool, first)),
        },
        signal,
      )

      // max_tokens 등으로 잘린 응답은 일부 도구 인자가 온전해 보여도 실행하지 않는다.
      const parsed = responseSchema.safeParse(body)
      if (!parsed.success) throw new Error('모델 응답이 올바르게 완료되지 않았어.')
      const reply = toReply(parsed.data, first, tools)
      if (reply.type === 'tool_call') {
        history.push(user, { role: 'assistant', content: parsed.data.content })
        pending = reply.calls.map((call) => call.id)
      }
      return reply
    }
  }
}
