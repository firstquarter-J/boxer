import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createAnthropicModel } from '../integrations/llm/anthropic.js'

const name = 'product_knowledge'
const inputSchema = { type: 'object', properties: { product: { type: 'string' } }, required: ['product'] }
const question = {
  system: '제품 문서로 답해.',
  message: '두 제품의 특징과 사용법은?',
  tools: [
    { name, description: '제품 설명', inputSchema, canDisplayResult: false },
    { name: 'manual', description: '항목 개수', inputSchema, canDisplayResult: true },
  ],
  signal: new AbortController().signal,
  results: [],
}
const first = { type: 'tool_use', id: 'a', name, input: { product: 'A', response_mode: 'analysis' } }
const second = { type: 'tool_use', id: 'b', name: 'manual', input: { product: 'A' } }
const third = { type: 'tool_use', id: 'c', name, input: { product: 'B' } }

test('병렬 조회와 추가 조사에서 답변 방식은 한 번만 분리하고 추론과 호출별 결과를 보존한다', async () => {
  const initial = [
    { type: 'thinking', thinking: '비교', signature: 'signature' },
    { type: 'text', text: '조회 중' },
    first,
    second,
  ]
  const replies = [
    { stop_reason: 'tool_use', content: initial },
    { stop_reason: 'tool_use', content: [third] },
    { stop_reason: 'end_turn', content: [{ type: 'text', text: '비교 완료' }] },
  ]
  let body = ''
  const turn = createAnthropicModel('test', async (_, init) => {
    body = String(init?.body)
    return Response.json(replies.shift())
  })()

  assert.deepEqual(await turn(question), {
    type: 'tool_call',
    response_mode: 'analysis',
    calls: [
      { id: 'a', name, arguments: { product: 'A' } },
      { id: 'b', name: 'manual', arguments: { product: 'A' } },
    ],
  })
  const schema = JSON.parse(body).tools[0].input_schema
  assert.deepEqual(schema.properties.response_mode.enum, ['analysis'])
  assert.deepEqual(JSON.parse(body).tools[1].input_schema.properties.response_mode.enum, [
    'result',
    'analysis',
  ])
  assert.deepEqual(schema.required, ['product'])
  // 병렬 조회가 요청과 반대 순서로 끝나도 실패한 조회의 ID와 내용이 뒤바뀌지 않아야 한다.
  const results = [
    { id: 'b', content: '조회 실패', isError: true },
    { id: 'a', content: '첫 근거', isError: false },
  ]
  assert.deepEqual(await turn({ ...question, results }), {
    type: 'tool_call',
    calls: [{ id: 'c', name, arguments: { product: 'B' } }],
  })
  assert.equal(JSON.parse(body).tools[0].input_schema.properties.response_mode, undefined)
  await turn({ ...question, results: [{ id: 'c', content: '추가 근거', isError: false }] })
  assert.deepEqual(JSON.parse(body).messages, [
    { role: 'user', content: question.message },
    { role: 'assistant', content: initial },
    {
      role: 'user',
      content: [
        { type: 'tool_result', tool_use_id: 'a', content: '첫 근거', is_error: false },
        { type: 'tool_result', tool_use_id: 'b', content: '조회 실패', is_error: true },
      ],
    },
    { role: 'assistant', content: [third] },
    {
      role: 'user',
      content: [{ type: 'tool_result', tool_use_id: 'c', content: '추가 근거', is_error: false }],
    },
  ])
})

for (const [reason, stop_reason, content] of [
  ['토큰 한도 도달', 'max_tokens', [first]],
  ['답변 방식 누락', 'tool_use', [second]],
  ['답변 방식 중복', 'tool_use', [first, { ...first, id: 'b' }]],
  ['허용되지 않은 도구 요청', 'tool_use', [{ ...first, name: 'not_available' }]],
  ['호출 ID 중복', 'tool_use', [first, { ...second, id: 'a' }]],
] as const) {
  test(`${reason} 시 도구 호출을 거부한다`, async () => {
    const turn = createAnthropicModel('test', async () => Response.json({ stop_reason, content }))()
    await assert.rejects(turn(question))
  })
}

test('공급자의 오류 본문은 외부로 전달하지 않는다', async () => {
  const turn = createAnthropicModel('test', async () => new Response('private-body', { status: 403 }))()
  await assert.rejects(turn(question), (error: Error) => {
    assert.match(error.message, /403/)
    assert.doesNotMatch(error.message, /private-body/)
    return true
  })
})
