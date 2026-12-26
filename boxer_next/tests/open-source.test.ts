import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import type { Model } from '../agent/model.js'
import { readConfig } from '../config.js'
import { createAnthropicModel } from '../integrations/llm/anthropic.js'
import { createApp } from '../main.js'

const token = 'publicTestToken0123456789abcdef0123456789'
const channel = { type: 'web', organization: 'demo', conversation: 'c1' }
const config = readConfig({
  BOXER_DEPLOYMENT: 'public',
  BOXER_KNOWLEDGE_DIR: 'tests/fixtures/products',
  BOXER_ENABLED_SKILLS: 'product_knowledge',
  BOXER_CALLERS_JSON: JSON.stringify([
    {
      token,
      user: 'u1',
      organization: 'demo',
      channel: 'web',
      conversation: 'c1',
      permissions: ['assistant.turn.read'],
      products: ['atlas'],
    },
  ]),
})
const question = {
  request_id: 'public-test-1',
  user: { id: 'u1' },
  channel,
  message: '아틀라스는 뭐야?',
  context: [],
}
const headers = { authorization: `Bearer ${token}` }

test('제품 설명은 result를 선택해도 조회 근거로 답변을 작성하고 원문을 노출하지 않는다', async (t) => {
  const requests: string[] = []
  const answer = '아틀라스는 창고의 재고를 관리하는 프로그램이야.'
  const fakeFetch: typeof fetch = async (_url, options) => {
    requests.push(String(options?.body))
    if (requests.length === 1) {
      return Response.json({
        stop_reason: 'tool_use',
        content: [
          { type: 'text', text: '확인해볼게.' },
          {
            type: 'tool_use',
            id: 'call_1',
            name: 'product_knowledge',
            input: { product: '아틀라스', response_mode: 'result' },
          },
        ],
      })
    }
    return Response.json({ stop_reason: 'end_turn', content: [{ type: 'text', text: answer }] })
  }
  const app = await createApp(config, createAnthropicModel('fake', fakeFetch))
  t.after(() => app.close())
  const response = await app.inject({ method: 'POST', url: '/questions', headers, payload: question })

  // 모델 통신만 대체한다. 문서 내용은 도구를 실제로 실행한 뒤에만 모델에 도달해야 한다.
  assert.equal(requests.length, 2)
  const [first, second] = requests.map((body) => JSON.parse(body))
  assert.equal(first.tools.length, 1)
  assert.equal(first.tools[0].name, 'product_knowledge')
  assert.deepEqual(Object.keys(first.tools[0].input_schema.properties).sort(), ['product', 'response_mode'])
  assert.doesNotMatch(requests.join(''), /assistant\.turn\.read|atlas\.md|documentId/)
  assert.ok(requests.every((body) => !body.includes(token)))
  assert.doesNotMatch(JSON.stringify(first), /창고|재고/)
  const [result] = second.messages.at(-1).content
  assert.equal(result.type, 'tool_result')
  assert.equal(result.tool_use_id, 'call_1')
  assert.equal(result.is_error, false)
  assert.match(result.content, /창고.*재고/)
  assert.equal(response.statusCode, 200)
  assert.deepEqual(response.json(), { request_id: question.request_id, message: answer, data: null })
})

test('인증된 범위에서만 같은 요청을 공유하고, 같은 ID에 다른 질문을 보내면 거부한다', async (t) => {
  let calls = 0
  const model: Model = () => async () => {
    calls++
    // 첫 답변이 완성되기 전에 두 번째 요청도 처리할 수 있게 한다.
    await setImmediate()
    return { type: 'message', content: '안녕!' }
  }
  const app = await createApp(config, model)
  t.after(() => app.close())
  const payload = { ...question, message: '안녕' }
  const post = (body = payload, auth = headers) =>
    app.inject({ method: 'POST', url: '/questions', headers: auth, payload: body })

  const [first, duplicate] = await Promise.all([post(), post()])
  assert.equal(first.statusCode, 200)
  assert.equal(duplicate.statusCode, 200)
  assert.equal(first.json().message, '안녕!')
  assert.deepEqual(duplicate.json(), first.json())
  assert.equal((await post({ ...payload, message: '다른 질문' })).statusCode, 409)

  // 처리된 ID를 알고 있어도 권한 검사 없이 이전 답변을 받을 수 없어야 한다.
  assert.equal((await post(payload, { authorization: 'Bearer invalid' })).statusCode, 401)
  for (const forged of [
    { user: { id: 'u2' } },
    { channel: { ...channel, organization: 'other' } },
    { channel: { ...channel, type: 'slack' } },
    { channel: { ...channel, conversation: 'c2' } },
  ]) {
    assert.equal((await post({ ...payload, ...forged })).statusCode, 403)
  }
  assert.equal(calls, 1)
})
