import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { setTimeout } from 'node:timers/promises'
import type { Model } from '../agent/model.js'
import { readConfig } from '../config.js'
import { createApp } from '../main.js'

const token = randomUUID()
const caller = {
  token,
  user: 'tester',
  channel: 'web' as const,
  organization: 'demo',
  conversation: 'c1',
  products: ['mommybox'],
  permissions: ['assistant.turn.read'],
}
const env = {
  BOXER_DEPLOYMENT: 'company',
  BOXER_COMPANY_COUNTRY: 'kr',
  BOXER_COMPANY_TIMEZONE: 'Asia/Seoul',
  BOXER_ENABLED_SKILLS: 'product_knowledge',
  BOXER_CALLERS_JSON: JSON.stringify([caller]),
}
const headers = { authorization: `Bearer ${token}`, 'x-boxer-country': 'kr' }
const post = (message = '마미박스가 뭐야?') => ({
  method: 'POST' as const,
  url: '/questions',
  headers,
  payload: {
    request_id: randomUUID(),
    user: { id: caller.user },
    channel: { type: 'web', organization: 'demo', conversation: 'c1' },
    message,
    context: [],
  },
})

test('회사 설정과 호출 범위가 다르면 외부 호출 전에 차단한다', async (t) => {
  assert.throws(() => readConfig({ ...env, BOXER_COMPANY_COUNTRY: undefined }))
  assert.throws(() => readConfig({ ...env, BOXER_COMPANY_TIMEZONE: 'UTC' }))
  assert.throws(() =>
    readConfig({ ...env, BOXER_COMPANY_COUNTRY: 'us', BOXER_COMPANY_TIMEZONE: 'America/Los_Angeles' }),
  )
  const config = readConfig(env)
  const denied = randomUUID()
  config.callers.push({ ...caller, token: denied, permissions: [] })
  let calls = 0
  const app = await createApp(config, () => async () => {
    calls++
    return { type: 'message', content: '실행 금지' }
  })
  t.after(() => app.close())
  for (const auth of [
    { ...headers, 'x-boxer-country': 'us' },
    { authorization: headers.authorization },
    { ...headers, authorization: `Bearer ${denied}` },
  ]) {
    const response = await app.inject({ ...post(), headers: auth })
    assert.equal(response.statusCode, 403)
    assert.match(String(response.headers['content-type']), /application\/problem\+json/)
  }
  const request = post()
  assert.equal(
    (await app.inject({ ...request, payload: { ...request.payload, context: ['임의 문맥'] } })).statusCode,
    400,
  )
  assert.equal((await app.inject(post(`Bearer ${token}`))).statusCode, 400)
  assert.equal(calls, 0)
})

test('잘못된 대상과 누락은 실행하지 않고, 형식 오류를 고친 뒤에는 확정된 문서 한 번만 조회한다', async (t) => {
  let candidate: Record<string, unknown> = { product: '마미박스' }
  const executions: unknown[] = []
  const model: Model =
    () =>
    async ({ results }) => {
      if (results.some((result) => !result.isError))
        return { type: 'message', content: '초음파 영상을 녹화하는 장비야.' }
      return {
        type: 'tool_call',
        response_mode: results.length ? undefined : 'analysis',
        calls: [
          {
            id: 'call',
            name: 'product_knowledge',
            arguments: results.length ? { product: 'MommyBox' } : candidate,
          },
        ],
      }
    }
  const app = await createApp(readConfig(env), model, (_, args) => executions.push(args))
  t.after(() => app.close())
  for (const message of ['이 제품이 뭐야?', '마미박스프로가 뭐야?']) {
    assert.match((await app.inject(post(message))).json().message, /이름/)
  }
  candidate = { product: 'other' }
  assert.match((await app.inject(post())).json().message, /허용/)
  candidate = {}
  assert.match((await app.inject(post())).json().message, /대상/)
  assert.deepEqual(executions, [])
  candidate = { product: 42 }
  assert.match((await app.inject(post('이 제품이 뭐야?'))).json().message, /이름/)
  assert.match((await app.inject(post('마미박스에서는 뭘 할 수 있어?'))).json().message, /초음파/)
  assert.deepEqual(executions, [{ documentId: 'mommybox' }])
})

test('원문과 검증되지 않은 답변, 전체 시간 초과 뒤 도착한 답변을 내보내지 않는다', async (t) => {
  let reply = ''
  const config = readConfig(env)
  const app = await createApp(config, () => async ({ results }) => {
    if (!results.length)
      return {
        type: 'tool_call',
        response_mode: 'analysis',
        calls: [{ id: 'call', name: 'product_knowledge', arguments: { product: '마미박스' } }],
      }
    if (reply === 'late') await setTimeout(60)
    const content = results[0]?.content ?? ''
    if (reply === 'copy')
      return {
        type: 'message',
        content: `확인한 내용이야.\n- ${JSON.parse(content).data.facts.join('\n- ')}`,
      }
    return { type: 'message', content: reply || content }
  })
  t.after(() => app.close())
  for (reply of ['', 'copy', '녹화 시간은 345분이야.', 'SSH 접속에 성공했어.', 'https://example.invalid']) {
    const answer = (await app.inject(post())).json()
    assert.equal(answer.data, null)
    assert.match(answer.message, /근거를 확인할 수 없어/)
  }
  reply = 'late'
  config.limits.requestMs = 15
  const request = post()
  const timeout = (await app.inject(request)).json()
  assert.match(timeout.message, /시간/)
  assert.equal(timeout.data, null)
})
