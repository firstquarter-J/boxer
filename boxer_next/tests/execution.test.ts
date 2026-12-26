import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate, setTimeout } from 'node:timers/promises'
import { z } from 'zod'
import type { ModelReply, ModelTurn } from '../agent/model.js'
import { run } from '../agent/run.js'
import { createExecution, within } from '../api/execute-skill.js'
import type { Caller } from '../config.js'
import type { Skill } from '../skills/contract.js'

const caller: Caller = {
  token: 't'.repeat(32),
  user: 'user',
  organization: 'demo',
  channel: 'web',
  conversation: 'room',
  permissions: ['count.read'],
  products: [],
}
const input = z.strictObject({ id: z.number().int() })

function countResult(count: number) {
  return { status: 'success' as const, data: { count }, sources: ['합성 집계'], error: null }
}

const calls = (...ids: number[]) =>
  ids.map((id, index) => ({ id: `${id}-${index}`, name: 'count', arguments: { id } }))

/** resolve가 없는 집계 스킬로 입력 검증부터 실행 한도와 모델 재호출까지 확인한다. */
function setup(execute: Skill['execute'], maxExecutions = 4, signal = new AbortController().signal) {
  const definition: Skill['definition'] = {
    name: 'count',
    description: '건수 조회',
    mode: 'agent',
    permissions: ['count.read'],
    input,
    data: z.strictObject({ count: z.number().int() }),
    display_fields: { count: '건수' },
  }
  const skills = new Map<string, Skill>([
    ['count', { execute, definition }],
    ['direct', { execute, definition: { ...definition, name: 'direct', mode: 'direct' } }],
    ['private', { execute, definition: { ...definition, name: 'private', permissions: ['other'] } }],
  ])
  const message = '항목별 건수 알려줘'
  const knowledge = {
    hasProducts: false,
    read: assert.fail,
    findIds: assert.fail,
    mentionedIds: assert.fail,
  }
  const limits = { skillMs: 5, requestMs: 5000, maxExecutions, maxRounds: 2 }
  const execution = createExecution(skills, caller, message, { signal, knowledge }, limits)
  return { ...execution, signal, message, context: [] }
}

test('5건 중 3건을 병렬 실행하고 실패와 시간 초과도 다음 라운드에서 재사용한다', async () => {
  const started: number[] = []
  const query = setup(async (args) => {
    const { id } = input.parse(args)
    started.push(id)
    if (id === 2) throw new Error('내부 오류')
    if (id === 3) return setTimeout(30, countResult(999))
    // 첫 조회가 끝나기 전에 중복을 제외한 세 조회가 모두 시작돼야 한다.
    await Promise.resolve()
    return countResult(started.length)
  })
  let turn = 0
  const modelTurn: ModelTurn = async ({ results, tools }) => {
    turn++
    if (turn === 1) return { type: 'tool_call', response_mode: 'analysis', calls: calls(1, 2, 3, 1, 3) }
    const statuses = results.map((result) => JSON.parse(result.content).status)
    assert.doesNotMatch(JSON.stringify(results), /내부 오류|999/)
    if (turn === 2) {
      assert.equal(tools.length, 1)
      assert.deepEqual(statuses, ['success', 'failed', 'timeout', 'success', 'timeout'])
      const errors = results.map((result) => result.isError)
      assert.deepEqual(errors, [false, true, true, false, true])
      assert.equal(JSON.parse(results[0]?.content ?? '').data.count, 3)
      return { type: 'tool_call', calls: calls(2, 3) }
    }
    assert.deepEqual(statuses, ['failed', 'timeout'])
    assert.deepEqual(tools, [])
    return { type: 'message', content: '일부 미확인' }
  }
  await run({ ...query, model: () => modelTurn })
  assert.equal(turn, 3)
  assert.deepEqual(started, [1, 2, 3])
})

test('조사 라운드가 남아도 실제 실행 한도에 도달하면 추가 호출을 차단한다', async () => {
  let executions = 0
  const query = setup(async () => countResult(++executions), 1)
  const statuses = await Promise.all(
    [1, 2].map(async (id) => (await query.executeSkill('count', { id })).status),
  )
  assert.deepEqual(statuses, ['success', 'limit'])
  assert.equal(executions, 1)
  assert.equal(query.canInvestigate(1), false)
})

test('result로 요청한 0건은 모델을 다시 호출하지 않고 표시한다', async () => {
  let turns = 0
  const answer = await run({
    ...setup(async () => countResult(0)),
    model: () => async () => {
      assert.equal(++turns, 1)
      return { type: 'tool_call', response_mode: 'result', calls: calls(1) }
    },
  })
  assert.deepEqual(answer, { status: 'result', display: { count: 0 } })
})

test('전용 작업과 권한 없는 조회를 숨기고 권한이나 입력이 잘못되면 실행을 막는다', async () => {
  let executions = 0
  const query = setup(async () => countResult(++executions))
  const names = query.availableSkills.map((tool) => tool.name)
  assert.deepEqual(names, ['count'])
  for (const name of ['direct', 'private']) {
    assert.equal((await query.executeSkill(name, { id: 1 })).status, 'denied')
  }
  assert.equal((await query.executeSkill('count', {})).status, 'needs_input')
  assert.equal((await query.executeSkill('count', { id: 'x' })).status, 'invalid')
  assert.equal(executions, 0)
})

test('전체 시간 초과 후 도착한 모델 응답으로 조회를 시작하지 않는다', async () => {
  const controller = new AbortController()
  const reply = Promise.withResolvers<ModelReply>()
  let executions = 0
  const query = setup(async () => countResult(++executions), 4, controller.signal)
  const answer = within(query.signal, run({ ...query, model: () => () => reply.promise }))
  controller.abort(new DOMException('시간 초과', 'TimeoutError'))
  await assert.rejects(answer, { name: 'TimeoutError' })
  reply.resolve({ type: 'tool_call', response_mode: 'analysis', calls: calls(1) })
  await setImmediate()
  assert.equal(executions, 0)
})
