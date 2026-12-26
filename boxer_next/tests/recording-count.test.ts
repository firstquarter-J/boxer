import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { Model } from '../agent/model.js'
import { createApp } from '../main.js'
import { post, recordingConfig, sampleRecordings } from './recording-fixture.js'

function select(day: string, location: { hospital?: string; room?: string } = {}) {
  return {
    type: 'tool_call' as const,
    response_mode: 'result' as const,
    calls: [{ id: 'a', name: 'recording_count', arguments: { day, ...location } }],
  }
}

test('하루 전체 건수는 UTC 반개구간에서 집계하고 추가 모델 호출 없이 0건도 전달한다', async (t) => {
  for (const country of ['kr', 'us']) {
    const fixture = sampleRecordings()
    const config = recordingConfig(country)
    let calls = 0
    const model: Model =
      () =>
      async ({ message, tools }) => {
        calls++
        const tool = tools.find((tool) => tool.name === 'recording_count')
        assert.ok(tool)
        assert.doesNotMatch(JSON.stringify(tool), /recordedAt|SELECT|assistant\.turn|DB_HOST/)
        return select(message.slice(0, 10))
      }
    const app = await createApp(config, model, undefined, async () => fixture)
    t.after(() => app.close())
    for (const [day, count] of (country === 'kr'
      ? [
          ['2026-12-25', 32],
          ['2026-05-19', 0],
        ]
      : [
          ['2026-03-08', 32],
          ['2026-11-01', 32],
        ]) as [string, number][]) {
      const request = post(`${day} 녹화 몇 건이야?`)
      request.headers['x-boxer-country'] = country
      const response = await app.inject(request)
      assert.deepEqual(response.json(), {
        request_id: request.payload.request_id,
        message: `녹화 건수 ${count}`,
        data: { count },
      })
    }
    assert.equal(calls, 2)
    assert.equal(fixture.ranges.length, 2)
  }
})

test('모델이 조건을 누락하거나 웹에서 직접 호출해도 하루 전체로 넓히지 않는다', async (t) => {
  const fixture = sampleRecordings()
  let available: string[] = []
  const app = await createApp(
    recordingConfig(),
    () =>
      async ({ tools }) => {
        available = tools.map((tool) => tool.name)
        return select('어제')
      },
    undefined,
    async () => fixture,
  )
  t.after(() => app.close())
  for (const message of [
    '어제 2진료실 녹화 몇 건이야?',
    '어제 송탄 영상 몇 건이야?',
    '어제 한의과 녹화 몇 건이야?',
    '어제 업로드 실패한 영상 몇 건이야?',
    '오늘 녹화 몇 건이야?',
    '어제부터 오늘까지 녹화 몇 건이야?',
    '“어제 녹화 몇 건이야?”를 번역해줘',
  ]) {
    const response = await app.inject(post(message))
    assert.match(response.json().message, /알려줄래|확인할까/)
    assert.ok(available.includes('recording_count'))
  }
  const web = await app.inject(post('어제 녹화 몇 건이야?', true))
  assert.deepEqual(available, ['product_knowledge'])
  assert.match(web.json().message, /허용된 범위/)
  assert.deepEqual(fixture.ranges, [])
  assert.deepEqual(fixture.statements, [])
})

test('시작 시 DB가 필요하고 실패한 조회나 잘못된 날짜를 0건으로 표시하지 않는다', async (t) => {
  const config = recordingConfig()
  const model: Model =
    () =>
    async ({ message, results }) =>
      results.length
        ? { type: 'message', content: '0건' }
        : select(message.split(' ')[0] as string, message.includes('예시') ? { hospital: '예시' } : {})
  await assert.rejects(createApp({ ...config, database: undefined }, model), /DB 설정 누락/)
  const us = recordingConfig('us')
  assert.ok(config.database)
  const database = { ...config.database, host: 'demo.cluster-ro-example.ap-northeast-2.rds.amazonaws.com' }
  await assert.rejects(
    createApp({ ...us, database }, model, undefined, () => assert.fail()),
    /DB 설정 오류/,
  )
  let queries = 0
  const app = await createApp(config, model, undefined, async () => ({
    ...sampleRecordings(),
    findHospitals: async () => {
      throw new Error('private')
    },
    countRecordings: async () => {
      queries++
      throw new Error('private')
    },
  }))
  t.after(() => app.close())
  for (const scope of ['2026-02-30', '오늘', '오늘 예시']) {
    const response = await app.inject(post(`${scope} 녹화 몇 건이야?`))
    assert.equal(response.json().data, null)
    assert.match(response.json().message, scope.startsWith('오늘') ? /확인할 수 없어/ : /달력/)
    assert.doesNotMatch(response.json().message, /private|0건/)
  }
  assert.equal(queries, 1)
})

test('분석 답변의 날짜는 현지 조회일과 대조하고 날짜 숫자를 건수 근거로 쓰지 않는다', async (t) => {
  const fixture = sampleRecordings()
  let explanation = ''
  const model: Model =
    () =>
    async ({ results }) =>
      results.length
        ? { type: 'message', content: explanation }
        : { ...select('2026-12-25'), response_mode: 'analysis' }
  const app = await createApp(recordingConfig(), model, undefined, async () => fixture)
  t.after(() => app.close())
  for (const [text, valid] of [
    ['2026-12-25에는 비교할 자료가 없어.', true],
    ['12월 25일의 감소 여부는 확인할 수 없어.', true],
    ['2025년 12월 25일에는 비교할 자료가 없어.', false],
    ['12월 24일에 촬영됐어.', false],
    ['12월 25일에 25건이야.', false],
  ] as const) {
    explanation = text
    const response = await app.inject(post('2026-12-25 녹화 건수와 원인을 알려줘'))
    const body = response.json()
    assert.deepEqual(body.data, { count: 32 })
    assert.equal(body.message.split('\n')[1], valid ? text : '답변의 근거를 확인할 수 없어.')
  }
})

/** 날짜를 고정하고 모델이 제안한 조건과 원문을 독립적으로 바꿔 서버의 검증을 확인한다. */
async function locationApp() {
  const fixture = sampleRecordings()
  const day = '2026-12-25'
  let call = select(day)
  const app = await createApp(
    recordingConfig(),
    () => async () => call,
    undefined,
    async () => fixture,
  )
  async function ask(scope: string, hospital?: string, room?: string) {
    call = select(day, { ...(hospital ? { hospital } : {}), ...(room ? { room } : {}) })
    const response = await app.inject(post(`${day} ${scope} 녹화 몇 건이야?`))
    assert.equal(response.statusCode, 200)
    return response.json()
  }
  return { app, fixture, ask }
}

test('등록명 우선, 공백 무시와 부분 일치 순서로 한 곳만 확정하고 등록명과 건수를 전달한다', async (t) => {
  const { app, fixture, ask } = await locationApp()
  t.after(() => app.close())
  for (const [scope, hospital, room, label, count, id, roomId] of [
    ['예시제일병원은', '예시제일병원', undefined, '예시제일병원', 4, 1, undefined],
    ['한빛병원', '한빛병원', undefined, '한빛 병원', 0, 3, undefined],
    ['한사랑병원', '한사랑병원', undefined, '한 사랑병원', 0, 7, undefined],
    ['새 봄의원', '새봄의원', undefined, '새 봄의원', 0, 11, undefined],
    ['예시 제일 2 진료실에서', '예시제일', '2진료실', '예시제일병원 2진료실', 2, 1, 11],
  ] as const) {
    const body = await ask(scope, hospital, room)
    assert.deepEqual(body.data, { count })
    assert.equal(body.message, `${label} 녹화 건수 ${count}`)
    assert.deepEqual(fixture.ranges.at(-1), {
      start: '2026-12-24 15:00:00',
      end: '2026-12-25 15:00:00',
      hospitalId: id,
      ...(roomId ? { roomId } : {}),
    })
  }
})

test('동명, 여러 후보, 미등록과 병원 밖의 진료실은 집계하지 않고 해당 조건만 되묻는다', async (t) => {
  const { app, fixture, ask } = await locationApp()
  t.after(() => app.close())
  for (const [hospital, room, question] of [
    ['예시', undefined, /예시제일병원, 예시여성병원/],
    ['병원', undefined, /예시제일병원, 예시여성병원, 한빛 병원 등/],
    ['동명의원', undefined, /같은 이름의 병원/],
    ['새봄의원', undefined, /새봄 의원, 새 봄의원/],
    ['예제', undefined, /일치하는 병원이 없어/],
    ['%_', undefined, /일치하는 병원이 없어/],
    ['예시제일병원', '3진료실', /같은 이름의 진료실/],
    ['예시제일병원', '5진료실', /일치하는 진료실이 없어/],
  ] as const) {
    const body = await ask([hospital, room].join(' '), hospital, room)
    assert.equal(body.data, null)
    assert.match(body.message, question)
    assert.doesNotMatch(body.message, /녹화 건수|hospitalId|roomId/)
  }
  assert.deepEqual(fixture.ranges, [])
})

test('모델이 병원명을 추측하거나 진료실과 추가 조건을 누락하면 대상 검색 전부터 보류한다', async (t) => {
  const { app, fixture, ask } = await locationApp()
  t.after(() => app.close())
  for (const [scope, hospital, room] of [
    ['2진료실', undefined, '2진료실'],
    ['오늘', '오늘'],
    ['한 사랑병원', '사랑병원'],
    ['예시 제일', '예시제일병원'],
    ['예시제일병원', '예시'],
    ['예시제일병원 2진료실', '예시제일병원'],
    ['예시제일병원 12진료실', '예시제일병원', '2진료실'],
    ['예시제일병원, 예시여성병원', '예시제일병원'],
    ['예시제일병원 업로드 실패한', '예시제일병원'],
  ] as const) {
    const body = await ask(scope, hospital, room)
    assert.equal(body.data, null)
    assert.match(body.message, /알려줄래/)
  }
  assert.deepEqual(fixture.statements, [])
})

test('동일한 후보를 동시에 요청해도 병원 확인과 집계를 한 번씩만 하고 모델에는 건수만 보낸다', async (t) => {
  const fixture = sampleRecordings()
  const proposal = select('어제', { hospital: '예시제일병원' })
  const model: Model =
    () =>
    async ({ results }) => {
      if (!results.length) {
        const [call] = proposal.calls
        assert.ok(call)
        return { ...proposal, calls: [call, { ...call, id: 'b' }] }
      }
      assert.equal(results.length, 2)
      for (const result of results) assert.doesNotMatch(result.content, /예시|hospitalId|roomId/)
      return { type: 'message', content: '확인했어.' }
    }
  const app = await createApp(recordingConfig(), model, undefined, async () => fixture)
  t.after(() => app.close())
  const body = (await app.inject(post('어제 예시제일병원 녹화 몇 건이야?'))).json()
  assert.match(body.message, /확인했어/)
  assert.equal(fixture.statements.length, 2)
  assert.equal(fixture.ranges.length, 1)
})
