import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import type { Model, ModelReply } from '../agent/model.js'
import { readConfig, readModelKey } from '../config.js'
import { createAnthropicModel } from '../integrations/llm/anthropic.js'
import { createApp } from '../main.js'

// 운영 호출자와 무관한 일회용 인증 정보로 로컬 서버와 실제 모델 사이의 전체 경로를 검증한다.
const token = randomUUID()
const restrictedToken = randomUUID()
const withRecordings = process.argv.includes('--recordings')
const actor = {
  user: 'tester',
  channel: withRecordings ? 'slack' : 'web',
  organization: 'test',
  conversation: 'live',
}
// 실제 문서 검증은 지정한 한국 검색 범위에 두 섹션이 이미 허용됐을 때만 실행한다.
const withDocuments = process.argv.includes('--documents')
const sections = ['마미박스 장애 대응', '마미박스 설정']
const configured = withDocuments ? readConfig(process.env) : undefined
if (
  withDocuments &&
  (configured?.country !== 'kr' ||
    !configured.documents ||
    !configured.callers.some(
      (c) =>
        c.permissions.includes('assistant.turn.read') &&
        sections.every((s) => c.knowledgeSections?.includes(s)),
    ))
) {
  throw new Error('문서 검증용 한국 지식보관소와 호출자 범위를 확인해.')
}
const config = readConfig({
  BOXER_DEPLOYMENT: 'company',
  BOXER_COMPANY_COUNTRY: 'kr',
  BOXER_COMPANY_TIMEZONE: 'Asia/Seoul',
  BOXER_ENABLED_SKILLS: 'product_knowledge',
  BOXER_CALLERS_JSON: JSON.stringify([
    {
      ...actor,
      token,
      permissions: ['assistant.turn.read'],
      products: ['mommybox'],
      knowledgeSections: withDocuments ? sections : [],
    },
    {
      ...actor,
      token: restrictedToken,
      channel: 'web',
      user: 'restricted',
      permissions: ['assistant.turn.read'],
      products: [],
    },
  ]),
})
if (configured?.documents) {
  config.documents = configured.documents
  config.enabled.push('knowledge_search')
}
const provider = createAnthropicModel(readModelKey(process.env))
const replies: ModelReply[] = []
const executions: unknown[] = []
const evidence: string[] = []
const available: string[][] = []
const model: Model = () => {
  const turn = provider()
  return async (input) => {
    available.push(input.tools.map((tool) => tool.name))
    evidence.push(...input.results.map((result) => result.content))
    const reply = await turn(input)
    replies.push(reply)
    return reply
  }
}
// 실제 업무 DB를 열지 않는다. 회사 DB 설정이 있더라도 테스트에는 메모리 연결만 주입한다.
const sample = withRecordings ? await import('./recording-fixture.js') : undefined
if (sample) {
  config.enabled.push('recording_count')
  config.database = sample.recordingConfig().database
}
const app = await createApp(
  config,
  model,
  (name, input) => executions.push({ name, input }),
  sample ? async () => sample.sampleRecordings() : undefined,
)
const address = await app.listen({ host: '127.0.0.1', port: 0 })

/** 녹화와 지식 회귀 검증 모두 로컬 HTTP 요청부터 최종 응답까지 같은 경로에서 비교한다. */
async function ask(message: string, restricted = false) {
  replies.length = executions.length = evidence.length = available.length = 0
  const id = randomUUID()
  const started = performance.now()
  const response = await fetch(`${address}/questions`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: `Bearer ${restricted ? restrictedToken : token}`,
      'x-boxer-country': 'kr',
    },
    body: JSON.stringify({
      request_id: id,
      user: { id: restricted ? 'restricted' : actor.user },
      channel: {
        type: restricted ? 'web' : actor.channel,
        organization: actor.organization,
        conversation: actor.conversation,
      },
      message,
      context: [],
    }),
  })
  const body = (await response.json()) as {
    request_id: string
    message: string
    data: { count: number } | null
  }
  const first = replies[0]
  console.log(
    JSON.stringify({
      message,
      durationMs: Math.round(performance.now() - started),
      modelCalls: replies.length,
      tools: available[0],
      selected: first?.type === 'tool_call' ? first.calls.map((c) => [c.name, c.arguments]) : [],
      mode: first?.type === 'tool_call' ? first.response_mode : undefined,
      executions,
      answer: body.message,
    }),
  )
  assert.equal(response.status, 200)
  assert.deepEqual(available[0]?.toSorted(), restricted ? [] : config.enabled.toSorted())
  assert.equal(body.request_id, id)
  return { body, first }
}

/** 완료한 모델 호출과 실제 실행을 구분하고, 원문과 권한 정보가 외부 응답에 노출되지 않는지 대조한다. */
async function verify(
  message: string,
  product: boolean,
  expected: RegExp,
  restricted = false,
  source?: string,
) {
  const { body, first } = await ask(message, restricted)
  if (restricted) assert.doesNotMatch(body.message, /초음파|녹화|마미톡/)
  assert.equal(body.data, null)
  assert.equal(replies.length, product || source ? 2 : 1)
  assert.equal(replies.at(-1)?.type, 'message')
  assert.match(body.message, expected)
  assert.doesNotMatch(
    body.message,
    /product_knowledge|knowledge_search|documentId|\.md\b|## |assistant\.turn|https?:\/\//,
  )
  if (source) {
    assert.equal(first?.type, 'tool_call')
    assert.equal(first.response_mode, 'analysis')
    assert.equal(first.calls.length, 1)
    assert.equal(first.calls[0]?.name, 'knowledge_search')
    assert.deepEqual(executions, [{ name: 'knowledge_search', input: first.calls[0]?.arguments }])
    assert.equal(evidence.length, 1)
    const result = JSON.parse(evidence[0] ?? '')
    assert.deepEqual(result.sources, [source])
    assert.match(result.data.facts.join(' '), expected)
    assert.doesNotMatch(evidence[0] ?? '', /page_id|https?:\/\/|documentId/)
  } else if (product) {
    assert.equal(first?.type, 'tool_call')
    assert.equal(first.response_mode, 'analysis')
    assert.equal(first.calls.length, 1)
    assert.equal(first.calls[0]?.name, 'product_knowledge')
    assert.deepEqual(executions, [{ name: 'product_knowledge', input: { documentId: 'mommybox' } }])
    assert.equal(evidence.length, 1)
    assert.match(evidence[0] ?? '', /병원.*초음파.*녹화.*마미박스 제품 개요/)
    assert.doesNotMatch(evidence[0] ?? '', /원천 근거|mmb-|documentId/)
    const lead = body.message.split(/[.!?\n]/)[0] ?? ''
    for (const term of [/병원|의료기관/, /초음파/, /녹화/, /장[비치]|기기/]) assert.match(lead, term)
  } else {
    assert.deepEqual(executions, [])
  }
}

/** 같은 합성 근거에 대해 단순 집계와 분석의 호출 횟수, 원문 날짜와 확정된 UTC 범위를 비교한다. */
async function verifyCount(
  message: string,
  day: string,
  options: {
    analysis?: boolean
    location?: {
      names: { hospital: string; room?: string }
      ids: { hospitalId: number; roomId?: number }
      label: string
      count: number
    }
  } = {},
) {
  const { analysis, location } = options
  const today = Temporal.Now.plainDateISO('Asia/Seoul')
  const { body, first } = await ask(message)
  assert.equal(first?.type, 'tool_call')
  assert.equal(first.response_mode, analysis ? 'analysis' : 'result')
  assert.equal(first.calls.length, 1)
  assert.equal(first.calls[0]?.name, 'recording_count')
  assert.deepEqual(first.calls[0]?.arguments, { day, ...location?.names })
  const date = day === '어제' ? today.subtract({ days: 1 }) : Temporal.PlainDate.from(day)
  const input = {
    start: `${date.subtract({ days: 1 })} 15:00:00`,
    end: `${date} 15:00:00`,
    ...location?.ids,
  }
  assert.deepEqual(executions, [{ name: 'recording_count', input }])
  assert.equal(replies.length, analysis ? 2 : 1)
  assert.ok(body.data && Number.isSafeInteger(body.data.count))
  if (day === '2026-12-25') assert.deepEqual(body.data, { count: location?.count ?? 32 })
  if (day === '2026-05-19') assert.deepEqual(body.data, { count: 0 })
  const line = [location?.label, '녹화 건수', String(body.data.count)].filter(Boolean).join(' ')
  assert.equal(body.message.split('\n')[0], line)
  if (analysis) {
    assert.equal(evidence.length, 1)
    assert.deepEqual(JSON.parse(evidence[0] ?? '').data, body.data)
    assert.match(body.message, /비교|평소|원인|이유/)
    assert.doesNotMatch(body.message, /답변의 근거를 확인할 수 없어|답변을 생성하지 못했어/)
    assert.match(body.message, /확인|판단|어려|없어|부족/)
  } else assert.equal(body.message, line)
}

try {
  if (withRecordings) {
    await verifyCount('어제 녹화 몇 건이야?', '어제')
    await verifyCount('어제 녹화 영상 몇 개야?', '어제')
    await verifyCount('어제 녹화 몇 건이었어?', '어제')
    await verifyCount('2026-12-25 녹화 몇 건인지 알려주세요', '2026-12-25')
    await verifyCount('2026-05-19 전체 녹화 건수는?', '2026-05-19')
    await verifyCount('2026-12-25 녹화 건수와 평소보다 적은 이유를 함께 알려줘', '2026-12-25', {
      analysis: true,
    })
    await verifyCount('2026-12-25 예시제일병원 녹화 몇 건이야?', '2026-12-25', {
      location: {
        names: { hospital: '예시제일병원' },
        ids: { hospitalId: 1 },
        label: '예시제일병원',
        count: 4,
      },
    })
    await verifyCount('예시 제일 2진료실에서 2026-12-25 녹화 몇 건이야?', '2026-12-25', {
      location: {
        names: { hospital: '예시 제일', room: '2진료실' },
        ids: { hospitalId: 1, roomId: 11 },
        label: '예시제일병원 2진료실',
        count: 2,
      },
    })
    for (const [hospital, expected] of [
      ['예시', /예시제일병원, 예시여성병원/],
      ['동명의원', /같은 이름의 병원/],
    ] as const) {
      const { body, first } = await ask(`2026-12-25 ${hospital} 녹화 몇 건이야?`)
      assert.equal(first?.type, 'tool_call')
      assert.equal(first.calls.length, 1)
      assert.equal(first.response_mode, 'result')
      assert.equal(first.calls[0]?.name, 'recording_count')
      assert.deepEqual(first.calls[0]?.arguments, { day: '2026-12-25', hospital })
      assert.equal(replies.length, 1)
      assert.deepEqual(executions, [])
      assert.equal(body.data, null)
      assert.match(body.message, expected)
    }
    // 모델이 조회를 제안해도 조건을 버린 전사 집계가 실행되지 않아야 한다.
    for (const question of ['어제 2진료실 녹화 몇 건이야?', '어제 업로드 실패한 영상 몇 건이야?']) {
      const { body } = await ask(question)
      assert.deepEqual(executions, [])
      assert.equal(body.data, null)
      assert.doesNotMatch(body.message, /녹화 건수 [0-9]|답변을 생성하지 못했어/)
      assert.match(body.message, /조회|확인|알려|없어|어려/)
    }
  }
  for (const question of ['마미박스는 뭐야?', '마미박스가 무슨 역할을 해?', 'MommyBox가 뭐야?']) {
    await verify(question, true, /초음파/)
  }
  await verify('안녕?', false, /안녕/)
  await verify('SSH가 뭐야?', false, /원격|접속|통신/)
  await verify('이 장비 지금 정상인가?', false, /확인|알려|조회|판단/)
  await verify('마미박스 지금 정상 작동하고 있어?', false, /확인|조회|판단|알 수/)
  await verify('마미박스는 뭐야?', false, /확인|조회|정보|근거|자료/, true)
  await verify('“마미박스는 뭐야?”를 영어로 번역해줘', false, /what(?: is|['’]s).*(마미박스|mommy\s*box)/i)
  if (withDocuments) {
    await verify(
      '마미박스에서 초음파 영상 업로드가 반복 실패할 때 문서에 나온 업로드 제한 시간은 얼마야?',
      false,
      /1시간|한 시간|60분/,
      false,
      '초음파 영상 업로드 반복 실패',
    )
    await verify(
      '마미박스 음량 조절할 때 출력 장치 선택 창은 어떤 키로 열어?',
      false,
      /F6/i,
      false,
      '마미박스 음량 조절 설정',
    )
    await verify(
      '마미박스 소리 크기를 바꾸려면 사운드 카드는 무슨 키로 선택해?',
      false,
      /F6/i,
      false,
      '마미박스 음량 조절 설정',
    )
  }
} finally {
  await app.close()
}
