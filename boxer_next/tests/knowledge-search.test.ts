import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { type TestContext, test } from 'node:test'
import type { Model } from '../agent/model.js'
import { createQuestionsService } from '../api/questions/questions.service.js'
import { readConfig } from '../config.js'
import type { Notion } from '../integrations/notion/client.js'
import { loadProducts } from '../knowledge/products.js'
import { createSearch } from '../knowledge/search.js'
import { openStore } from '../knowledge/store.js'
import { syncDocuments } from '../knowledge/sync.js'
import { discoverSkills } from '../skills/registry.js'

async function fixture(t: TestContext) {
  const store = openStore(':memory:')
  t.after(store.close)
  const page = {
    id: 'page',
    title: '창고 입고',
    section: '물류',
    keywords: '창고, 입고',
    edited: 'v1',
    url: 'https://example.invalid',
  }
  const source: Notion = {
    list: async () => [page],
    version: async () => 'v1',
    current: async () => true,
    read: async () => ['입고 화면에서 상품 수량을 입력한다.'],
  }
  const signal = new AbortController().signal
  await syncDocuments(store, source, { root: 'demo', sections: ['물류'] }, signal)
  return { store, source, signal, page, forSections: createSearch(store, source, 'demo') }
}

test('긴 검색어 일부만 일치할 때도 인접한 단계와 단축키가 있는 문단을 선택한다', async (t) => {
  const { store, source, page, signal, forSections } = await fixture(t)
  source.list = async () => [{ ...page, edited: 'v2' }]
  source.read = async () => [
    '창고 작업',
    '상품 선택',
    'F4 키로 확인',
    '안내',
    '규격',
    '설명',
    '상세',
    '입고',
    '상품 선택 키를 반복해서 누른다',
    '후속 작업',
    '작업 종료',
  ]
  await syncDocuments(store, source, { root: 'demo', sections: ['물류'] }, signal)
  const hit = await forSections(['물류']).search('창고 상품 선택 키 단축 버튼 위치 방법', signal)
  assert.ok(hit?.facts.includes('F4 키로 확인'))
})

test('한 질문에서 같은 문서의 두 버전을 사용하면 이전 버전 검증을 생략하지 않는다', async (t) => {
  const { store, source, signal, page, forSections } = await fixture(t)
  const access = forSections(['물류'])
  assert.ok(await access.search('창고 입고', signal))
  source.list = async () => [{ ...page, edited: 'v2' }]
  await syncDocuments(store, source, { root: 'demo', sections: ['물류'] }, signal)
  assert.ok(await access.search('상품 입고', signal))
  assert.equal(await access.revalidate(signal), false)
})

test('허용되지 않은 섹션과 무관한 질문은 제외하고, 동기화 사이에 문서가 이동해도 이전 본문을 쓰지 않는다', async (t) => {
  const { source, signal, page, forSections } = await fixture(t)
  const restricted = forSections(['판매'])
  const allowed = forSections(['물류'])
  const current = t.mock.method(source, 'current')
  assert.equal(await restricted.search('창고 입고', signal), undefined)
  assert.equal(await allowed.search('창고 철거 계약', signal), undefined)
  assert.equal(current.mock.callCount(), 0)
  assert.equal((await allowed.search('창고 입고', signal))?.title, page.title)
  source.version = async () => 'v2'
  source.list = async () => [{ ...page, section: '판매' }]
  assert.equal(await allowed.revalidate(signal), false)
  assert.equal(await allowed.search('창고 입고', signal), undefined)
})

test('문서 권한이 회수되면 같은 요청의 재전송과 답변 작성 중에도 이전 내용을 보내지 않는다', async (t) => {
  const { source, forSections } = await fixture(t)
  const token = randomUUID()
  const caller = {
    user: 'tester',
    token,
    organization: 'demo',
    channel: 'web',
    conversation: 'c1',
    permissions: ['assistant.turn.read'],
    products: [],
    knowledgeSections: ['물류'],
  }
  const config = readConfig({
    BOXER_DEPLOYMENT: 'company',
    BOXER_COMPANY_COUNTRY: 'kr',
    BOXER_COMPANY_TIMEZONE: 'Asia/Seoul',
    BOXER_CALLERS_JSON: JSON.stringify([caller]),
    BOXER_ENABLED_SKILLS: 'knowledge_search',
    NOTION_TOKEN_COMPANY: 'test',
    BOXER_KNOWLEDGE_ROOT_PAGE_ID: 'a'.repeat(32),
  })
  let canRead = true
  let turns = 0
  source.current = async () => canRead
  const model: Model =
    () =>
    async ({ results }) => {
      turns++
      if (!results.length)
        return {
          type: 'tool_call',
          response_mode: 'analysis',
          calls: [{ name: 'knowledge_search', id: 'a', arguments: { query: '창고 입고' } }],
        }
      if (turns === 4) canRead = false
      return { type: 'message', content: '입고 화면에 수량을 적어.' }
    }
  const ask = createQuestionsService(config, model, await discoverSkills(true, config.enabled), {
    ...(await loadProducts()),
    forSections,
  })
  const send = async (id: string) => {
    const result = await ask({
      authorization: `Bearer ${token}`,
      country: 'kr',
      body: {
        request_id: id,
        user: { id: caller.user },
        channel: { type: 'web', organization: 'demo', conversation: 'c1' },
        context: [],
        message: '창고 입고 방법은?',
      },
    })
    assert.ok(typeof result !== 'number')
    return result.message
  }
  assert.match(await send('a'), /수량/)
  canRead = false
  assert.doesNotMatch(await send('a'), /수량/)
  assert.equal(turns, 2)
  canRead = true
  assert.doesNotMatch(await send('b'), /수량/)
  assert.equal(turns, 4)
  // 조회 자체가 실패해도 모델이 만들어 낸 설명을 채택하지 않는다.
  assert.match(await send('c'), /확인할 수 없어/)
})
