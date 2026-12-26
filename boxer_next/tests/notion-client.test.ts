import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { createNotion } from '../integrations/notion/client.js'

const root = randomUUID()
const child = randomUUID()
const id = child.replaceAll('-', '')
const external = 'f'.repeat(32)
const edited = '2026-12-01T10:00:00.000Z'
const signal = new AbortController().signal

function block(type: string, text: string, has_children = false) {
  return { id: randomUUID(), type, has_children, [type]: { rich_text: [{ plain_text: text }] } }
}

function batch(results: unknown[], next_cursor: string | null = null) {
  return Response.json({ results, has_more: !!next_cursor, next_cursor })
}

test('루트 직속 페이지만 허용하고 색인에서 키워드만 병합한다. 본문은 중첩 순서대로 읽는다', async () => {
  const index = (key: string) =>
    block(
      'bulleted_list_item',
      `page_id=${key} | section=B | kind=guide | priority=high | title=X | keywords=검색어`,
    )
  const nested = block('numbered_list_item', '둘', true)
  const replies = [
    batch([block('heading_2', 'RAG 인덱스'), ...Array.from({ length: 99 }, () => index(external))], 'a+b'),
    batch([
      index(id.toUpperCase()),
      block('heading_1', 'A'),
      { type: 'child_page', id: child, last_edited_time: edited, child_page: { title: '설치' } },
    ]),
    batch([
      block('paragraph', '하나'),
      nested,
      { type: 'child_page', id: external, has_children: true, child_page: { title: '제외' } },
      ...['synced_block', 'code', 'file', 'link_to_page'].map((type) => block(type, '제외', true)),
    ]),
    batch([block('bulleted_list_item', '셋\n넷')]),
  ]
  const calls: string[] = []
  const notion = createNotion('fake', root, async (url, options) => {
    assert.equal(options?.method, 'GET')
    assert.equal(options?.signal, signal)
    assert.equal(options?.redirect, 'error')
    assert.equal(new Headers(options?.headers).get('Notion-Version'), '2022-06-28')
    calls.push(String(url))
    const reply = replies.shift()
    assert.ok(reply)
    return reply
  })

  await assert.rejects(notion.read(id, signal))
  assert.deepEqual(await notion.list(signal), [
    { id, title: '설치', section: 'A', keywords: '검색어', edited, url: `https://www.notion.so/${id}` },
  ])
  await assert.rejects(notion.read(external, signal))
  assert.deepEqual(await notion.read(id, signal), ['하나', '둘', '셋', '넷'])
  const path = (key: string) =>
    `https://api.notion.com/v1/blocks/${key.replaceAll('-', '')}/children?page_size=100`
  assert.deepEqual(calls, [path(root), `${path(root)}&start_cursor=a%2Bb`, path(id), path(nested.id)])
})

test('현재 버전과 부모가 일치해야 인용하고 삭제, 권한 회수나 루트 접근 실패를 구분한다', async () => {
  const page = { id: child, last_edited_time: edited, parent: { page_id: root } }
  let reply = Response.json({ id: root, last_edited_time: edited })
  const notion = createNotion('fake', root, async (url) => {
    assert.match(String(url), /^https:\/\/api\.notion\.com\/v1\/pages\/[a-f0-9]{32}$/)
    return reply
  })
  assert.equal(await notion.version(signal), edited)
  reply = Response.json(page)
  assert.equal(await notion.current(id, edited, signal), true)
  for (const update of [
    { archived: true },
    { in_trash: true },
    { parent: { page_id: external } },
    { last_edited_time: 'changed' },
  ]) {
    reply = Response.json({ ...page, ...update })
    assert.equal(await notion.current(id, edited, signal), false)
  }
  for (const status of [403, 404]) {
    reply = new Response(null, { status })
    assert.equal(await notion.current(id, edited, signal), false)
  }
  reply = Response.json({ id: root, last_edited_time: edited, in_trash: true })
  await assert.rejects(notion.version(signal))
})

test('429와 서버 오류만 제한적으로 재시도하고 오류 본문과 인증 정보는 숨긴다', async () => {
  const statuses = [429, 503, 503, 401]
  const notion = createNotion('fake', root, async () => {
    const status = statuses.shift()
    if (!status) throw new Error('private-token')
    return new Response('private-body', { status, headers: { 'Retry-After': '0' } })
  })
  await assert.rejects(notion.version(signal), /^Error: 노션 조회 실패 \(HTTP 503\)$/)
  await assert.rejects(notion.version(signal), /^Error: 노션 조회 실패 \(HTTP 401\)$/)
  await assert.rejects(notion.version(signal), /^Error: 노션 응답을 읽지 못했어\.$/)
})
