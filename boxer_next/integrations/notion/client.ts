import { setTimeout as wait } from 'node:timers/promises'
import { z } from 'zod'

export type Page = {
  id: string
  title: string
  section: string
  keywords: string
  edited: string
  url: string
}
export type Notion = {
  version(signal: AbortSignal): Promise<string>
  list(signal: AbortSignal): Promise<Page[]>
  read(id: string, signal: AbortSignal): Promise<string[]>
  current(id: string, edited: string, signal: AbortSignal): Promise<boolean>
}

const compact = (value: string) => value.replaceAll('-', '').toLowerCase()
const notionId = z
  .string()
  .transform(compact)
  .pipe(z.string().regex(/^[a-f0-9]{32}$/))
const flags = { archived: z.boolean().optional(), in_trash: z.boolean().optional() }
const page = z.object({
  ...flags,
  id: notionId,
  last_edited_time: z.string().min(1),
  parent: z.object({ page_id: notionId.optional() }).optional(),
})
const block = z.looseObject({
  ...flags,
  id: notionId,
  type: z.string(),
  has_children: z.boolean().optional(),
  last_edited_time: z.string().optional(),
  child_page: z.object({ title: z.string() }).optional(),
})
const batch = z.object({
  results: z.array(block),
  has_more: z.boolean(),
  next_cursor: z.string().nullable().optional(),
})
const richText = z.object({ rich_text: z.array(z.object({ plain_text: z.string() })) })
const textContainer =
  /^(paragraph|heading_[123]|bulleted_list_item|numbered_list_item|quote|callout|toggle|to_do|column_list|column)$/
const indexEntry =
  /^page_id=([a-f\d-]+)\s*\|\s*section=[^|]*\|\s*kind=[^|]*\|\s*priority=[^|]*\|\s*title=[^|]*\|\s*keywords=(.*)$/i

/** 표시 텍스트만 이어 붙인다. 링크 대상이나 첨부 파일의 URL은 읽지 않는다. */
function text(item: z.infer<typeof block>) {
  const parts = richText.safeParse(item[item.type]).data?.rich_text ?? []
  return parts
    .map((part) => part.plain_text)
    .join('')
    .trim()
}

/** 루트에 직접 속한 문서만 동기화한다. 검색 결과의 최신 여부는 색인과 독립적으로 확인한다. */
export function createNotion(token: string, rootId: string, request: typeof fetch = fetch): Notion {
  const root = notionId.safeParse(rootId).data ?? ''
  if (!root || !token.trim()) throw new Error('노션 연결 설정을 확인해.')
  let listed = new Set<string>()

  /** 읽기 전용 GET만 사용하고 일시적인 서버 오류나 요청 제한에만 최대 두 번 다시 요청한다. */
  async function get(path: string, signal: AbortSignal, checkAccess = false): Promise<unknown> {
    for (let attempt = 0; ; attempt++) {
      signal.throwIfAborted()
      let response: Response
      try {
        response = await request(`https://api.notion.com/v1/${path}`, {
          method: 'GET',
          headers: { Authorization: `Bearer ${token}`, 'Notion-Version': '2022-06-28' },
          redirect: 'error',
          signal,
        })
        if (response.ok) {
          const payload: unknown = await response.json()
          signal.throwIfAborted()
          return payload
        }
        await response.body?.cancel()
      } catch {
        // 외부 예외에는 인증 정보나 문서 본문이 섞일 수 있다.
        signal.throwIfAborted()
        throw new Error('노션 응답을 읽지 못했어.')
      }
      const { status } = response
      if (checkAccess && (status === 403 || status === 404)) return null
      if (attempt >= 2 || (status !== 429 && status < 500))
        throw new Error(`노션 조회 실패 (HTTP ${status})`)
      const seconds = response.headers.get('retry-after')
      const delay = seconds && /^\d+$/.test(seconds) ? Number(seconds) * 1000 : 500 * 2 ** attempt
      await wait(delay, undefined, { signal })
    }
  }

  /** 중간 페이지나 커서가 잘못되면 불완전한 목록이 정상 색인을 덮어쓰지 않게 중단한다. */
  async function* children(id: string, signal: AbortSignal) {
    const params = new URLSearchParams({ page_size: '100' })
    const cursors = new Set<string>()
    for (;;) {
      const result = batch.safeParse(await get(`blocks/${id}/children?${params}`, signal)).data
      if (!result) throw new Error('노션 블록 응답이 올바르지 않아.')
      for (const item of result.results) {
        if (!item.archived && !item.in_trash) yield item
      }
      if (!result.has_more) return
      const cursor = result.next_cursor
      if (!cursor || cursors.has(cursor)) throw new Error('노션 페이지를 끝까지 확인하지 못했어.')
      cursors.add(cursor)
      params.set('start_cursor', cursor)
    }
  }

  /** 실제 자식 페이지의 제목과 구역을 사용한다. 색인에만 적혀 있는 ID는 접근 권한을 만들지 않는다. */
  async function list(signal: AbortSignal) {
    const pages = new Map<string, Page>()
    const keywords = new Map<string, string>()
    let section = '기타'
    let inIndex = false
    for await (const item of children(root, signal)) {
      if (item.type.startsWith('heading_')) {
        inIndex = item.type === 'heading_2' && text(item) === 'RAG 인덱스'
        if (item.type === 'heading_1') section = text(item) || '기타'
      } else if (inIndex && item.type === 'bulleted_list_item') {
        const match = indexEntry.exec(text(item))
        if (match?.[1]) keywords.set(compact(match[1]), match[2]?.trim() ?? '')
      } else if (item.type === 'child_page') {
        const { id, last_edited_time: edited } = item
        const title = item.child_page?.title.trim()
        if (!title || !edited) throw new Error('노션 문서 정보가 불완전해.')
        pages.set(id, { id, title, section, keywords: '', edited, url: `https://www.notion.so/${id}` })
      }
    }
    listed = new Set(pages.keys())
    return Array.from(pages.values(), (entry) => ({ ...entry, keywords: keywords.get(entry.id) ?? '' }))
  }

  /** 같은 목록에서 확인한 문서의 본문과 중첩 목록만 순서대로 읽는다. 다른 페이지로 넘어가지 않는다. */
  async function read(id: string, signal: AbortSignal) {
    if (!listed.has(id)) throw new Error('동기화 대상이 아닌 문서야.')
    const lines: string[] = []
    async function visit(parent: string) {
      for await (const item of children(parent, signal)) {
        if (!textContainer.test(item.type)) continue
        for (const line of text(item).split(/\r?\n/)) {
          if (line.trim()) lines.push(line.trim())
        }
        if (item.has_children) await visit(item.id)
      }
    }
    await visit(id)
    return lines
  }

  /** 삭제되거나 권한이 회수된 페이지는 이전에 동기화한 정보로 대신하지 않는다. */
  async function activePage(id: string, signal: AbortSignal) {
    const item = page.safeParse(await get(`pages/${id}`, signal, true)).data
    if (item && !item.archived && !item.in_trash && item.id === id) return item
  }

  /** 루트가 사라진 경우 동기화를 실패시킨다. 직속 문서 목록을 빈 목록으로 대체하면 안 된다. */
  async function version(signal: AbortSignal) {
    const item = await activePage(root, signal)
    if (!item) throw new Error('노션 지식보관소에 접근할 수 없어.')
    return item.last_edited_time
  }

  /** 본문 인용 직전에 저장본의 버전, 현재 소속과 접근 권한을 확인한다. */
  async function current(id: string, edited: string, signal: AbortSignal) {
    const target = notionId.safeParse(id).data
    if (!target) return false
    const item = await activePage(target, signal)
    return item?.last_edited_time === edited && item.parent?.page_id === root
  }

  return { version, list, read, current }
}
