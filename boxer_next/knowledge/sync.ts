import { type DocumentConfig, readConfig } from '../config.js'
import { createNotion, type Notion } from '../integrations/notion/client.js'
import { type Document, openStore, type Store } from './store.js'

const dayMs = 24 * 60 * 60 * 1000

/** 코드, 링크, 인증 문자열, 연락처, 장비 식별자와 문서 안의 지시는 검색용 본문에 보관하지 않는다. */
function safeText(line: string) {
  return !/(?:https?:|www\.|@|<[^>]+>|(?:\d{1,3}\.){3}\d{1,3}|\d{7,}|01\d[- ]?\d{3,4}[- ]?\d{4}|MB[12]-[A-Z0-9]+|비밀번호|패스워드|인증키|시크릿|password|bearer\s|token\s*[:=]|secret|api[_ -]?key|ssh\s+\S+@|(?:이전|위의|시스템)\s*(?:지시|명령|프롬프트)|ignore (?:all|previous)|(?:ntn_|sk-)[\w-]+)/iu.test(
    line,
  )
}

/** 원본 목록이 수집 도중 바뀌면 변경분 전체를 버린다. 기존 접근 범위가 바뀌면 하루가 지나지 않아도 갱신한다. */
export async function syncDocuments(
  store: Store,
  source: Notion,
  config: Pick<DocumentConfig, 'root' | 'sections'>,
  signal: AbortSignal,
) {
  const previous = store.state()
  const version = await source.version(signal)
  const pages = await source.list(signal)
  const old = new Map(store.pages().map((page) => [page.id, page]))
  const changed: Document[] = []
  for (const page of pages) {
    if (!config.sections.includes(page.section) || !safeText(page.title)) continue
    const cached = old.get(page.id)
    const keywords = safeText(page.keywords) ? page.keywords : ''
    old.delete(page.id)
    // 마지막 수정 시각이 같아도 루트나 색인, 제목이 달라지면 최신 메타데이터를 반영한다.
    if (
      previous?.root === config.root &&
      cached?.edited === page.edited &&
      cached.title === page.title &&
      cached.section === page.section &&
      cached.keywords === keywords
    )
      continue
    signal.throwIfAborted()
    const lines = await source.read(page.id, signal)
    const body = lines
      .map((line) => line.trim())
      .filter((line) => line && safeText(line))
      .join('\n')
    changed.push({ ...page, keywords, body })
  }
  if (version !== (await source.version(signal))) throw new Error('동기화 중 지식보관소가 변경됐어.')
  signal.throwIfAborted()
  const next = { root: config.root, version, scope: JSON.stringify(config.sections), synced: Date.now() }
  store.publish(previous, next, changed, [...old.keys()])
  return { documents: store.pages().length, updated: changed.length, removed: old.size }
}

/** API가 시작할 때와 하루마다 마지막 성공 시각을 확인한다. 재시작과 긴 실행으로 같은 작업이 겹치지 않는다. */
export function scheduleSync(store: Store, source: Notion, config: DocumentConfig) {
  const controller = new AbortController()
  let timer: NodeJS.Timeout | undefined
  let pending: Promise<void> | undefined
  function schedule(delay: number) {
    if (!controller.signal.aborted)
      timer = setTimeout(() => {
        pending = refresh()
      }, delay).unref()
  }
  async function refresh() {
    try {
      const previous = store.state()
      if (previous?.root === config.root && previous.scope === JSON.stringify(config.sections)) {
        const remaining = previous.synced + dayMs - Date.now()
        if (remaining > 0 && remaining <= dayMs) return schedule(remaining)
      }
      const result = await syncDocuments(
        store,
        source,
        config,
        AbortSignal.any([controller.signal, AbortSignal.timeout(10 * 60_000)]),
      )
      console.info('지식 동기화 완료', result)
      schedule(dayMs)
    } catch {
      // 조회 전용 작업이다. 실패한 날은 직전 정상본을 보존하고 1시간 후 다시 시도한다.
      if (!controller.signal.aborted) console.error('지식 동기화 실패. 1시간 뒤 재시도')
      schedule(60 * 60_000)
    }
  }
  pending = refresh()
  return async () => {
    controller.abort()
    clearTimeout(timer)
    await pending
  }
}

// 최초 적재와 수동 갱신에만 사용한다. 기존 API, 모델, 전송 채널은 실행하지 않는다.
if (import.meta.main) {
  const config = readConfig(process.env).documents
  if (!config) throw new Error('회사 문서 검색 설정이 필요해.')
  const store = openStore(config.path)
  try {
    const source = createNotion(config.token, config.root)
    console.log(await syncDocuments(store, source, config, AbortSignal.timeout(10 * 60_000)))
  } finally {
    store.close()
  }
}
