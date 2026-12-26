import type { Notion, Page } from '../integrations/notion/client.js'
import type { Document, Store } from './store.js'

type Reference = Pick<Page, 'id' | 'section' | 'edited'>
export type SearchDocuments = (
  query: string,
  signal: AbortSignal,
) => Promise<{ title: string; facts: string[] } | undefined>

/** 제목과 키워드는 후보 선택에만 쓴다. 본문에서 검색어가 가장 많이 겹치는 문단과 인접한 설명을 원문 순서로 추린다. */
function passage(doc: Document, terms: string[]) {
  const lines = doc.body
    .split('\n')
    .filter((line) => line.length > 1 && line.length <= 400 && !line.includes('이관 시각:'))
  // 설정 절차에서는 제목, 단축키, 설명이 서로 다른 줄에 있다. 한 줄의 일치 수보다
  // 인접한 여덟 줄이 함께 설명하는 검색어 수를 우선하고 동점이면 더 많은 근거가 있는 구간을 쓴다.
  const hits = lines.map((line) => terms.filter((term) => line.toLowerCase().includes(term)))
  let start = 0
  let mostTerms = 0
  let mostHits = 0
  for (let i = 0; i + 8 <= lines.length; i++) {
    const window = hits.slice(i, i + 8).flat()
    const distinct = new Set(window).size
    if (distinct > mostTerms || (distinct === mostTerms && window.length > mostHits)) {
      start = i
      mostTerms = distinct
      mostHits = window.length
    }
  }
  return lines.slice(start, start + 8)
}

/** 모델이 제시한 검색어를 SQLite의 리터럴 접두어 검색에 사용한다. 질문의 의도를 코드에서 재분류하지 않는다. */
export function rankDocuments(store: Store, query: string, sections: string[]) {
  const terms = [
    ...new Set(
      query
        .normalize('NFKC')
        .toLowerCase()
        .match(/[\p{L}\p{N}]+/gu) ?? [],
    ),
  ].slice(0, 10)
  return store
    .candidates(terms, sections)
    .flatMap((doc) => {
      const text = [doc.title, doc.keywords, doc.body].join(' ').toLowerCase()
      const matched = terms.filter((term) => text.includes(term)).length
      // 짧은 질의는 과반이 맞아야 한다. 동의어나 설명이 늘어난 질의는 세 개의 독립된
      // 단어가 일치하면 후보로 두고, 실제 답변 가능 여부는 본문 근거로 판단한다.
      if (matched < Math.min(3, Math.floor(terms.length / 2) + 1)) return []
      const facts = passage(doc, terms)
      if (!facts.length) return []
      const { id, title, section, edited } = doc
      return [{ id, title, section, edited, facts, matched }]
    })
    .sort((a, b) => b.matched - a.matched)
}

/** 각 요청이 실제로 사용한 문서의 ID와 버전만 보관한다. 모델에는 문서 경로나 권한 정보가 넘어가지 않는다. */
export function createSearch(store: Store, source: Notion, root: string) {
  return (sections: string[]) => {
    const used = new Map<string, Reference>()
    async function valid(pages: Reference[], signal: AbortSignal) {
      const snapshot = store.state()
      if (!snapshot || snapshot.root !== root || !pages.every((page) => store.includes(page))) return false
      const [version, ...checks] = await Promise.all([
        source.version(signal),
        ...pages.map((page) => source.current(page.id, page.edited, signal)),
      ])
      if (!checks.every(Boolean)) return false
      // 루트에서 섹션이 재배치되면 자식 문서의 수정 시각이 같을 수 있다. 실제 목록으로 현재 위치를 확인한다.
      if (version !== snapshot.version) {
        const current = await source.list(signal)
        if (
          !pages.every((page) =>
            current.some((p) => p.id === page.id && p.edited === page.edited && p.section === page.section),
          )
        )
          return false
      }
      // 원격 조회 중 동기화가 끝나더라도 바뀐 범위의 이전 근거가 나가지 않게 한다.
      return store.state()?.root === root && pages.every((page) => store.includes(page))
    }
    const search: SearchDocuments = async (query, signal) => {
      signal.throwIfAborted()
      if (store.state()?.root !== root) return undefined
      const [candidate] = rankDocuments(store, query, sections)
      if (!candidate || !(await valid([candidate], signal))) return undefined
      const { id, section, edited, title, facts } = candidate
      // 추가 조사에서 같은 문서의 새 버전을 읽어도 모델이 이미 사용한 이전 버전까지 검증한다.
      used.set(JSON.stringify([id, section, edited]), { id, section, edited })
      return { title, facts }
    }
    // 최초 응답, 중복 요청의 재전송 직전에도 삭제, 수정과 권한 회수를 확인한다.
    return {
      search,
      revalidate: (signal: AbortSignal) => (used.size ? valid([...used.values()], signal) : true),
    }
  }
}
export type DocumentAccess = ReturnType<ReturnType<typeof createSearch>>
