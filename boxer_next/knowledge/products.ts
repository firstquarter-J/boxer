import { readdir, readFile } from 'node:fs/promises'
import { basename, join } from 'node:path'

/** 요청자가 접근할 수 있는 제품명과 문서만 조회한다. 파일 경로는 호출자에게 받지 않는다. */
export type ProductAccess = {
  hasProducts: boolean
  findIds(product: string): string[]
  mentionedIds(message: string): string[]
  read(documentId: string): { title: string; facts: string[] } | undefined
}

function normalize(value: string): string {
  return value.normalize('NFKC').trim().toLowerCase().replace(/\s+/gu, ' ')
}

/** 첫 제목은 제품명이다. 개요의 목록만 답변 근거로 쓰고 검토용 원천 자료는 제외한다. */
function parseProduct(markdown: string, id: string) {
  const [heading, ...lines] = markdown.split(/\r?\n/)
  const name = heading?.startsWith('# ') ? heading.slice(2).trim() : ''
  const names = new Set([normalize(name)])
  const facts: string[] = []
  let section = ''
  for (const line of lines) {
    if (line.startsWith('## ')) section = line.slice(3).trim()
    if (!line.startsWith('- ')) continue
    const value = line.slice(2).trim()
    if (section === '별칭' && value) names.add(normalize(value))
    if (section === '제품 개요' && value) facts.push(value)
  }
  if (!name || !facts.length) throw new Error(`제품명 또는 개요가 없는 문서 (${id})`)

  // 'Atlas는'은 허용하고 다른 제품인 'Atlas프로'는 제외한다. 의도가 아니라 제품명 경계만 검증한다.
  const alternatives = [...names].map((term) => term.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
  const suffix = '(?:이|가|을|를|의|와|과|에(?:서|선)?|으?로|이?(?:란|라는|랑|야)|인가요?)?(?:은|는|도|만)?'
  const mention = new RegExp(
    `(?<![\\p{L}\\p{N}_])(?:${alternatives.join('|')})${suffix}(?![\\p{L}\\p{N}_])`,
    'u',
  )
  return { id, names, mention, title: `${name} 제품 개요`, facts }
}

/** 서버 시작 시 지정한 디렉터리 바로 아래의 Markdown 일반 파일만 읽는다. */
export async function loadProducts(directory?: string) {
  const products = new Map<string, ReturnType<typeof parseProduct>>()
  if (directory) {
    for (const file of await readdir(directory, { withFileTypes: true })) {
      if (!file.isFile() || !file.name.endsWith('.md')) continue
      const id = basename(file.name, '.md')
      const markdown = await readFile(join(directory, file.name), 'utf8')
      products.set(id, parseProduct(markdown, id))
    }
  }

  return {
    // ID를 먼저 제한해 제품명 대조와 실행 시 본문 조회에 동일한 권한 범위를 적용한다.
    forProducts(ids: readonly string[]): ProductAccess {
      const allowed = new Map<string, ReturnType<typeof parseProduct>>()
      for (const id of ids) {
        const product = products.get(id)
        if (product) allowed.set(id, product)
      }
      const entries = [...allowed.values()]
      return {
        hasProducts: allowed.size > 0,
        findIds(product) {
          const name = normalize(product)
          return entries.filter((entry) => entry.names.has(name)).map((entry) => entry.id)
        },
        mentionedIds(message) {
          const text = normalize(message)
          return entries.filter((entry) => entry.mention.test(text)).map((entry) => entry.id)
        },
        read(documentId) {
          const entry = allowed.get(documentId)
          if (entry) return { title: entry.title, facts: [...entry.facts] }
        },
      }
    },
  }
}
