import { join, resolve } from 'node:path'
import { z } from 'zod'

const id = z.string().trim().min(1).max(128)
const callerSchema = z.strictObject({
  token: z.string().regex(/^[a-zA-Z0-9._~-]{32,256}$/),
  user: id,
  organization: id,
  channel: z.enum(['web', 'slack']),
  conversation: id,
  permissions: z.array(id),
  products: z.array(id),
  knowledgeSections: z.array(id).optional(),
})
export type Caller = z.infer<typeof callerSchema>
export type Limits = { requestMs: number; skillMs: number; maxRounds: number; maxExecutions: number }
export type Config = {
  country?: 'kr' | 'us'
  timeZone?: string
  database?: DatabaseConfig
  productDirectory: string
  enabled: string[]
  callers: Caller[]
  limits: Limits
  documents?: DocumentConfig
}

export type DatabaseConfig = {
  host: string
  port: number
  user: string
  password: string
  database: string
}

/** 기존 운영 DB_* 설정을 상속하지 않는다. 테스트용 주소 또는 배포 국가의 읽기 복제본만 받는다. */
function readDatabase(env: NodeJS.ProcessEnv): DatabaseConfig | undefined {
  const host = env.BOXER_NEXT_DB_HOST?.trim().toLowerCase()
  if (!host) return undefined
  const port = Number(env.BOXER_NEXT_DB_PORT ?? 3306)
  const user = env.BOXER_NEXT_DB_USER?.trim() ?? ''
  const password = env.BOXER_NEXT_DB_PASSWORD ?? ''
  const database = env.BOXER_NEXT_DB_NAME?.trim() ?? ''
  return { host, port, user, password, database }
}

/** DB를 요구하는 스킬이 활성화된 서버만 외부 연결 전에 국가와 조회 설정을 확인한다. */
export function validateDatabase(
  { host, port, user, password, database }: DatabaseConfig,
  country: 'kr' | 'us',
) {
  const region = country === 'kr' ? 'ap-northeast-2' : 'us-east-1'
  const reader = /^[a-z0-9-]+\.cluster-ro-[a-z0-9]+\.[a-z0-9-]+\.rds\.amazonaws\.com$/.test(host)
  if (
    (host !== '127.0.0.1' && !(reader && host.endsWith(`.${region}.rds.amazonaws.com`))) ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    !user ||
    !password ||
    !database
  ) {
    throw new Error('회사 조회 DB 설정 오류')
  }
}

export type DocumentConfig = {
  root: string
  token: string
  sections: string[]
  path: string
}

/** 회사 배포에서만 명시한 루트를 읽는다. 개인 노션이나 기존 전사 검색 루트는 사용하지 않는다. */
function readDocuments(env: NodeJS.ProcessEnv, country: string, callers: Caller[]): DocumentConfig {
  const root = env.BOXER_KNOWLEDGE_ROOT_PAGE_ID?.trim().replaceAll('-', '').toLowerCase()
  const token = env.NOTION_TOKEN_COMPANY?.trim()
  if (!root || !/^[a-f0-9]{32}$/.test(root) || !token)
    throw new Error('회사 지식보관소 설정 누락 또는 오류')
  // 배포 전체의 수집 범위는 질문 권한이 있는 호출자들의 허용 섹션 합집합이다.
  const sections = [
    ...new Set(
      callers
        .filter((c) => c.permissions.includes('assistant.turn.read'))
        .flatMap((c) => c.knowledgeSections ?? []),
    ),
  ].sort()
  if (!sections.length) throw new Error('접근 가능한 문서 섹션 누락')
  return {
    root,
    token,
    sections,
    path: join(import.meta.dirname, '..', 'data', country, 'knowledge.sqlite'),
  }
}

/** 인증 정보는 검증 오류에 포함하지 않는다. 배포 유형이 불분명하면 외부 연결 전에 중단한다. */
export function readConfig(env: NodeJS.ProcessEnv): Config {
  let callers: Caller[]
  try {
    callers = z
      .array(callerSchema)
      .min(1)
      .parse(JSON.parse(env.BOXER_CALLERS_JSON ?? ''))
    if (new Set(callers.map((c) => c.token)).size !== callers.length) throw new Error()
  } catch {
    throw new Error('BOXER_CALLERS_JSON 설정 오류')
  }

  const enabled = (env.BOXER_ENABLED_SKILLS ?? '')
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean)
  // 초기 실측은 제품 설명 약 2~3초, 조사 1라운드, 로컬 조회 1회다.
  // 인자 수정이나 추가 조사 1라운드와 모델 응답 시간 변동을 감안한 첫 질문 API의 상한이다.
  const limits = { requestMs: 20_000, skillMs: 1_000, maxRounds: 2, maxExecutions: 3 }
  if (env.BOXER_DEPLOYMENT === 'public') {
    const directory = env.BOXER_KNOWLEDGE_DIR?.trim()
    if (!directory) throw new Error('BOXER_KNOWLEDGE_DIR 누락')
    return { callers, enabled, limits, productDirectory: resolve(directory) }
  }
  if (env.BOXER_DEPLOYMENT !== 'company') throw new Error('BOXER_DEPLOYMENT 설정 오류')

  // 국가별 자료는 배포 경로로 고정한다. 잘못된 회사 설정에서 공개 문서로 전환하지 않는다.
  const country = env.BOXER_COMPANY_COUNTRY
  const zone = env.BOXER_COMPANY_TIMEZONE ?? (country === 'kr' ? env.TZ : undefined)
  if (
    (country !== 'kr' && country !== 'us') ||
    zone !== (country === 'kr' ? 'Asia/Seoul' : 'America/Los_Angeles') ||
    (env.TZ && env.TZ !== zone)
  )
    throw new Error('회사 국가 또는 시간대 설정 오류')
  if (
    country === 'us' &&
    callers.some((c) => c.channel === 'web' && c.permissions.includes('assistant.turn.read'))
  ) {
    throw new Error('미국 웹에는 질문 권한을 부여할 수 없어.')
  }
  return {
    callers,
    enabled,
    limits,
    country,
    timeZone: zone,
    database: readDatabase(env),
    documents: enabled.includes('knowledge_search') ? readDocuments(env, country, callers) : undefined,
    productDirectory: join(import.meta.dirname, '..', 'company', country, 'products'),
  }
}

/** 실제 공급자를 연결할 때만 키가 필요하다. 공개 빌드와 모의 검증에는 전달하지 않는다. */
export function readModelKey(env: NodeJS.ProcessEnv) {
  const key = env.ANTHROPIC_API_KEY?.trim()
  if (!key) throw new Error('ANTHROPIC_API_KEY 누락')
  return key
}
