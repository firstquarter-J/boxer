import { readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { definitionSchema, type Skill } from './contract.js'

// 서버 시작 시 대상 확인과 실행에 필요한 조회 함수를 각각 연결한다.
export type Database = { close(): Promise<void> }
type RegisteredSkill = Skill & { bindDatabase?: (queries: object) => Pick<Skill, 'resolve' | 'execute'> }

/** 배포에 포함된 스킬만 발견한다. 설정값이나 모델의 이름으로 파일 경로를 만들지 않는다. */
export async function discoverSkills(company: boolean, enabled: string[]) {
  const registry = new Map<string, RegisteredSkill>()
  const groups = company ? ['common', 'company'] : ['common']
  for (const group of groups) {
    const base = join(import.meta.dirname, group)
    const directories = await readdir(base, { withFileTypes: true }).catch((error) => {
      // 회사 전용 스킬이 없는 배포에서도 공통 스킬은 독립적으로 사용한다.
      if (group === 'company' && error.code === 'ENOENT') return []
      throw error
    })
    for (const directory of directories) {
      if (!directory.isDirectory() || directory.name === 'shared') continue
      const folder = join(base, directory.name)
      const load = (file: string) => import(pathToFileURL(join(folder, file)).href)
      const definition = definitionSchema.parse((await load('skill.js')).skill)
      const { name, input } = definition
      if (registry.has(name) || name !== directory.name || 'response_mode' in input.shape) {
        throw new Error('잘못된 스킬 이름, 중복 등록 또는 예약 인자')
      }
      const hasResolver = (await readdir(folder)).includes('resolve.js')
      const resolve = hasResolver ? (await load('resolve.js')).resolve : undefined
      const { execute, bindDatabase } = await load('execute.js')
      if (
        (hasResolver && typeof resolve !== 'function') ||
        typeof execute !== 'function' ||
        (bindDatabase !== undefined && (group !== 'company' || typeof bindDatabase !== 'function'))
      ) {
        throw new Error('스킬 실행 함수 누락')
      }
      registry.set(name, { definition, resolve, execute, bindDatabase })
    }
  }
  if (enabled.some((name) => !registry.has(name))) throw new Error('활성화할 스킬 누락')
  return new Map([...registry].filter(([name]) => enabled.includes(name)))
}
