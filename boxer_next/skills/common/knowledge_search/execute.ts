import type { ExecutionContext, SkillResult } from '../../contract.js'

/** 검색 결과가 비었거나 원본을 검증할 수 없으면 이전 본문이나 문서 제목을 근거로 답하지 않는다. */
export async function execute(
  { query }: { query: string },
  context: ExecutionContext,
): Promise<SkillResult<{ facts: string[] }>> {
  const result = await context.searchDocuments?.(query, context.signal)
  if (!result) return { status: 'failed', data: null, sources: [], error: '사용 가능한 문서 근거가 없어.' }
  return { status: 'success', data: { facts: result.facts }, sources: [result.title], error: null }
}
