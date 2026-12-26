import type { ExecutionContext, SkillResult } from '../../contract.js'

/** 허용된 문서에서 제품 설명과 공개 가능한 제목만 반환한다. 본문이 없으면 추측하지 않는다. */
export async function execute(
  input: { documentId: string },
  context: ExecutionContext,
): Promise<SkillResult<{ facts: string[] }>> {
  context.signal.throwIfAborted()
  const document = context.knowledge.read(input.documentId)
  if (!document) {
    return { status: 'failed', data: null, sources: [], error: '제품 설명을 확인할 수 없어.' }
  }
  return { status: 'success', data: { facts: document.facts }, sources: [document.title], error: null }
}
