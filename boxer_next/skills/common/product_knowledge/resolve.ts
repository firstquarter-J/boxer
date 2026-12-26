import type { ExecutionContext, Resolution } from '../../contract.js'

/** 제품명 후보와 질문 원문이 같은 허용 문서 한 건을 가리킬 때만 실행 인자를 확정한다. */
export function resolve(
  input: { product: string },
  context: ExecutionContext & { message: string },
): Resolution<{ documentId: string }> {
  context.signal.throwIfAborted()
  const candidates = context.knowledge.findIds(input.product)
  if (!candidates.length) return { status: 'denied' }

  // 허용된 제품이 하나뿐이어도 질문에 근거가 없으면 임의로 선택하지 않는다.
  const mentioned = context.knowledge.mentionedIds(context.message)
  const [documentId] = candidates
  if (!documentId || candidates.length !== 1 || mentioned.length !== 1 || mentioned[0] !== documentId) {
    return { status: 'needs_input', question: '어떤 제품인지 이름을 알려줄래?' }
  }
  return { status: 'resolved', input: { documentId } }
}
