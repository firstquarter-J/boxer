import { z } from 'zod'

/** 제품의 역할과 사용 흐름을 설명하는 문서 조회다. 본문은 답변에 그대로 노출하지 않는다. */
export const skill = {
  name: 'product_knowledge',
  description:
    '질문에 명시된 제품 하나의 용도와 사용 흐름을 확인한다. 제품 설명에는 analysis를 사용한다. 설치 절차, 특정 장비 상태나 장애 원인 조사에는 사용하지 않는다.',
  mode: 'agent',
  permissions: ['assistant.turn.read', 'knowledge.products.read'],
  input: z.strictObject({
    product: z.string().trim().min(1).describe('질문에 나온 제품명 또는 별칭'),
  }),
  data: z.strictObject({ facts: z.array(z.string().min(1)).min(1) }),
  display_fields: {},
} as const
