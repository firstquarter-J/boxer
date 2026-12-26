import { z } from 'zod'

/** 문서 검색 범위는 서버가 정한다. 모델은 현재 질문에서 필요한 주제와 핵심 검색어만 제안한다. */
export const skill = {
  name: 'knowledge_search',
  description:
    '내부 문서에서 설정 방법, 설치 절차, 일반적인 장애 대응 방법과 운영 기준을 검색한다. 제품의 정의나 용도, 일상 대화, 번역, 특정 장비의 실시간 상태 확인에는 사용하지 않는다. analysis로 근거가 확인되는 범위만 요약한다.',
  mode: 'agent',
  permissions: ['assistant.turn.read', 'knowledge.documents.read'],
  input: z.strictObject({
    query: z
      .string()
      .trim()
      .min(2)
      .max(120)
      .describe(
        '질문에 나온 제품과 업무를 유지하며 일상 표현을 설명서에 쓰는 표준 용어로 바꾼다. 핵심 검색어 2~6개를 공백으로 구분하고 조사, 의문사, 추측한 원인은 제외한다.',
      ),
  }),
  data: z.strictObject({ facts: z.array(z.string().min(1)).min(1) }),
  display_fields: {},
  // 로컬 검색 후 현재 노션 접근 여부와 원본 수정 시각을 확인하는 시간까지 포함한다.
  timeout: 5000,
} as const
