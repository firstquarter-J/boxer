import { z } from 'zod'

/** 슬랙에서 하루 전체 또는 한 병원과 해당 병원의 진료실 한 곳까지 조회한다. */
export const skill = {
  name: 'recording_count',
  description:
    '하루의 녹화 건수를 조회한다. 전체 또는 병원 한 곳, 그 안의 진료실 한 곳을 지정할 수 있다. 병원 약칭과 부분 이름도 원문 그대로 전달하면 서버가 후보를 확인한다. 진료실만 있으면 병원명을 묻는다. 날짜가 없으면 되묻는다. 여러 날짜나 여러 대상, 장비, 바코드, 업로드 상태, 시간대 조건을 전체 집계로 대체하지 않는다. 단순 건수는 result, 해석을 함께 요청하면 analysis를 쓴다.',
  mode: 'agent',
  permissions: ['assistant.turn.read'],
  channels: ['slack'],
  input: z.strictObject({
    day: z
      .string()
      .trim()
      .min(1)
      .max(10)
      .describe(
        '질문에 나온 오늘, 어제, 어저께, 그제, 그저께 또는 YYYY-MM-DD 한 개. 상대 날짜는 그대로 복사한다.',
      ),
    hospital: z
      .string()
      .trim()
      .min(1)
      .max(255)
      .optional()
      .describe(
        '질문에 나온 병원 이름. 지역과 지점명, 띄어쓰기를 유지하고 임의로 확장하거나 줄이지 않는다. 조사와 진료실은 제외한다.',
      ),
    room: z
      .string()
      .trim()
      .min(1)
      .max(255)
      .optional()
      .describe(
        '질문에 적힌 진료실이나 병실 이름 전체. 동, 층, 호수와 진료실 표기를 보존하고 조사는 제외한다.',
      ),
  }),
  data: z.strictObject({ count: z.int().nonnegative() }),
  display_fields: { count: '녹화 건수' },
} as const

export type RecordingCandidate = z.infer<typeof skill.input>
