import { z } from 'zod'

const id = z.string().min(1).max(128)
// 연락처나 인증 문자열이 포함된 원문은 모델에 보내기 전 차단한다.
const sensitive =
  /(?:\bBearer\s+\S+|\bsk-(?:ant-)?[\w-]{16,}|(?:api[_-]?key|password|token)\s*[:=]\s*\S+|[\w.+-]+@[\w.-]+\.\w+|(?<!\d)01[016789][- ]?\d{3,4}[- ]?\d{4}(?!\d))/i
export const questionSchema = z.strictObject({
  request_id: id,
  user: z.strictObject({ id }),
  channel: z.strictObject({
    type: z.enum(['slack', 'web']),
    organization: id,
    conversation: id,
  }),
  message: z
    .string()
    .max(4000)
    .refine((value) => value.trim().length > 0 && !sensitive.test(value)),
  // 채널에서 이전 메시지의 접근 권한을 확인하는 경로가 생기기 전에는 단일 질문만 받는다.
  context: z.tuple([]),
})
export type Question = z.infer<typeof questionSchema>

export const answerSchema = z.strictObject({
  request_id: id,
  message: z.string().trim().min(1).max(4000),
  data: z.record(z.string(), z.union([z.number(), z.boolean(), z.string()])).nullable(),
})
export type Answer = z.infer<typeof answerSchema>

/** 질문을 분류하지 않고 최종 문구만 검사한다. 읽기 전용 경로는 외부 링크나 접속 완료를 보증할 수 없다. */
export function canDeliver(message: string, verified: string[], dates: Temporal.PlainDate[]) {
  if (
    sensitive.test(message) ||
    /:\/\/|www\.|\]\(|<[@!#]|<think>|^\s*#{1,6}\s|"(?:data|sources|facts|status)"\s*:/im.test(message)
  )
    return false
  if (/SSH[^\n.]{0,40}(?:접속|연결)(?:에|을|이)?\s*(?:성공했|완료했|했어|했습니다|됐어)/i.test(message))
    return false
  if (!verified.length) return true

  // 문서 근거를 그대로 복사하거나 근거에 없는 수치와 날짜를 만들어 낸 답변을 버린다.
  const compact = message.replace(/\s+/g, '')
  if (verified.some((value) => value.length > 12 && compact.includes(value.replace(/\s+/g, ''))))
    return false
  // 날짜를 한 덩어리로 대조한다. 12월 25일을 확인해도 12건이나 25건의 근거가 될 수 없다.
  let rest = message
  if (dates.length) {
    const calendarDate =
      /(?<!\d)(?:(\d{4})-(\d{2})-(\d{2})(?!\d)|(?:(\d{4})년\s*)?(\d{1,2})월\s*(\d{1,2})일)/gu
    for (const match of message.matchAll(calendarDate)) {
      const year = match[1] ?? match[4]
      const month = Number(match[2] ?? match[5])
      const day = Number(match[3] ?? match[6])
      if (
        !dates.some(
          (date) => (!year || Number(year) === date.year) && date.month === month && date.day === day,
        )
      )
        return false
    }
    rest = message.replace(calendarDate, ' ')
  }
  const numbers = new Set(verified.flatMap((content) => content.match(/\d+(?:[.,]\d+)*/g) ?? []))
  return (rest.match(/\d+(?:[.,]\d+)*/g) ?? []).every((value) => numbers.has(value))
}
