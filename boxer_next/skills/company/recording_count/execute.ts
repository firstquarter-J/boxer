import type { RecordingQueries, RecordingRange } from '../../../integrations/company/recordings.js'
import type { ExecutionContext, SkillResult } from '../../contract.js'
import { resolve } from './resolve.js'
import type { RecordingCandidate } from './skill.js'

/** 서버 시작 시 조회 함수만 캡처한다. DB 설정과 연결 객체는 실행 문맥에 포함하지 않는다. */
export function bindDatabase({ countRecordings, findHospitals, findRooms }: RecordingQueries) {
  if ([countRecordings, findHospitals, findRooms].some((fn) => typeof fn !== 'function'))
    throw new Error('녹화 조회 함수 누락')
  return {
    resolve: (candidate: RecordingCandidate, context: ExecutionContext & { message: string }) =>
      resolve(candidate, { ...context, findHospitals, findRooms }),
    execute: (range: RecordingRange, { signal }: ExecutionContext) =>
      execute(range, { signal, countRecordings }),
  }
}

/** 서버가 확정한 하루만 집계한다. 정상적인 0건만 성공으로 반환하고 예외는 공통 실행기가 실패로 처리한다. */
export async function execute(
  range: RecordingRange,
  {
    signal,
    countRecordings,
  }: { signal: AbortSignal; countRecordings: RecordingQueries['countRecordings'] },
): Promise<SkillResult<{ count: number }>> {
  const count = await countRecordings(range, signal)
  return { status: 'success', data: { count }, sources: ['녹화 기록'], error: null }
}
