import { z } from 'zod'

export type RecordingRange = { start: string; end: string } & (
  | { hospitalId?: never; roomId?: never }
  | { hospitalId: number; roomId?: number }
)
type Read = (
  sql: string,
  args: (number | string)[],
  signal: AbortSignal,
) => Promise<Record<string, unknown>[]>
const location = z.object({ id: z.int().positive(), name: z.string().trim().min(1).max(255) })
export type Location = z.infer<typeof location>
export type RecordingQueries = ReturnType<typeof recordingQueries>

// 붙여넣은 이름에 섞이는 줄바꿈, 줄바꿈 방지 공백과 전각 공백도 양쪽에서 동일하게 제거한다.
// 공백 제거 기준이 다르면 완전히 일치하는 병원을 놓치고 다른 병원을 부분 일치로 고를 수 있다.
function withoutSpaces(column: 'hospitalName' | 'roomName' | '?') {
  return ["' '", 'CHAR(9)', 'CHAR(10)', 'CHAR(13)', "'\u00a0'", "'\u3000'"].reduce<string>(
    (value, space) => `REPLACE(${value}, ${space}, '')`,
    column,
  )
}
const hospitalKey = withoutSpaces('hospitalName')
const roomKey = withoutSpaces('roomName')
const nameKey = withoutSpaces('?')

/** 회사 서버의 읽기 전용 연결을 고정 쿼리로 감싼다. 합성 데이터에서도 같은 SQL과 인자 순서를 쓴다. */
export function recordingQueries(read: Read) {
  async function findHospitals(name: string, signal: AbortSignal): Promise<Location[]> {
    // 원문과 같은 등록명을 먼저 찾으면 부분 검색과 정렬이 필요 없다.
    const exact = await read(
      'SELECT seq AS id, hospitalName AS name FROM hospitals WHERE hospitalName = ? LIMIT 2',
      [name],
      signal,
    )
    if (exact.length) return exact.map((row) => location.parse(row))
    // 공백을 지운 완전 일치를 우선 정렬한 다음 상위 3개와 초과 표시용 1개만 읽는다.
    // INSTR는 %와 _도 문자로 비교하므로 사용자가 검색 범위를 넓힐 수 없다.
    const rows = await read(
      `SELECT seq AS id, hospitalName AS name, (${hospitalKey} = ${nameKey}) AS fullMatch
       FROM hospitals WHERE INSTR(${hospitalKey}, ${nameKey}) > 0
       ORDER BY fullMatch DESC, seq LIMIT 4`,
      [name, name],
      signal,
    )
    const best = rows.filter((row) => row.fullMatch === rows[0]?.fullMatch)
    return best.map((row) => location.parse(row))
  }

  /** 같은 병원 안에서만 공백 차이를 허용한다. 2진료실을 12진료실로 해석하지 않는다. */
  async function findRooms(hospitalId: number, name: string, signal: AbortSignal): Promise<Location[]> {
    const rows = await read(
      `SELECT seq AS id, roomName AS name FROM hospital_rooms
       WHERE hospitalSeq = ? AND ${roomKey} = ${nameKey} LIMIT 2`,
      [hospitalId, name],
      signal,
    )
    return rows.map((row) => location.parse(row))
  }

  /** 현지 자정을 UTC로 변환한 구간에서 녹화 당시 소속을 사용한다.
   * 병원만 지정하면 진료실이 비어 있는 행도 포함한다. 장비의 현재 소속과 조인하지 않는다. */
  async function countRecordings({ start, end, hospitalId, roomId }: RecordingRange, signal: AbortSignal) {
    const where = ['recordedAt >= ?', 'recordedAt < ?']
    const args: (number | string)[] = [start, end]
    if (hospitalId !== undefined) {
      where.push('hospitalSeq = ?')
      args.push(hospitalId)
    }
    if (roomId !== undefined) {
      where.push('hospitalRoomSeq = ?')
      args.push(roomId)
    }
    const rows = await read(
      `SELECT /*+ MAX_EXECUTION_TIME(1000) */ COUNT(*) AS count FROM recordings WHERE ${where.join(' AND ')}`,
      args,
      signal,
    )
    const count = rows[0]?.count
    if (rows.length !== 1 || typeof count !== 'number' || !Number.isSafeInteger(count) || count < 0) {
      throw new Error('녹화 건수 미확인')
    }
    return count
  }
  return { findHospitals, findRooms, countRecordings }
}
