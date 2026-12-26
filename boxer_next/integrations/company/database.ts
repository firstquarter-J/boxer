import aws from 'aws-ssl-profiles'
import { createPool, type PoolConnection, type RowDataPacket } from 'mysql2/promise'
import type { DatabaseConfig } from '../../config.js'
import { recordingQueries } from './recordings.js'

/** 회사 API 한 개가 풀 하나를 소유한다. 드라이버, 연결과 임의 SQL 실행 기능은 스킬에 넘기지 않는다. */
export async function connectDatabase(settings: DatabaseConfig) {
  const pool = createPool({
    ...settings,
    timezone: 'Z',
    connectionLimit: 4,
    waitForConnections: false,
    connectTimeout: 1000,
    supportBigNumbers: true,
    ssl:
      settings.host === '127.0.0.1'
        ? undefined
        : { ca: aws.ca, rejectUnauthorized: true, verifyIdentity: true },
  })

  // mysql2는 빌릴 때마다 새 Promise 래퍼를 만든다. 실제 세션별로 읽기 전용 설정을
  // 한 번 확인하고, 설정이 실패하거나 취소된 연결은 절대로 풀에 돌려보내지 않는다.
  const readOnly = new WeakSet<PoolConnection['connection']>()
  async function read(sql: string, args: (number | string)[], signal: AbortSignal) {
    signal.throwIfAborted()
    const connection = await pool.getConnection()
    // mysql2의 소켓을 닫는 것만으로 이미 대기 중인 query Promise가 끝나지 않을 수 있다.
    const cancelled = Promise.withResolvers<never>()
    const abort = () => cancelled.reject(signal.reason)
    try {
      signal.throwIfAborted()
      signal.addEventListener('abort', abort, { once: true })
      if (!readOnly.has(connection.connection)) {
        await Promise.race([connection.query('SET SESSION TRANSACTION READ ONLY'), cancelled.promise])
        readOnly.add(connection.connection)
        signal.throwIfAborted()
      }
      const [rows] = await Promise.race([connection.query<RowDataPacket[]>(sql, args), cancelled.promise])
      signal.throwIfAborted()
      return rows
    } finally {
      signal.removeEventListener('abort', abort)
      if (signal.aborted || !readOnly.has(connection.connection)) connection.destroy()
      else connection.release()
    }
  }

  // 조회 전용 계정의 테이블 접근까지 검사하고 오류에 포함된 호스트와 계정은 숨긴다.
  try {
    await read('SELECT 1 FROM recordings LIMIT 1', [], AbortSignal.timeout(1000))
  } catch {
    await pool.end().catch(() => {})
    throw new Error('회사 조회 DB 연결 실패')
  }

  return { ...recordingQueries(read), close: () => pool.end() }
}
