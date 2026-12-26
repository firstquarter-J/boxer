import { randomUUID } from 'node:crypto'
import { DatabaseSync } from 'node:sqlite'
import { readConfig } from '../config.js'
import { type RecordingRange, recordingQueries } from '../integrations/company/recordings.js'

export const token = randomUUID()
export const webToken = randomUUID()
export const channel = { type: 'slack', organization: 'demo', conversation: 'test' }
const actor = {
  user: 'tester',
  organization: 'demo',
  conversation: 'test',
  products: ['mommybox'],
  permissions: ['assistant.turn.read'],
}

/** 데모 자격만 사용한다. 실제 DB 접속 설정이나 슬랙 토큰은 읽지 않는다. */
export function recordingConfig(country = 'kr') {
  return readConfig({
    BOXER_DEPLOYMENT: 'company',
    BOXER_COMPANY_COUNTRY: country,
    BOXER_COMPANY_TIMEZONE: country === 'kr' ? 'Asia/Seoul' : 'America/Los_Angeles',
    BOXER_ENABLED_SKILLS: country === 'kr' ? 'recording_count,product_knowledge' : 'recording_count',
    BOXER_NEXT_DB_HOST: '127.0.0.1',
    BOXER_NEXT_DB_USER: 'sample',
    BOXER_NEXT_DB_PASSWORD: randomUUID(),
    BOXER_NEXT_DB_NAME: 'sample',
    BOXER_CALLERS_JSON: JSON.stringify([
      { ...actor, token, channel: 'slack' },
      ...(country === 'kr' ? [{ ...actor, token: webToken, channel: 'web' }] : []),
    ]),
  })
}

/** 한국 24시간과 미국 23, 25시간 날짜에 같은 경계 사례를 넣는다. 쿼리는 회사 모듈의 SQL 그대로 실행한다. */
export function sampleRecordings() {
  const db = new DatabaseSync(':memory:')
  db.exec(`
    CREATE TABLE hospitals (seq INTEGER PRIMARY KEY, hospitalName TEXT);
    INSERT INTO hospitals VALUES
      (1, '예시제일병원'), (2, '예시여성병원'), (3, '한빛 병원'),
      (4, '서울한빛병원'), (5, '동명의원'), (6, '동명의원'),
      (7, '한\u00a0사랑병원'), (8, '서울한사랑병원'), (9, '사랑병원'),
      (10, '새봄 의원'), (11, '새 봄의원');
    CREATE TABLE hospital_rooms (seq INTEGER PRIMARY KEY, hospitalSeq INTEGER, roomName TEXT);
    INSERT INTO hospital_rooms VALUES
      (11, 1, '2진료실'), (12, 1, '12진료실'), (13, 1, '3진료실'), (14, 1, '3진료실'),
      (21, 2, '2진료실'), (22, 2, '5진료실');
    CREATE TABLE recordings (
      recordedAt TEXT, createdAt TEXT, fullBarcode TEXT, streamingStatus INTEGER,
      deletedAt TEXT, hospitalSeq INTEGER, hospitalRoomSeq INTEGER
    );
  `)
  const insert = db.prepare('INSERT INTO recordings VALUES (?, ?, ?, ?, ?, ?, ?)')
  for (const [before, start, last, end] of [
    ['2026-12-24 14:59:59', '2026-12-24 15:00:00', '2026-12-25 14:59:59.999999', '2026-12-25 15:00:00'],
    ['2026-03-08 07:59:59', '2026-03-08 08:00:00', '2026-03-09 06:59:59.999999', '2026-03-09 07:00:00'],
    ['2026-11-01 06:59:59', '2026-11-01 07:00:00', '2026-11-02 07:59:59.999999', '2026-11-02 08:00:00'],
  ] as const) {
    const middle = Temporal.Instant.from(`${start.replace(' ', 'T')}Z`)
      .add({ hours: 1 })
      .toString()
      .slice(0, -1)
      .replace('T', ' ')
    // 경계 안의 1번 병원 4건에는 진료실 미지정 건도 포함한다. 2번 병원에 11번
    // 진료실을 잘못 기록한 행을 두어 진료실 번호만으로 집계하는 오류를 잡는다.
    const rows: [string | null, number, number | null][] = [
      [before, 1, 11],
      [start, 1, 11],
      [last, 1, 11],
      [end, 1, 11],
      [null, 1, 11],
      [middle, 1, 12],
      [middle, 1, null],
      [middle, 2, 11],
    ]
    for (let i = 0; i < 27; i++) rows.push([middle, 2, 21])
    for (const [i, [value, hospital, room]] of rows.entries()) {
      insert.run(value, start, 'demo', i % 2, i === 1 ? start : null, hospital, room)
    }
  }
  const statements: string[] = []
  const ranges: RecordingRange[] = []
  const queries = recordingQueries(async (sql, args, signal) => {
    signal.throwIfAborted()
    statements.push(sql)
    return db.prepare(sql).all(...args)
  })
  const countRecordings: typeof queries.countRecordings = async (range, signal) => {
    signal.throwIfAborted()
    ranges.push(range)
    return queries.countRecordings(range, signal)
  }
  return { ...queries, statements, ranges, countRecordings, close: async () => db.close() }
}

export function post(message: string, web = false) {
  return {
    method: 'POST' as const,
    url: '/questions',
    headers: {
      authorization: `Bearer ${web ? webToken : token}`,
      'x-boxer-country': 'kr',
    },
    payload: {
      request_id: randomUUID(),
      user: { id: actor.user },
      channel: web ? { ...channel, type: 'web' } : channel,
      message,
      context: [],
    },
  }
}
