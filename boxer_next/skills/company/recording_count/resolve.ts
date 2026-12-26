import type {
  Location,
  RecordingQueries,
  RecordingRange,
} from '../../../integrations/company/recordings.js'
import type { ExecutionContext, Resolution } from '../../contract.js'
import type { RecordingCandidate } from './skill.js'

const offsets = new Map([
  ['오늘', 0],
  ['어제', 1],
  ['어저께', 1],
  ['그제', 2],
  ['그저께', 2],
])
const dayPattern = /오늘|어제|어저께|그저께|그제|\d{4}-\d{2}-\d{2}/gu

// 원문에서 검증한 날짜와 대상만 제외하고 추가 조건이 남으면 조회를 보류한다.
// '한의과'처럼 조사와 음절이 겹치는 이름도 사라지지 않도록 단어 전체만 비교한다.
const totals =
  /^(?:전사|모든|전체|총|합계|모두|전부|하루|동안|기준|초음파|동영상|영상|녹화|촬영|기록|건수|개수|수량|집계|횟수|몇|얼마나|얼마|건|개|회|평소보다|원인|이유|분석|설명|함께|좀)+(?:은|는|이|가|을|를|도|에|의|와|과|랑|이랑|하고|인지|이야|야|인가|이었어|이었지|이었나요|이에요|였어|했어|됐어|한|된|해줘|이죠|이니|이지|지)?[요]?$/u
const modifiers =
  /^(?:찍힌|찍은|찍었어|나왔어|되었어|됐어|했어|된|있어|적은|많은|(?:알려|보여|확인해|해)(?:줘|줘요|주세요|줄래))$/u

function hasExtraScope(message: string) {
  const words = message.replace(dayPattern, ' ').split(/[\s,.?!]+/u)
  return words.some((word) => word && word !== '에' && !totals.test(word) && !modifiers.test(word))
}

/** 현지 자정을 각각 UTC로 변환한다. 시작에 24시간을 더하면 미국의 서머타임 전환일에 한 시간이 틀린다. */
function midnight(day: Temporal.PlainDate, zone: string) {
  return day
    .toZonedDateTime(zone)
    .toInstant()
    .toString({ smallestUnit: 'second' })
    .replace('T', ' ')
    .slice(0, -1)
}

/** 모델이 공백을 바꿨어도 원문 표기로 DB에 조회한다. 더 긴 이름의 일부를 잘라 쓰지 않는다. */
function takeName(message: string, candidate: string) {
  // '어제 오늘'의 오늘, '어제 전체'의 전체를 장소로 소비하면 날짜나 범위가 바뀐다.
  // '오늘병원'과 같이 단어의 일부인 경우에는 병원명 전체를 그대로 대조한다.
  if (candidate.match(dayPattern)?.includes(candidate) || totals.test(candidate)) return
  const literal = Array.from(candidate.replace(/\s/gu, ''), (ch) =>
    ch.replace(/[\\^$.*+?()[\]{}|]/gu, '\\$&'),
  ).join('\\s*')
  const pattern = new RegExp(`(?:^|[\\s,])(${literal})(?:에서|의|에|은|는|만)?(?=$|[\\s,.?!])`, 'u')
  const match = pattern.exec(message)
  if (!match?.[1]) return
  return { name: match[1], rest: message.replace(pattern, ' ') }
}

// 이름은 확인 질문과 집계 제목에만 쓴다. 링크나 멘션 등 채널 제어 문자를 전달하지 않는다.
function displayName({ name }: Location) {
  const label = name.replace(/\s+/gu, ' ')
  if (/^[\p{L}\p{M}\p{N} ()_+%-]+$/u.test(label)) return label
}

function askHospital(matches: Location[]): Resolution<never> {
  if (!matches.length)
    return { status: 'needs_input', question: '일치하는 병원이 없어. 등록된 병원명을 알려줄래?' }
  const names = [...new Set(matches.map(displayName))]
  if (names.includes(undefined))
    return { status: 'needs_input', question: '일치하는 병원이 여러 곳이야. 병원명을 더 자세히 알려줄래?' }
  if (names.length === 1)
    return {
      status: 'needs_input',
      question: '같은 이름의 병원이 여러 곳이야. 지역이나 지점이 포함된 병원명을 알려줄래?',
    }
  if (matches.length > 3)
    return {
      status: 'needs_input',
      question: `${names.slice(0, 3).join(', ')} 등 여러 곳이 있어. 병원명을 더 자세히 알려줄래?`,
    }
  return { status: 'needs_input', question: `${names.join(', ')} 중 어느 병원인지 알려줄래?` }
}

type Context = ExecutionContext & { message: string } & Pick<
    RecordingQueries,
    'findHospitals' | 'findRooms'
  >

/** 원문과 날짜를 먼저 대조한 뒤 병원, 해당 병원의 진료실 순서로 확인한다.
 * 한 단계라도 모호하면 더 넓은 범위로 집계하지 않는다. DB 오류는 공통 실행기가 처리한다. */
export async function resolve(
  { day, hospital, room }: RecordingCandidate,
  { message, requestedAt, timeZone, signal, findHospitals, findRooms }: Context,
): Promise<Resolution<RecordingRange>> {
  if (!timeZone || requestedAt === undefined) return { status: 'denied' }
  if ((!hospital && (room || /진료실/u.test(message))) || (hospital && /진료실|^\d+$/u.test(hospital))) {
    return { status: 'needs_input', question: '조회할 병원 이름을 알려줄래?' }
  }
  const site = hospital ? takeName(message, hospital) : undefined
  if (hospital && !site) return { status: 'needs_input', question: '조회할 병원 이름을 다시 알려줄래?' }
  const rest = site?.rest ?? message
  const unit = room ? takeName(rest, room) : undefined
  if ((room && !unit) || (!room && /진료실/u.test(rest)))
    return { status: 'needs_input', question: '정확한 진료실 이름을 알려줄래?' }
  const remaining = unit?.rest ?? rest
  const dates = remaining.match(dayPattern)
  if (dates?.length !== 1 || dates[0] !== day) {
    return { status: 'needs_input', question: '녹화 건수를 확인할 날짜를 하루만 알려줄래?' }
  }
  if (hasExtraScope(remaining)) {
    return {
      status: 'needs_input',
      question: '하루 기준으로 집계할 병원이나 진료실 등 조회 범위를 다시 알려줄래?',
    }
  }

  let date: Temporal.PlainDate
  let range: { start: string; end: string }
  try {
    const offset = offsets.get(day)
    date =
      offset === undefined
        ? Temporal.PlainDate.from(day)
        : Temporal.Instant.fromEpochMilliseconds(requestedAt)
            .toZonedDateTimeISO(timeZone)
            .toPlainDate()
            .subtract({ days: offset })
    if (date.year < 1000 || date.toString() === '9999-12-31') throw new RangeError()
    range = { start: midnight(date, timeZone), end: midnight(date.add({ days: 1 }), timeZone) }
  } catch {
    return { status: 'needs_input', question: '달력에 있는 날짜를 YYYY-MM-DD로 알려줄래?' }
  }

  if (!site) return { status: 'resolved', verifiedDate: date, input: range }
  signal.throwIfAborted()
  const sites = await findHospitals(site.name, signal)
  const selected = sites[0]
  if (!selected || sites.length !== 1) return askHospital(sites)
  const input = { ...range, hospitalId: selected.id }
  const label = displayName(selected) ?? '선택한 병원'
  if (!unit) return { status: 'resolved', verifiedDate: date, verifiedScope: label, input }

  signal.throwIfAborted()
  const rooms = await findRooms(selected.id, unit.name, signal)
  const target = rooms[0]
  if (!target || rooms.length !== 1) {
    const reason = rooms.length ? '같은 이름의 진료실이 여러 곳이야.' : '일치하는 진료실이 없어.'
    return { status: 'needs_input', question: `${reason} 해당 병원의 진료실 이름을 다시 알려줄래?` }
  }
  return {
    status: 'resolved',
    verifiedDate: date,
    verifiedScope: `${label} ${displayName(target) ?? '선택한 진료실'}`,
    input: { ...input, roomId: target.id },
  }
}
