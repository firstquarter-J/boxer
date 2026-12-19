import type {MapPin, MapTone} from "./fleet-map-canvas";
import type {Country, HospitalEntry as Site} from "./fleet-map";
import {distance} from "./fleet-route";

export const modes = {
  monitor: "상태 관제", recordings: "녹화량", alerts: "장애 빈도", versions: "앱 버전",
  installs: "설치 현황", trip: "출장", market: "사업 분석", playback: "과거 재생",
} as const;
export type Mode = keyof typeof modes;
export const filters = {
  all: "전체", attention: "확인 필요", healthy: "양호", unknown: "미확인", offline: "연결 끊김",
  critical: "녹화 불가 확인", servicing: "조치 중", planned: "방문 예정", zero: "녹화 0건",
  openZero: "진료 중 0건", drop: "급감 후보", captureboard: "캡처보드", recording: "녹화 이상",
  alerts: "최근 7일 알림", repeated: "2회 이상", requested: "요청 수신", success: "버전 확인",
  afterAlert: "버전 변경 후 알림", failed: "요청 실패", older: "이전 버전", paid: "유료", free: "무료", changed: "대수 변동",
  recordings: "녹화량", versions: "버전 분포",
};
export type Filter = keyof typeof filters;
export const workLabels = {
  blocked: "녹화 불가 확인", planned: "방문 예정", servicing: "조치 시작", visited: "현장 방문",
  camera: "캡처보드 교체", led: "LED 교체", scanner: "스캐너 교체", box: "본체 교체", resolved: "조치 완료",
};
export type Work = {
  state?: keyof typeof workLabels; since?: string; revision: number;
  events: {action: keyof typeof workLabels; at: string}[];
};
type VersionStats = {count: number; attention: number; unknown: number; changed: number; afterAlert: number};
type Versions = Record<string, VersionStats>;
export type Metrics = {
  region?: string | null; contract?: "paid" | "free" | null; recordings?: number | null;
  baseline?: number | null; openNow?: boolean | null;
  alerts?: {captureboard?: number; recording?: number} | null;
  updates?: {requested?: number; success?: number; failed?: number} | null;
  versions: Versions; disconnected: number; attentionSince?: string | null; offlineSince?: string | null;
  added?: number | null; removed?: number | null;
};
export type Intent = {
  filter: Filter | "refine" | "compare" | "unsupported"; minimum?: number; follow?: boolean;
  country?: Country; region?: string; version?: string;
};
export type Conditions = {filters: Filter[]; region?: string; version?: string; minimum?: number};
export const empty: Conditions = {filters: []};
const recordingFilters: Filter[] = ["recordings", "zero", "openZero", "drop"];
const incidentFilters: Filter[] = ["alerts", "repeated", "captureboard", "recording"];

export function asMode(filter: Filter): Mode {
  if (recordingFilters.includes(filter)) return "recordings";
  if (incidentFilters.includes(filter)) return "alerts";
  if (["requested", "success", "failed", "afterAlert", "older", "versions"].includes(filter)) return "versions";
  if (["free", "paid", "changed"].includes(filter)) return "installs";
  return "monitor";
}

export function refine(current: Conditions, intent: Intent): Conditions | null {
  const key = intent.filter;
  if (key === "unsupported") return null;
  if (key === "all") return empty;
  const next = intent.follow ? {...current} : {...empty};
  if (key !== "refine" && key !== "compare") {
    if (!Object.hasOwn(filters, key)) return null;
    next.filters = Array.from(new Set([...next.filters, key]));
  }
  if (intent.region) next.region = intent.region;
  if (intent.version) next.version = intent.version;
  if (intent.minimum != null) {
    if (!next.filters.some((k) => incidentFilters.includes(k) || k === "recordings")) return null;
    next.minimum = intent.minimum;
  }
  return next;
}

export function label(criteria: Conditions) {
  return [criteria.region, ...criteria.filters.map(key => filters[key]), criteria.version,
    criteria.minimum != null ? criteria.minimum + "건 이상" : ""].filter(Boolean).join(" / ");
}

export function alertCount(m?: Metrics | null, filter?: Filter) {
  if (!m?.alerts) return null;
  if (filter === "recording" || filter === "captureboard") return m.alerts[filter] ?? 0;
  return (m.alerts.captureboard ?? 0) + (m.alerts.recording ?? 0);
}

export function metric(item: Site, mode: Mode, filter?: Filter) {
  if (mode === "recordings") return item.metrics?.recordings ?? null;
  if (mode === "alerts") return alertCount(item.metrics, filter);
  if (mode === "installs") return item.deviceCount;
  return null;
}

export function tone(item: Site): MapTone {
  if (item.work?.state === "blocked") return "critical";
  if (item.work?.state === "servicing") return "servicing";
  if (item.metrics?.updates?.requested && !item.counts.attention) return "updating";
  return item.status;
}

export function needsAttention(item: Site) {
  return item.counts.attention > 0 || ["blocked", "planned", "servicing"].includes(item.work?.state ?? "");
}

export function isDrop(m?: Metrics | null) {
  // 같은 요일 4주 평균에 최소 표본을 두며 휴진이나 원천 누락을 급감으로 단정하지 않는다.
  return m?.recordings != null && m.baseline != null && m.baseline >= 5 && m.openNow !== false
    && m.recordings <= m.baseline * 0.5;
}

export const versionSort = (a: string, b: string) => b.localeCompare(a, "en", {numeric: true});
export function versions(sites: Site[]) {
  const values = new Map<string, VersionStats>();
  for (const site of sites) for (const [key, row] of Object.entries(site.metrics?.versions ?? {})) {
    const v = values.get(key) ?? {count: 0, attention: 0, unknown: 0, changed: 0, afterAlert: 0};
    v.unknown += row.unknown;
    v.changed += row.changed;
    v.afterAlert += row.afterAlert;
    v.count += row.count;
    v.attention += row.attention;
    values.set(key, v);
  }
  return Array.from(values).sort(([a], [b]) => versionSort(a, b));
}

export const numericVersion = (value: string) => /^\d+\.\d+\.\d+$/.test(value);

export function matches(s: Site, q: Conditions, highest?: string) {
  const m = s.metrics;
  if (q.region && !(m?.region ?? "").includes(q.region)) return false;
  if (q.version && !m?.versions[q.version]) return false;
  return q.filters.every((key) => {
    switch (key) {
      case "healthy": return s.status === "healthy" && !needsAttention(s);
      case "unknown": return s.counts.unknown > 0 && s.source !== "directory";
      case "attention": return needsAttention(s);
      case "offline": return !!m?.disconnected;
      case "critical": return s.work?.state === "blocked";
      case "servicing": case "planned": return s.work?.state === key;
      case "drop": return isDrop(m);
      case "zero": return m?.recordings === 0;
      case "openZero": return m?.recordings === 0 && m.openNow === true;
      case "recordings": return m?.recordings != null && m.recordings >= (q.minimum ?? 0);
      case "repeated": case "alerts": case "captureboard": case "recording":
        return (alertCount(m, key) ?? -1) >= (q.minimum ?? (key === "repeated" ? 2 : 1));
      case "success": case "failed": case "requested": return !!m?.updates?.[key];
      case "afterAlert": return Object.values(m?.versions ?? {}).some(row => row.afterAlert > 0);
      case "versions": return !!m && Object.keys(m.versions).length > 0;
      case "older": return !!highest && Object.keys(m?.versions ?? {}).some(v => numericVersion(v) && versionSort(v, highest) > 0);
      case "paid": case "free": return m?.contract === key;
      case "changed": return !!m?.added || !!m?.removed;
      case "all": return true;
    }
  });
}

export function mapPins(sites: Site[], mode: Mode, filter: Filter | undefined,
  highest: Map<Country, string | undefined>, version?: string): MapPin[] {
  const numeric = ["recordings", "alerts", "installs"].includes(mode);
  const max = numeric ? Math.max(1, ...sites.map(s => metric(s, mode, filter) ?? 0)) : 1;
  return sites.flatMap((s): MapPin[] => {
    if (!s.location) return [];
    const amount = metric(s, mode, filter);
    const target = version || highest.get(s.country);
    const dist = s.metrics?.versions;
    // 버전 화면은 국가별로 기준 버전을 선택하고 버전 미보고 장비를 임의로 이전 버전으로 세지 않는다.
    const known = s.deviceCount - (dist?.unknown?.count ?? 0);
    const ratio = dist && target && (known || target === "unknown")
      ? (dist[target]?.count ?? 0) / (target === "unknown" ? s.deviceCount : known) : undefined;
    const intensity = mode === "versions" ? ratio : amount == null ? undefined : Math.sqrt(amount / max);
    const age = Date.parse(s.asOf) - Date.parse(s.metrics?.attentionSince ?? "");
    return [{...s.location, id: s.key, label: s.hospitalName, status: s.status, estimated: s.locationKind === "interpolated",
      tone: (numeric || mode === "versions") && intensity == null ? "unknown" : tone(s), intensity,
      pulse: !numeric && mode !== "versions" && s.source !== "history" && (tone(s) === "critical" || (age >= 0 && age < 180000))}];
  });
}

export function regionalIssues(sites: Site[]) {
  // 시간과 거리가 가까운 병원을 후보로만 표시한다. 공통 원인은 별도 확인이 필요하다.
  const offline = sites.filter(s => s.metrics?.disconnected && s.metrics.offlineSince && s.location);
  return offline.filter(s => offline.some(t => s.key !== t.key && s.country === t.country
    && Math.abs(Date.parse(s.metrics!.offlineSince!) - Date.parse(t.metrics!.offlineSince!)) <= 5 * 60000
    && distance(s.location!, t.location!) <= 10));
}
