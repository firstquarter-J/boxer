import {useEffect, useRef, useState, type FormEvent} from "react";
import {formatTime, post} from "./api";
import {Icon} from "./icons";
import {
  alertCount, filters, label, needsAttention, regionalIssues, versions, workLabels,
  type Conditions, type Filter, type Intent, type Mode, type Work,
} from "./fleet-insights";
import type {HospitalEntry as Site} from "./fleet-map";
import "./fleet-operations.css";

const presets: Partial<Record<Mode, Filter[]>> = {
  monitor: ["all", "attention", "offline", "critical", "unknown", "healthy", "servicing", "planned"],
  recordings: ["all", "zero", "drop", "openZero"],
  alerts: ["all", "captureboard", "recording", "repeated"],
  versions: ["all", "older", "requested", "success", "failed", "afterAlert"],
  installs: ["all", "paid", "free", "changed"],
};
const examples = ["서울에서 오늘 녹화가 없는 병원", "최근 일주일 캡처보드 장애", "그중 두 번 이상", "이 병원들 공통점은?"];

export function OperatorQuery({csrf, onIntent, onError}: {
  csrf: string; onIntent: (intent: Intent) => boolean; onError: (e: unknown) => void;
}) {
  const [text, setText] = useState("");
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  // 국가나 분석 모드를 바꾼 뒤 이전 질문이 새 화면의 조건을 덮지 않게 한다.
  const pending = useRef<AbortController | null>(null);
  useEffect(() => () => pending.current?.abort(), []);
  async function search(question: string) {
    if (!question.trim() || busy) return;
    setBusy(true);
    setMessage("");
    const controller = new AbortController();
    pending.current = controller;
    try {
      const result = await post<Intent>("/api/fleet-map/interpret", csrf, {question}, controller.signal);
      if (controller.signal.aborted) return;
      if (onIntent(result)) setText("");
      else setMessage("조회 기간이나 조건을 확인해 주세요. 장비 제어는 지원하지 않습니다.");
    } catch (e) {
      if (controller.signal.aborted) return;
      onError(e);
      setMessage("질문을 해석하지 못했습니다. 잠시 후 다시 시도해 주세요.");
    } finally {setBusy(false);}
  }
  return <div className="ops-query">
    <form onSubmit={e => {e.preventDefault(); void search(text);}}>
      <input maxLength={250} value={text} aria-label="박서 지도 질문" disabled={busy}
        onChange={e => setText(e.target.value)} placeholder={busy ? "질문 해석 중" : "예) 오늘 녹화량이 급감한 곳은?"}/>
      <button aria-label="지도 질문 보내기" disabled={busy || !text.trim()}><Icon name="send" size={17}/></button>
    </form>
    <div className="ops-examples">{examples.map(item => <button key={item} disabled={busy}
      onClick={() => void search(item)}>{item}</button>)}</div>
    {message && <p role="alert">{message}</p>}
  </div>;
}

function VersionStats({items, active, onVersion}: {
  items: Site[]; active?: string; onVersion: (v?: string) => void;
}) {
  const rows = versions(items);
  return <section className="ops-section"><h3>앱 버전별 확인 필요 비율</h3>
    <p>아래 표는 선택 국가 전체 기준입니다. 핀 색상은 버전 확인 장비 중 국가별 최고 버전 또는 선택 버전의 비율입니다. 배포와 장애의 인과관계는 별도 확인이 필요합니다.</p>
    {!rows.length && <p>버전 자료 없음</p>}
    {rows.map(([v, row]) => <button className="ops-row" key={v} aria-pressed={active === v}
      onClick={() => onVersion(v === active ? undefined : v)}>
      <span>{v === "unknown" ? "버전 미확인" : v}</span>
      <b>{row.count}대 / {row.count > row.unknown ? Math.round(100 * row.attention / (row.count - row.unknown)) + "% 주의" : "상태 미확인"}</b>
    </button>)}
    <p>모든 버전의 비율 계산에서 상태 미확인 장비는 제외합니다.</p>
    <h3>최근 24시간 버전 변경 후 이상</h3>
    {!rows.some(([, row]) => row.changed) && <p>연속 관측 중 확인된 버전 변경 없음</p>}
    {rows.filter(([, row]) => row.changed).map(([version, row]) =>
      <div className="ops-row" key={version}><span>{version}</span><b>알림 {row.afterAlert} / 변경 {row.changed}대</b></div>)}
  </section>;
}

function RegionStats({items, onRegion}: {items: Site[]; onRegion: (v?: string) => void}) {
  const totals = new Map<string, {sites: number; boxes: number; recordings: number; known: number}>();
  for (const s of items) {
    const region = s.metrics?.region?.split(" ")[0] || "지역 미확인";
    const row = totals.get(region) ?? {sites: 0, boxes: 0, recordings: 0, known: 0};
    row.sites++;
    row.boxes += s.deviceCount;
    if (s.metrics?.recordings != null) {row.recordings += s.metrics.recordings; row.known++;}
    totals.set(region, row);
  }
  return <section className="ops-section"><h3>지역별 병원 / 장비 / 녹화</h3>
    {Array.from(totals).sort((a,b) => b[1].boxes - a[1].boxes).map(([area, r]) =>
      <button className="ops-row" key={area} disabled={area === "지역 미확인"} onClick={() => onRegion(area)}>
        <span>{area}</span><b>{r.sites}곳 / {r.boxes}대 / {r.known === r.sites ? r.recordings + "건" : "미확인"}</b>
      </button>)}
  </section>;
}

function Compare({items}: {items: Site[]}) {
  const known = items.filter(s => s.metrics);
  const total = known.length;
  if (!total) return <p>비교 가능한 관측 자료 없음</p>;
  const facts = new Map<string, number>();
  for (const s of known) {
    const m = s.metrics!;
    const labels = [m.region?.split(" ")[0], m.contract && filters[m.contract],
      m.alerts?.captureboard && "캡처보드 이상", m.alerts?.recording && "녹화 이상",
      ...Object.keys(m.versions).filter(v => v !== "unknown").map(v => "앱 " + v)];
    for (const name of labels) if (name) facts.set(name, (facts.get(name) ?? 0) + 1);
  }
  const common = Array.from(facts).filter(([, count]) => count >= 2).sort((a,b) => b[1] - a[1]).slice(0,6);
  return <section className="ops-section"><h3>공통점 분석</h3>
    <p>관측된 {total}곳 기준, 해당 버전 보유 병원과 최근 7일 알림 비교</p>
    {common.map(([name, n]) => <div key={name} className="ops-row"><span>{name}</span><b>{n} / {total}곳</b></div>)}
    {!common.length && <p>두 곳 이상 일치하는 항목 없음</p>}
  </section>;
}

export function Analysis({mode, items, base, criteria, change, compare, heat, setHeat, open}: {
  mode: Mode; items: Site[]; base: Site[]; criteria: Conditions; change: (next: Conditions) => void;
  compare: boolean; heat: boolean; setHeat: (v: boolean) => void; open: (key: string) => void;
}) {
  const has = label(criteria);
  const weekly = items.filter(s => !!s.metrics?.alerts);
  const volumes = items.filter(s => s.metrics?.recordings != null);
  const mutations = items.filter(s => s.metrics?.added != null);
  const nearby = mode === "monitor" ? regionalIssues(items) : [];
  return <>
    {presets[mode] && <div className="ops-chips">
      {presets[mode].map(key => <button key={key} aria-pressed={key === "all" ? !has : criteria.filters.includes(key)}
        onClick={() => change(key === "all" ? {filters: []} : {filters: [key]})}>{filters[key]}</button>)}
    </div>}
    <div className="ops-result" aria-live="polite"><div><b>{items.length.toLocaleString()}곳</b> / {items.reduce((sum,s) => sum + s.deviceCount, 0).toLocaleString()}대</div>
      {has && <button onClick={() => change({filters: []})} aria-label="검색 조건 초기화">{has} ×</button>}
    </div>
    {compare && <Compare items={items}/>}
    {mode === "monitor" && <>
      <p>점검 대상 {items.filter(needsAttention).length}곳 / 명부 전용 {items.filter(s => s.source === "directory").length}곳</p>
      {nearby.length > 0 && <div className="ops-warning">인근 연결 끊김 동시 관측 {nearby.length}곳
        <p>반경 10km, 관측 시작 5분 이내. 공통 원인 확인 필요</p>
        {nearby.slice(0,5).map(s => <button key={s.key} className="ops-row" onClick={() => open(s.key)}>{s.hospitalName}</button>)}
      </div>}
    </>}
    {mode === "recordings" && <>
      <label className="ops-toggle"><input type="checkbox" checked={heat} onChange={e => setHeat(e.target.checked)}/>녹화 밀도 히트맵</label>
      <h3>{items.some(s => s.source === "history") ? "당일 누적" : "현지 오늘"} {volumes.length ? volumes.reduce((sum,s) => sum + s.metrics!.recordings!, 0).toLocaleString() + "건" : "미확인"}</h3>
      <p>집계 가능 {volumes.length}곳, 시간표 확인 {volumes.filter(s => s.metrics?.openNow != null).length}곳</p>
      <p>급감 후보는 현재 장비의 직전 4주 같은 요일, 비슷한 시각까지 평균 5건 이상에서 절반 이하로 줄어든 곳입니다. 휴진 확인 병원은 제외합니다.</p>
    </>}
    {mode === "alerts" && <p>최근 7일 캡처보드와 녹화 알림 {weekly.length ? weekly.reduce((t,s) => t + alertCount(s.metrics)!,0) + "건" : "미확인"} / 조회 {weekly.length}곳. 알림은 복구 이후에도 집계됩니다.</p>}
    {mode === "versions" && <>
      <p>최근 24시간 내 장비별 마지막 요청 근거, 최신 로그 1만 건 기준. 이전 버전은 해당 국가에서 관측된 최고 버전 미만입니다. 버전 미확인 장비와 미확정 요청은 별도입니다.</p>
      <div className="ops-chips">{(["requested","success","failed"] as const).map(k =>
        <span key={k}>{filters[k]} {items.some(s => s.metrics?.updates) ? items.reduce((n,s) => n + (s.metrics?.updates?.[k] ?? 0),0) + "대" : "미확인"}</span>)}</div>
      <VersionStats items={base} active={criteria.version} onVersion={version => change({...criteria, version})}/>
    </>}
    {mode === "installs" && <>
      <p>유료 {items.filter(s=>s.metrics?.contract === "paid").length}곳 / 무료 {items.filter(s=>s.metrics?.contract === "free").length}곳 / 미확인 {items.filter(s=>!s.metrics?.contract).length}곳</p>
      <p>한국의 유료, 무료 구분은 장비 순회에 쓰는 핑크 바코드 적용일 기준입니다.</p>
      <h3>최근 30일 관리 장비 증감</h3>
      <p>{mutations.length ? "증가 " + mutations.reduce((t,s) => t + s.metrics!.added!, 0) + "대 / 감소 " + mutations.reduce((t,s) => t + s.metrics!.removed!, 0) + "대" : "관측 자료 없음"}</p>
      <p>첫 관측 이후 계속 조회된 병원만 포함합니다. 실제 설치 및 철거 일자는 별도 확인이 필요합니다.</p>
    </>}
    {(mode === "installs" || mode === "recordings") && <RegionStats items={items} onRegion={region => change({...criteria, region})}/>}
  </>;
}

export function VisitLog({site, csrf, enabled, canRecord, reload, onError}: {
  site: Site; csrf: string; enabled: boolean; canRecord: boolean; reload: () => void; onError: (e: unknown) => void;
}) {
  // 자동 갱신으로 다른 운영자의 기록을 받아도 선택 당시 병원명과 기록 번호를 유지한다.
  const [draft, setDraft] = useState<{hospitalName: string; revision: number; action: string} | null>(null);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const work: Work | undefined | null = site.work;
  const revision = work?.revision ?? 0;
  const changed = draft && (draft.hospitalName !== site.hospitalName || draft.revision !== revision);
  async function submit(e: FormEvent) {
    e.preventDefault();
    if (busy || !draft || changed || !canRecord) return;
    setBusy(true);
    try {
      await post("/api/fleet-map/" + site.country + "/hospitals/" + site.hospitalSeq + "/visits", csrf, draft);
      setMessage("현장 기록 저장 완료");
      setDraft(null);
      reload();
    } catch (err) {
      onError(err);
      setMessage(err instanceof Error ? err.message : "현장 기록을 저장할 수 없습니다.");
      reload();
    } finally {setBusy(false);}
  }
  if (!enabled) return <p className="ops-visits">현장 기록 저장소 미연결</p>;
  return <details className="ops-visits">
    <summary>현장 기록 {work?.state ? " / " + workLabels[work.state] : ""}</summary>
    {site.source !== "history" && <form onSubmit={submit}>
      <select value={changed ? "" : draft?.action ?? ""} disabled={busy || !canRecord} onChange={e => {
        const action = e.target.value;
        setDraft(action ? {hospitalName: site.hospitalName, revision, action} : null);
        setMessage("");
      }} aria-label="작업 구분">
        <option value="">작업 구분 선택</option>
        {Object.entries(workLabels).map(([id, name]) => <option key={id} value={id}>{name}</option>)}
      </select>
      <button disabled={busy || !draft || !!changed || !canRecord}>기록 저장</button>
    </form>}
    <p role="status">{changed ? "병원 정보 또는 기록 변경으로 작업 구분 재선택 필요"
      : site.source !== "history" && !canRecord ? "병원 목록 확인 후 저장 가능" : message}</p>
    {work?.events.map((event, i) => <div key={i} className="ops-row"><span>{workLabels[event.action]}</span>
      <time>{formatTime(event.at, true)}</time></div>)}
    {!work && <p>등록된 현장 기록 없음</p>}
  </details>;
}

export function HospitalMetrics({site}: {site: Site}) {
  const m = site.metrics;
  if (!m) return null;
  const elapsed = m.attentionSince ? Math.floor((Date.parse(site.asOf) - Date.parse(m.attentionSince)) / 60000) : -1;
  return <section className="ops-site">
    {elapsed >= 0 && <p>확인 필요 상태 {elapsed}분 경과</p>}
    <div>현지 녹화 {m.recordings ?? "미확인"} / 4주 평균 {m.baseline ?? "미확인"}</div>
    {m.openNow != null && <div>{m.openNow ? "진료시간" : "진료시간 외"} / 등록 시간표 기준</div>}
    {m.disconnected > 0 && <div>연결 끊김 보고 {m.disconnected}대 / 네트워크와 장비 전원 확인 필요</div>}
    {m.recordings === 0 && m.openNow === true && <div>진료시간 내 녹화 기록 없음 / 운영 여부와 업로드 상태 확인 필요</div>}
    {m.alerts && <div>7일 알림　캡처보드 {m.alerts.captureboard ?? 0}건 / 녹화 {m.alerts.recording ?? 0}건</div>}
    <div>{Object.entries(m.versions).map(([v,r]) => (v === "unknown" ? "버전 미확인" : v) + " × " + r.count).join(" / ")}</div>
    {m.updates && Object.entries(m.updates).map(([k,n]) => <span key={k}>{filters[k as Filter]} {n}대 </span>)}
  </section>;
}
