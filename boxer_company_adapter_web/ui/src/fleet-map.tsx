import {useCallback, useEffect, useMemo, useRef, useState, type ReactNode} from "react";
import {formatTime, recordingCountLabel, request, statusLabels, statusOrder, type Device, type DeviceStatus} from "./api";
import {DeviceStatusBadge, unavailableSources} from "./fleet";
import {FleetMapCanvas, pinExtent, type Coordinate, type Extent, type MapFocus, type MapPin} from "./fleet-map-canvas";
import {Icon} from "./icons";
import "./fleet-map.css";
import {Analysis, HospitalMetrics, OperatorQuery, VisitLog} from "./fleet-operations";
import {
  asMode, empty, label, mapPins, matches, metric, modes, needsAttention, numericVersion, refine, tone, versions,
  type Conditions, type Intent, type Metrics, type Mode, type Work,
} from "./fleet-insights";
import {TripPlanner} from "./fleet-route";
import {MarketCoverage} from "./fleet-market";
import {ReplayBar} from "./fleet-time";

export type Country = "kr" | "us" | "id" | "vn";
type Source = "live" | "directory" | "history";
type Hospital = {
  metrics?: Metrics | null;
  work?: Work | null;
  hospitalSeq: number;
  hospitalName: string;
  lat: number | null;
  lng: number | null;
  locationVerified: boolean;
  locationKind?: "facility" | "address" | "interpolated" | "pending" | null;
  siteCountry?: "us" | "mx" | "id" | "vn" | null;
  deviceCount: number;
  counts: Record<DeviceStatus, number>;
};
type CountrySnapshot = {
  historyStart?: string | null;
  historyEnd?: string | null;
  country: Country;
  status: "ready" | "unavailable";
  source: Source | null;
  asOf: string | null;
  sourceErrors: string[];
  hospitals: Hospital[];
};
type HospitalDetails = {
  source: Source;
  verifiedAddress: string | null;
  directoryAddress?: string | null;
  locationSource?: string | null;
  locationUrl?: string | null;
  asOf: string;
  sourceErrors: string[];
  hospital: Hospital;
  devices: Device[];
};
export type HospitalEntry = Hospital & {
  source: Source | null;
  asOf: string;
  country: Country;
  key: string;
  location: Coordinate | null;
  status: DeviceStatus;
  searchName: string;
};

const worldExtent = {west: -180, east: 180, south: -56, north: 73};
const seoulExtent = {west: 126.75, east: 127.2, south: 37.418, north: 37.71};
const countries: {id: Country; label: string; flag: string; extent: Extent}[] = [
  {id: "kr", label: "한국", flag: "🇰🇷", extent: {west: 124.5, east: 130.9, south: 32.8, north: 38.7}},
  {id: "us", label: "미국", flag: "🇺🇸", extent: {west: -127, east: -65, south: 23, north: 50}},
  {id: "id", label: "인도네시아", flag: "🇮🇩", extent: {west: 94, east: 142, south: -12, north: 7}},
  {id: "vn", label: "베트남", flag: "🇻🇳", extent: {west: 101, east: 111, south: 7, north: 24}},
];
const localeNumber = new Intl.NumberFormat("ko-KR");
const pageSize = 35;
const refreshInterval = 60_000;

// SQLite 관측 시각은 마이크로초, 브라우저 슬라이더는 밀리초다. 마지막 관측이 잘리지 않게 맞춘다.
function rangeEnd(iso: string) {
  return Date.parse(iso) + (/\.\d{3}\d*[1-9]\d*(?:Z|[+-])/.test(iso) ? 1 : 0);
}

function coordinate(item: Hospital): Coordinate | null {
  return typeof item.lng === "number" && typeof item.lat === "number" &&
    Math.abs(item.lng) <= 180 && Math.abs(item.lat) <= 90 && (item.lng !== 0 || item.lat !== 0)
    ? {lng: item.lng, lat: item.lat} : null;
}

function deviceTotal(hospitals: Hospital[]) {
  return localeNumber.format(hospitals.reduce((sum, item) => sum + item.deviceCount, 0));
}

function countryName(country: Country) {
  return countries.find(({id}) => id === country)?.label;
}

function siteLabel(item: HospitalEntry) {
  return item.siteCountry === "mx" ? "멕시코 (미국 서버)" : countryName(item.country);
}

const locationLabels = {
  facility: "기관 위치 확인", address: "주소 기준 위치", interpolated: "도로 구간 추정 위치", pending: "위치 미확인",
};

function deviceFacts(device: Device, country: Country) {
  return <dl className="fleet-map-device-facts">
    <div><dt>마지막 보고</dt><dd>{formatTime(device.lastReportedAt)}</dd></div>
    {country === "kr"
      ? <div><dt>녹화 수</dt><dd>{recordingCountLabel(device.recordingCount)}</dd></div>
      : <div><dt>판정 사유</dt><dd>{device.reason}</dd></div>}
  </dl>;
}

function sourceWarning(snapshot: CountrySnapshot | HospitalDetails) {
  if (snapshot.sourceErrors.includes("history")) return "해당 시각 관측 기록 없음";
  if (snapshot.sourceErrors.includes("api")) return "상태 조회 실패";
  return snapshot.sourceErrors.length ? `${unavailableSources(snapshot.sourceErrors)} 조회 불가` : "";
}

// 장비 상태나 녹화 지표 장애는 명부 검증과 분리한다. API 장애로 대체된 명부는 조회만 가능하다.
function hasCurrentDirectory(snapshot?: CountrySnapshot | HospitalDetails | null) {
  return !!snapshot && !snapshot.sourceErrors.some(source => ["api", "inventory", "directory"].includes(source));
}

function updateLabel(snapshot: CountrySnapshot) {
  if (snapshot.status !== "ready") return sourceWarning(snapshot) || "조회 불가";
  if (snapshot.source === "directory") return [sourceWarning(snapshot), "명부 기준"].filter(Boolean).join(", ");
  return [formatTime(snapshot.asOf, true), sourceWarning(snapshot)].filter(Boolean).join(" ");
}

function MapSources({snapshots}: {snapshots: CountrySnapshot[]}) {
  const directory = snapshots.filter((item) => item.source === "directory" && !item.sourceErrors.length);
  const current = snapshots.filter((item) => !directory.includes(item));
  return <>
    {current.length > 0 && <div className="fleet-map-updates">
      {current.map((item) => <span key={item.country} className={item.sourceErrors.length || item.status !== "ready" ? "warning" : ""}>
        {countryName(item.country)} {updateLabel(item)}
      </span>)}
      {current.some((item) => item.source === "live") && <span>(한국 시간)</span>}
    </div>}
    {directory.length > 0 && <div>{directory.map(({country}) => countryName(country)).join(", ")} 장비 수는 등록 명부 기준</div>}
  </>;
}

function HospitalPanel({hospital, details, error, onClose, onRetry, onOpenDevice, children}: {
  children: ReactNode;
  hospital: HospitalEntry;
  details: HospitalDetails | null;
  error: string;
  onClose: () => void;
  onRetry: () => void;
  onOpenDevice: (deviceSeq: number) => void;
}) {
  const summary = details?.hospital ?? hospital;
  const kind = summary.locationKind;
  // 미국 병원은 검토한 위치와 현재 장비 상태를 함께 표시한다.
  const live = details?.source === "live";
  const historical = hospital.source === "history";
  const address = details?.verifiedAddress || details?.directoryAddress;
  return <section className="fleet-map-hospital" aria-labelledby="map-hospital-title">
    <header className="fleet-map-hospital-heading">
      <span className="fleet-map-hospital-icon"><Icon name="hospital" size={21}/></span>
      <div><p className="fleet-map-context">{siteLabel(hospital)} 병원
        {kind ? ` / ${locationLabels[kind]}` : summary.locationVerified && " / 박서 위치 확인"}</p>
        <h2 id="map-hospital-title">{summary.hospitalName}</h2>
        {address && <p className="fleet-map-address">{address}</p>}
      </div>
      <button className="control icon-only" type="button" aria-label="병원 상세 닫기" onClick={onClose}><Icon name="close" size={17}/></button>
    </header>
    {!error && <div className="fleet-map-hospital-metrics">
      <strong>장비 {localeNumber.format(summary.deviceCount)}대</strong>
      {(historical || live) && statusOrder.map((status) => <span key={status} className={`fleet-map-count ${status}`}>
        <i/>{statusLabels[status]} {localeNumber.format(summary.counts[status])}
      </span>)}
    </div>}
    <div className="fleet-map-hospital-body">
      {!error && <><HospitalMetrics site={hospital}/>{children}</>}
      {historical ? <div className="fleet-map-inline-message">과거 병원 집계 / {formatTime(hospital.asOf, true)} (한국 시간)</div>
        : error ? <div className="fleet-map-inline-message" role="alert"><p>{error}</p>
        <button className="control" onClick={onRetry}>상세 새로고침</button>
      </div> : !details ? <p className="fleet-map-inline-message" role="status">병원 상세 조회 중</p> : <>
        <div className="fleet-map-detail-meta">
          <span>{live ? "조회 기준" : "명부 기준"} {formatTime(details.asOf)} (한국 시간)</span>
          {details.sourceErrors.length > 0 && <span>{sourceWarning(details)}</span>}
        </div>
        {live && (details.devices.length ? <ul className="fleet-map-devices">
          {details.devices.map((device) => <li key={device.deviceSeq} className="fleet-map-device">
            <div className="fleet-map-device-top">
              <div><strong>{device.deviceName}</strong>{device.roomName && <p>{device.roomName}</p>}</div>
              <DeviceStatusBadge status={device.status}/>
            </div>
            {deviceFacts(device, hospital.country)}
            <p className="ops-device-version">앱 {device.version || "버전 미확인"} / {device.reason}</p>
            {hospital.country === "kr" && <button className="text-button" onClick={() => onOpenDevice(device.deviceSeq)}>
              장비 상세<Icon name="chevron" size={13}/>
            </button>}
          </li>)}
        </ul> : <p className="fleet-map-inline-message">등록 장비 없음</p>)}
        {(!live || details.locationUrl) && <div className="fleet-map-directory-info">
          {!live && !details.sourceErrors.length && <p>해외 장비 실시간 정보 미연결</p>}
          {details.locationUrl && <a href={details.locationUrl} target="_blank" rel="noopener noreferrer">
            위치 출처 {details.locationSource?.replace(/ \/ [a-f0-9-]{36}$/i, "")}
          </a>}
          {details.locationSource?.includes("OpenStreetMap") && <p>
            <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">
              © OpenStreetMap contributors
            </a>
          </p>}
        </div>}
      </>}
    </div>
  </section>;
}

function HospitalDrawer({children, compact, onClose}: {children: ReactNode; compact: boolean; onClose: () => void}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const element = dialog.current;
    if (!compact || !element) return;
    element.showModal();
    return () => element.close();
  }, [compact]);

  if (!compact) return children;
  return <dialog className="fleet-map-sheet" ref={dialog} aria-labelledby="map-hospital-title"
    onCancel={(event) => {event.preventDefault(); onClose();}}
    onClick={(event) => {if (event.target === dialog.current) onClose();}}>
    {children}
  </dialog>;
}

function useCompactMap() {
  const [compact, setCompact] = useState(() => window.matchMedia("(max-width: 650px)").matches);
  useEffect(() => {
    const media = window.matchMedia("(max-width: 650px)");
    const match = () => setCompact(media.matches);
    media.addEventListener("change", match);
    return () => media.removeEventListener("change", match);
  }, []);
  return compact;
}

export default function FleetMap({onOpenDevice, onSessionError, csrf}: {
  csrf: string;
  onOpenDevice: (deviceSeq: number) => void;
  onSessionError: (error: unknown) => void;
}) {
  const [frame, setFrame] = useState<{at: number | null; data: CountrySnapshot[]}>({at: null, data: []});
  const [mode, setMode] = useState<Mode>("monitor");
  const [tools, setTools] = useState(false);
  const [criteria, setCriteria] = useState<Conditions>(empty);
  const [compare, setCompare] = useState(false);
  const [heat, setHeat] = useState(true);
  const [visits, setVisits] = useState(false);
  const [hoursOk, setHoursOk] = useState(true);
  const [prospect, setProspect] = useState<(Coordinate & {label: string}) | null>(null);
  const [route, setRoute] = useState<Coordinate[]>([]);
  const [at, setAt] = useState<number | null>(null);
  const snapshots = useMemo(() => frame.at === at ? frame.data : [], [frame, at]);
  const [replay, setReplay] = useState(false);
  const [ranges, setRanges] = useState<{country: Country; start: number; end: number}[]>([]);
  const [loading, setLoading] = useState(true);
  const [failure, setFailure] = useState("");
  const [revision, setRevision] = useState(0);
  const [country, setCountry] = useState<Country | null>(null);
  const [query, setQuery] = useState("");
  const [limit, setLimit] = useState(pageSize);
  const [focus, setFocus] = useState<MapFocus | null>(worldExtent);
  const [filter, setFilter] = useState<Set<string> | "unlocated" | null>(null);
  const unlocatedOnly = filter === "unlocated";
  const [selected, setSelected] = useState<HospitalEntry | null>(null);
  const [details, setDetails] = useState<HospitalDetails | null>(null);
  const [detailError, setDetailError] = useState("");
  const [detailRevision, setDetailRevision] = useState(0);
  const retryDetail = useRef(false);
  const compact = useCompactMap();
  const [listOpen, setListOpen] = useState(false);
  const [fullscreen, setFullscreen] = useState(false);
  const page = useRef<HTMLDivElement>(null);
  const directory = useRef<HTMLDivElement>(null);

  function toggleFullscreen() {
    if (fullscreen && document.fullscreenElement === page.current) {
      void document.exitFullscreen();
    } else {
      // 브라우저 전체 화면이 지원되지 않거나 거부돼도 웹 메뉴를 숨긴 지도를 유지한다.
      if (!fullscreen && document.fullscreenEnabled) void page.current?.requestFullscreen().catch(() => {});
      setFullscreen(!fullscreen);
    }
  }

  useEffect(() => {
    const sync = () => setFullscreen(document.fullscreenElement === page.current);
    const escape = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      if (selected) {
        if (!compact) setSelected(null); // 모바일은 대화상자의 cancel 이벤트에서 닫는다.
      } else if (listOpen) setListOpen(false);
      else if (tools) setTools(false);
      else if (!document.fullscreenElement) setFullscreen(false);
    };
    document.addEventListener("fullscreenchange", sync);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("fullscreenchange", sync);
      document.removeEventListener("keydown", escape);
    };
  }, [compact, selected, listOpen, tools]);

  // 서울 맞춤 범위에는 경기도 일부가 포함되므로 현재 좌표로 행정구역을 추정하지 않는다.
  const seoulFocused = focus === seoulExtent;
  const releaseFocus = useCallback(() => setFocus(null), []);

  useEffect(() => {
    const abort = new AbortController();
    let timer: number | undefined;
    let next = 0;
    let pending = false;
    // 탭을 숨기면 예약을 멈추고, 복귀 때 갱신 시각이 지난 경우만 바로 조회한다.
    function schedule() {
      window.clearTimeout(timer);
      if (document.hidden || pending || (at !== null && next > 0)) return;
      if (Date.now() < next) timer = window.setTimeout(schedule, next - Date.now());
      else void refresh();
    }
    async function refresh() {
      pending = true;
      setLoading(true);
      try {
        const url = at === null ? "/api/fleet-map" : "/api/fleet-map?at=" + new Date(at).toISOString();
        const result = await request<{countries: CountrySnapshot[]; visitsEnabled: boolean; hoursAvailable: boolean}>(url, {signal: abort.signal});
        if (abort.signal.aborted) return;
        setFrame({at, data: result.countries});
        setVisits(result.visitsEnabled);
        setHoursOk(result.hoursAvailable);
        if (at === null) setRanges(result.countries.flatMap(c => c.historyStart && c.historyEnd
          ? [{country: c.country, start: Date.parse(c.historyStart), end: rangeEnd(c.historyEnd)}] : []));
        // 직전 상세 조회 실패 또는 미국 API 장애 때는 같은 기준 시각이어도 다시 시도한다.
        if (retryDetail.current) setDetailRevision((value) => value + 1);
        setFailure("");
      } catch (error) {
        if (abort.signal.aborted) return;
        onSessionError(error);
        // 갱신 실패 시 직전 정상 핀을 계속 노출하지 않는다. 선택과 검색 조건은 복귀용으로 유지한다.
        setFrame({at, data: []});
        setFailure(error instanceof Error ? error.message : "운영 지도를 불러올 수 없습니다.");
      } finally {
        if (!abort.signal.aborted) {
          setLoading(false);
          pending = false;
          next = Date.now() + refreshInterval;
          schedule();
        }
      }
    }
    schedule();
    document.addEventListener("visibilitychange", schedule);
    return () => {
      abort.abort();
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", schedule);
    };
  }, [onSessionError, revision, at]);

  useEffect(() => {
    if (directory.current) directory.current.scrollTop = 0;
  }, [country, query, filter]);

  const summaries = useMemo(() => new Map(snapshots.map((snapshot) => [snapshot.country, snapshot])), [snapshots]);
  // 지도와 목록이 같은 상태와 좌표를 쓰도록 조회 결과가 바뀔 때만 계산한다.
  const entries = useMemo(() => snapshots.flatMap(({country, status, hospitals, asOf, source}) => status === "ready" ?
    hospitals.map((item): HospitalEntry => ({
      ...item, source, asOf: asOf ?? "", country, key: `${country}-${item.hospitalSeq}`, location: coordinate(item),
      status: statusOrder.find((key) => item.counts[key]) ?? "healthy",
      searchName: (item.siteCountry === "mx" ? "멕시코 " + item.hospitalName : item.hospitalName).toLocaleLowerCase("ko-KR"),
    })) : []), [snapshots]);
  const entriesById = useMemo(() => new Map(entries.map((item) => [item.key, item])), [entries]);
  const currentHospital = selected && entriesById.get(selected.key);
  const selectedSnapshot = currentHospital && summaries.get(currentHospital.country);
  // 같은 스냅샷을 다시 받아도 진행 중인 요청과 이미 가져온 상세는 재사용한다.
  const detailSource = selectedSnapshot?.source;
  const detailAsOf = selectedSnapshot?.asOf;
  const detailIssues = selectedSnapshot?.sourceErrors.join(",");
  useEffect(() => {
    retryDetail.current = false;
    if (!selected || !detailSource || detailSource === "history" || at !== null) {
      setDetails(null);
      return;
    }
    const abort = new AbortController();
    setDetailError("");
    // 장애 발생과 복구 모두 이전 원천의 상태를 새 응답이 오기 전에 비운다.
    setDetails((previous) => !detailIssues && previous?.source === detailSource && !previous.sourceErrors.length
      ? previous : null);
    void request<HospitalDetails>(
      `/api/fleet-map/${selected.country}/hospitals/${selected.hospitalSeq}`, {signal: abort.signal},
    ).then((value) => {
      if (abort.signal.aborted) return;
      retryDetail.current = value.sourceErrors.includes("api") || value.source !== detailSource;
      setDetails(value);
    }).catch((error: unknown) => {
      if (abort.signal.aborted) return;
      onSessionError(error);
      retryDetail.current = true;
      setDetails(null);
      setDetailError(error instanceof Error ? error.message : "장비 목록을 불러올 수 없습니다.");
    });
    return () => abort.abort();
  }, [onSessionError, selected, detailSource, detailAsOf, detailIssues, detailRevision, at]);

  const countryEntries = useMemo(() => country === null ? entries : entries.filter((item) => item.country === country),
    [country, entries]);
  const normalizedQuery = query.toLocaleLowerCase("ko-KR").trim();
  const highest = useMemo(() => new Map(countries.map(({id}) => [id,
    versions(entries.filter(s => s.country === id)).find(([v]) => numericVersion(v))?.[0]])), [entries]);
  const alertFilter = criteria.filters.find(k => k === "captureboard" || k === "recording");
  const select = (data: HospitalEntry[], scope: Country | null, conditions: Conditions) => data.filter(
    s => (!scope || scope === s.country) && matches(s, conditions, highest.get(s.country)));
  const matching = useMemo(() => {
    const rows = select(countryEntries, null, criteria).filter(s => s.searchName.includes(normalizedQuery));
    if (["recordings", "alerts", "installs"].includes(mode)) {
      rows.sort((a, b) => (metric(b, mode, alertFilter) ?? -1) - (metric(a, mode, alertFilter) ?? -1));
    } else if (mode === "monitor") {
      rows.sort((a,b) => Number(needsAttention(b)) - Number(needsAttention(a)));
    }
    return rows;
  }, [countryEntries, normalizedQuery, criteria, highest, mode, alertFilter]);
  const unlocated = useMemo(() => matching.filter(item => !item.location).length, [matching]);
  const pins = useMemo(() => mapPins(matching, mode, alertFilter, highest, criteria.version),
    [matching, mode, alertFilter, highest, criteria.version]);
  const trips = useMemo(() => matching.map(s => ({...s, needsVisit: needsAttention(s)})), [matching]);
  const verifiedCountries = useMemo(() => new Set(snapshots
    .filter(s => s.status === "ready" && s.hospitals.length && hasCurrentDirectory(s)).map(s => s.country)), [snapshots]);
  const range = ranges.filter(r => !country || country === r.country);
  const start = Math.min(...range.map(r => r.start));
  const end = Math.max(...range.map(r => r.end));
  const showTools = tools && !listOpen && !selected;
  const panelOpen = !!(selected || listOpen || showTools);
  const changeTime = useCallback((value: number | null) => {
    // 이력 조회가 끝나기 전 직전 프레임이나 현재 상세를 시각이 바뀐 지도에 남기지 않는다.
    setAt(value);
    setSelected(null); setDetails(null); setListOpen(false); setFilter(null);
  }, []);

  function fit(items: Coordinate[]) {
    if (!items.length) return;
    const extent = pinExtent(items);
    setFocus(extent.west === extent.east && extent.south === extent.north ? {...items[0]} : extent);
  }

  function changeConditions(next: Conditions, scope = country) {
    setCriteria(next); setCompare(false);
    setFilter(null); setQuery(""); setLimit(pageSize);
    const data = select(entries, scope, next);
    if (next.filters.length || next.version || next.region) fit(data.flatMap(s => s.location ? [s.location] : []));
    else resetCamera(scope);
  }

  function interpret(intent: Intent) {
    const next = refine(criteria, intent);
    if (!next) return false;
    const scope = intent.country ?? (intent.region && !intent.follow ? null : country);
    setCountry(scope);
    changeConditions(next, scope);
    setCompare(intent.filter === "compare");
    if (next.filters[0]) setMode(asMode(next.filters[0]));
    return true;
  }

  function toggleMode(value: Mode) {
    setProspect(null);
    if (value === "playback") {
      if (replay) changeTime(null);
      setReplay(!replay); setTools(false); setSelected(null); setListOpen(false);
      if (mode === "trip" || mode === "market") setMode("monitor");
      return;
    }
    if (value === "trip" || value === "market") {setReplay(false); if (at !== null) changeTime(null);}
    setTools(!(mode === value && showTools)); setListOpen(false); setSelected(null);
    if (value !== mode) {
      setMode(value); setCompare(false); setCriteria(empty); setFilter(null); setQuery(""); setLimit(pageSize);
    }
  }

  function openKey(key: string) {
    const site = entriesById.get(key);
    if (site) openHospital(site);
  }

  const visibleEntries = !filter ? matching : matching.filter((item) =>
    filter === "unlocated" ? !item.location : filter.has(item.key));
  const chosenSnapshot = country && summaries.get(country);
  const visibleSnapshots = snapshots.filter((item) => !country || item.country === country);

  function resetCamera(next: Country | null) {
    if (!next) {
      setFocus(worldExtent);
      return;
    }
    const configured = countries.find(({id}) => id === next);
    if (!configured) return;
    const {west, east, south, north} = configured.extent;
    const occupied = entries.flatMap(({country, location}) => country === next && location ? [location] : []);
    // 국가 기본 영역 밖에 있는 유효한 병원도 국가 선택 때 같은 화면에 포함한다.
    setFocus(pinExtent([{lng: west, lat: south}, {lng: east, lat: north}, ...occupied]));
  }

  function chooseCountry(next: Country | null, extent?: Extent) {
    setProspect(null);
    if (at !== null && next && !ranges.some(item => item.country === next)) changeTime(null);
    setCountry(next);
    setCriteria(empty); setCompare(false);
    setListOpen(false);
    setQuery("");
    setFilter(null);
    setLimit(pageSize);
    setSelected(null);
    if (extent) setFocus(extent);
    else resetCamera(next);
  }

  function openHospital(item: HospitalEntry) {
    setProspect(null);
    if (selected?.key !== item.key) {
      setDetails(null);
      setDetailError("");
      setSelected(item);
    }
    if (item.location) setFocus(item.location);
  }

  function onGroup(items: MapPin[]) {
    if (items.length === 1) {
      if (unlocatedOnly) setFilter(null);
      const item = entriesById.get(items[0].id);
      if (item) openHospital(item);
      return;
    }
    setSelected(null);
    setListOpen(true);
    setFilter(new Set(items.map(({id}) => id)));
    setLimit(pageSize);
    const extent = pinExtent(items);
    // 같은 건물에 있는 병원은 한 핀으로 남기고, 목록에서 각각 선택할 수 있게 한다.
    setFocus(extent.west === extent.east && extent.south === extent.north
      ? {lng: extent.west, lat: extent.south} : extent);
  }

  const mapUnavailable = chosenSnapshot?.status === "unavailable" && !failure;
  const knownList = country ? chosenSnapshot?.status === "ready" : snapshots.some(({status}) => status === "ready");
  const scopeLabel = country ? countryName(country)
    : snapshots.some((item) => item.status !== "ready" || item.sourceErrors.includes("directory")) ? "조회 가능" : "전체 국가";
  const panel = selected && <HospitalDrawer compact={compact} onClose={() => setSelected(null)}>
    <HospitalPanel hospital={currentHospital ?? selected} details={currentHospital ? details : null}
      error={currentHospital ? detailError : "선택한 병원 조회 불가"} onOpenDevice={onOpenDevice}
      onClose={() => setSelected(null)} onRetry={() => {
        setDetailError("");
        setDetails(null);
        if (currentHospital) setDetailRevision((value) => value + 1);
        else setRevision((value) => value + 1);
      }}>
      {currentHospital && <VisitLog site={currentHospital} key={currentHospital.key} csrf={csrf} enabled={visits}
        canRecord={hasCurrentDirectory(selectedSnapshot) && hasCurrentDirectory(details)}
        reload={() => setRevision(v => v + 1)} onError={onSessionError}/>}
    </HospitalPanel>
  </HospitalDrawer>;

  const showList = listOpen && !selected;
  const screenLabel = fullscreen ? "전체 화면 종료" : "전체 화면";
  const deviceCount = useMemo(() => deviceTotal(matching), [matching]);
  const hasDirectory = countryEntries.some((item) => item.locationKind);
  const hasKoreanSource = countryEntries.some((item) => item.country === "kr" && item.locationVerified);
  function showDirectory() {
    setSelected(null);
    setListOpen(true);
  }

  return <div ref={page} className={`fleet-map-page${fullscreen ? " is-immersive" : ""}${panelOpen ? " has-panel" : ""}${replay ? " has-replay" : ""}${showTools ? " has-ops" : ""}`}>
    <FleetMapCanvas prospect={prospect} heatmap={mode === "recordings" && heat} route={mode === "trip" ? route : undefined} focus={focus} onManualMove={releaseFocus} onGroup={onGroup} pins={pins} selectedId={selected?.key}
      onReset={() => {setProspect(null); setSelected(null); setListOpen(false); setFilter(null); changeConditions(empty);}}/>
    <div className="fleet-map-toolbar">
      <div className="fleet-map-search">
        <Icon name="search" size={18}/>
        <input aria-label="병원명 검색" placeholder="병원명 검색" value={query}
          onFocus={showDirectory} onClick={showDirectory} onChange={(event) => {
            showDirectory();
            setQuery(event.target.value);
            if (!unlocatedOnly) setFilter(null);
            setLimit(pageSize);
          }}/>
        {query && <button aria-label="검색어 지우기" onClick={() => {setQuery(""); setLimit(pageSize);}}>
          <Icon name="close" size={16}/>
        </button>}
        <button className="fleet-map-list-toggle" aria-label="병원 목록" aria-expanded={showList}
          onClick={() => showList ? setListOpen(false) : showDirectory()}><Icon name="list" size={17}/>목록</button>
      </div>
      <div className="fleet-map-countries" aria-label="국가별 운영 현황" role="group">
        <button className="fleet-map-country" aria-pressed={!country} onClick={() => chooseCountry(null)}>
          <Icon name="map" size={16}/>전체 국가
        </button>
        {countries.map(({id, label, flag}) => {
          const snapshot = summaries.get(id);
          const caption = snapshot?.status === "ready"
            ? `병원 ${localeNumber.format(snapshot.hospitals.length)}곳 / 장비 ${deviceTotal(snapshot.hospitals)}대 / ${updateLabel(snapshot)}`
            : snapshot ? "데이터 미연결" : loading ? "현황 조회 중" : "조회 불가";
          return <button className="fleet-map-country" key={id} title={caption} aria-pressed={country === id && !seoulFocused}
            onClick={() => chooseCountry(country === id && !seoulFocused ? null : id)}>
            <span className="fleet-map-flag" aria-hidden="true">{flag}</span>{label}
          </button>;
        })}
        {(!country || country === "kr") && <button className="fleet-map-country" aria-pressed={seoulFocused}
          onClick={() => chooseCountry("kr", seoulExtent)}>서울 전체</button>}
      </div>
    </div>
    <div className="ops-switch" role="group" aria-label="지도 기능">
      {(Object.keys(modes) as Mode[]).map(id => <button key={id} aria-pressed={id === "playback" ? replay : id === mode}
        onClick={() => toggleMode(id)}>
        {id === "monitor" && <Icon name="chat" size={15}/>}{id === "playback" && <Icon name="clock" size={15}/>}
        {modes[id]}
      </button>)}
    </div>
    {replay && <div className="ops-playback">
      {end >= start ? <ReplayBar start={start} end={end} at={at} loading={loading} onTime={changeTime}/>
        : <p>재생 가능한 관측 이력 없음 <button onClick={() => toggleMode("playback")}>닫기</button></p>}
      {at != null && !knownList && !loading && <span role="status">해당 시각 관측 기록 없음</span>}
    </div>}
    {at !== null && <div className="ops-time-label">{loading ? "과거 관측 조회 중" : "과거 관측"} / {formatTime(new Date(at).toISOString(), true)} (한국 시간)</div>}
    {mode === "trip" && route.length > 1 && !panelOpen && <button className="ops-journey" onClick={() => setTools(true)}>
      방문 {route.length - 1}곳 / 경로 편집</button>}
    {(tools || mode === "trip" || mode === "market") && <aside className="ops-drawer" hidden={!showTools} aria-label="지도 분석">
      <header><h2>{modes[mode]}</h2><button aria-label="분석 패널 닫기" onClick={() => setTools(false)}><Icon name="close" size={17}/></button></header>
      <div className="ops-scroller">
        {mode === "trip" ? <>
          <TripPlanner sites={trips} onRoute={setRoute} onOpen={openKey}/>
          {route.length > 0 && <button className="control ops-fit" onClick={() => {fit(route); setTools(false);}}>지도에서 경로 보기</button>}
        </> : mode === "market" ? <MarketCoverage sites={entries} verifiedCountries={verifiedCountries}
          onFocus={point => {setProspect(point); setFocus(point); setTools(false);}}/> : <>
          <OperatorQuery key={`${country}-${mode}`} csrf={csrf} onIntent={interpret} onError={onSessionError}/>
          {!hoursOk && <p className="ops-warning">진료시간 자료 확인 필요</p>}
          <Analysis mode={mode} items={matching} base={countryEntries} criteria={criteria} change={changeConditions}
            compare={compare} heat={heat} setHeat={setHeat} open={openKey}/>
          <button className="ops-show" onClick={showDirectory}>결과 목록 {matching.length.toLocaleString()}곳 <Icon name="chevron" size={15}/></button>
          <div className="ops-top">
            {matching.slice(0,8).map(s => <button key={s.key} onClick={() => openHospital(s)} className="ops-row">
              <span>{s.hospitalName}</span><b>{metric(s, mode, alertFilter) != null
                ? metric(s, mode, alertFilter) + (mode === "installs" ? "대" : "건")
                : ["recordings", "alerts"].includes(mode) ? "미확인" : statusLabels[s.status]}</b></button>)}
          </div>
        </>}
      </div>
    </aside>}
    <button className="fleet-map-screen" onClick={toggleFullscreen} aria-label={screenLabel} title={screenLabel}>
      <Icon name={fullscreen ? "collapse" : "expand"} size={19}/>
    </button>
    {failure && <p className="inline-error" role="alert">{failure}</p>}
    {mapUnavailable && <div className="fleet-map-unavailable" role="status"><Icon name="pin" size={19}/>
      <span>{scopeLabel} {sourceWarning(chosenSnapshot) || "운영 데이터 미연결"}</span></div>}
    <section hidden={mode === "trip" && route.length > 1} className="fleet-map-summary" aria-label="운영 현황">
      <header>
        <h1>{mode === "monitor" ? "마미박스 운영 지도" : modes[mode]}</h1>
        <button aria-label="새로고침" title="새로고침" disabled={loading}
          onClick={() => setRevision((value) => value + 1)}><Icon name="refresh" size={16}/></button>
      </header>
      {knownList && <p>{scopeLabel} 병원 <b>{localeNumber.format(matching.length)}</b>곳
        <span>장비 <b>{deviceCount}</b>대</span></p>}
      {visibleSnapshots.length > 0 && <div className="fleet-map-directory-note">
        <MapSources snapshots={visibleSnapshots}/>
        {countryEntries.some((item) => item.locationKind === "interpolated") && <div>점선 핀은 추정 위치</div>}
      </div>}
      {mode === "monitor" && knownList && <button className="ops-quick" onClick={() => {
        changeConditions({filters: ["attention"]}); setTools(true);
      }}>점검 대상 {matching.filter(needsAttention).length}곳　관제 열기 ›</button>}
      {label(criteria) && <button onClick={() => changeConditions(empty)}>{label(criteria)} ×</button>}
      <div className="fleet-map-legend" aria-label="지도 표시 기준">
        {["recordings", "alerts", "installs", "versions"].includes(mode)
          ? <span className="ops-ramp">{mode === "versions" ? (criteria.version === "unknown" ? "버전 미확인" : criteria.version || "국가별 최고 버전") + " 비율 " : ""}낮음 <i/> 높음　회색은 미확인</span> : <>
            {statusOrder.map((status) => <span key={status} className={status}><i/>{statusLabels[status]}</span>)}
            <span className="critical"><i/>녹화 불가</span><span className="updating"><i/>업데이트 요청</span><span className="servicing"><i/>조치 중</span>
          </>}
        {unlocated > 0 && <button onClick={() => {showDirectory(); setFilter("unlocated"); setLimit(pageSize);}}>
          위치 미등록 {localeNumber.format(unlocated)}곳
        </button>}
      </div>
    </section>
    {(hasKoreanSource || hasDirectory) && <div className="fleet-map-source">
      병원 위치 자료
      {hasKoreanSource && <a href="https://www.data.go.kr/data/15051059/fileData.do" target="_blank" rel="noopener noreferrer"
        title="전국 병의원 및 약국 현황 (공공누리 제1유형)">건강보험심사평가원(2026)</a>}
      {hasDirectory && <a href="https://docs.aws.amazon.com/location/latest/developerguide/data-attribution.html"
        target="_blank" rel="noopener noreferrer">Amazon Location</a>}
    </div>}
    {(listOpen || selected) && <aside className="fleet-map-sidebar" aria-label="운영 병원 탐색">
      {listOpen && (
        <section className="fleet-map-directory" hidden={!showList}>
          <header><h2>병원 목록</h2>
            {knownList && <span className="fleet-map-directory-count">{localeNumber.format(visibleEntries.length)}곳</span>}
            <button className="control icon-only" aria-label="병원 목록 닫기" onClick={() => setListOpen(false)}><Icon name="close" size={17}/></button>
          </header>
          {filter && <div className="fleet-map-filter">
            <span>{unlocatedOnly ? "위치 미등록 병원" : "선택한 지도 영역"}</span>
            <button className="text-button" onClick={() => setFilter(null)}>전체 병원</button>
          </div>}
          <div className="fleet-map-directory-list" ref={directory}>
            {visibleEntries.length ? <ul>{visibleEntries.slice(0, limit).map((item) => <li key={item.key}>
              <button type="button" className="fleet-map-hospital-link"
                onClick={() => openHospital(item)}>
                <span className={`fleet-map-list-pin ${tone(item)}`}><Icon name={item.location ? "pin" : "hospital"} size={17}/></span>
                <span className="fleet-map-list-info"><strong>{item.hospitalName}</strong>
                  <span>{metric(item, mode, alertFilter) != null && mode !== "installs" && (metric(item, mode, alertFilter) + "건 / ")}{siteLabel(item)} / 장비 {localeNumber.format(item.deviceCount)}대{item.locationKind === "interpolated" ? " / 추정 위치" : !item.location && " / 위치 미등록"}</span></span>
                <Icon name="chevron" size={14}/>
              </button>
            </li>)}</ul> : <p className="fleet-map-inline-message" role="status">
              {loading ? "병원 목록 조회 중" : mapUnavailable ? "이 국가의 병원 데이터를 연결하면 목록이 표시됩니다." :
                failure ? "병원 목록을 조회할 수 없습니다." : normalizedQuery ? "검색 결과 없음" : "등록 병원 없음"}
            </p>}
            {limit < visibleEntries.length && <button className="fleet-map-more" onClick={() => setLimit(limit + pageSize)}>병원 더 보기</button>}
          </div>
          {visibleSnapshots.length > 0 && <footer>
            {chosenSnapshot?.status === "ready" && !chosenSnapshot.sourceErrors.length
              ? <span>{chosenSnapshot.source === "live" ? "조회" : chosenSnapshot.source === "history" ? "과거 관측" : "명부"} 기준 {formatTime(chosenSnapshot.asOf)} (한국 시간)</span>
              : <MapSources snapshots={visibleSnapshots}/>}
          </footer>}
        </section>
      )}
      {panel}
    </aside>}
  </div>;
}
