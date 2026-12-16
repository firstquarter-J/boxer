import {useEffect, useMemo, useRef, useState, type ReactNode} from "react";
import {formatTime, request, statusLabels, type Device, type DeviceStatus} from "./api";
import {FleetMapCanvas, cameraFor, pinExtent, worldCamera, type Camera, type Coordinate, type Extent, type MapPin} from "./fleet-map-canvas";
import {Icon} from "./icons";
import "./fleet-map.css";

type Country = "kr" | "us" | "id" | "vn";
type Hospital = {
  hospitalSeq: number;
  hospitalName: string;
  lat: number | null;
  lng: number | null;
  deviceCount: number;
  counts: Record<DeviceStatus, number>;
};
type CountrySnapshot = {
  country: Country;
  status: "ready" | "unavailable";
  asOf: string | null;
  sourceErrors: string[];
  hospitals: Hospital[];
};
type HospitalDetails = {asOf: string; sourceErrors: string[]; hospital: Hospital; devices: Device[]};
type HospitalEntry = Hospital & {country: Country; key: string};

const countries: {id: Country; label: string; flag: string; extent: Extent}[] = [
  {id: "kr", label: "한국", flag: "🇰🇷", extent: {west: 124.5, east: 130.9, south: 32.8, north: 38.7}},
  {id: "us", label: "미국", flag: "🇺🇸", extent: {west: -127, east: -65, south: 23, north: 50}},
  {id: "id", label: "인도네시아", flag: "🇮🇩", extent: {west: 94, east: 142, south: -12, north: 7}},
  {id: "vn", label: "베트남", flag: "🇻🇳", extent: {west: 101, east: 111, south: 7, north: 24}},
];
const localeNumber = new Intl.NumberFormat("ko-KR");
const summaryStatuses = ["attention", "unknown", "healthy"] as const;
const pageSize = 35;

function coordinate(item: Hospital): Coordinate | null {
  return typeof item.lng === "number" && typeof item.lat === "number" &&
    Math.abs(item.lng) <= 180 && Math.abs(item.lat) <= 90 && (item.lng !== 0 || item.lat !== 0)
    ? {lng: item.lng, lat: item.lat} : null;
}

function hospitalStatus(item: Hospital): DeviceStatus {
  if (item.counts.attention) return "attention";
  return item.counts.unknown ? "unknown" : "healthy";
}

function countryName(country: Country) {
  return countries.find(({id}) => id === country)?.label;
}

function deviceFacts(device: Device) {
  return <dl className="fleet-map-device-facts">
    <div><dt>마지막 보고</dt><dd>{formatTime(device.lastReportedAt)}</dd></div>
    <div><dt>녹화 수</dt><dd>{device.recordingCount === null ? "조회 불가" : `${localeNumber.format(device.recordingCount)}건`}</dd></div>
  </dl>;
}

function HospitalPanel({hospital, details, error, onClose, onRetry, onOpenDevice}: {
  hospital: HospitalEntry;
  details: HospitalDetails | null;
  error: string;
  onClose: () => void;
  onRetry: () => void;
  onOpenDevice: (deviceSeq: number) => void;
}) {
  const summary = details?.hospital ?? hospital;
  return <section className="fleet-map-hospital" aria-labelledby="map-hospital-title">
    <header className="fleet-map-hospital-heading">
      <span className="fleet-map-hospital-icon"><Icon name="hospital" size={21}/></span>
      <div><p className="fleet-map-context">{countryName(hospital.country)} 병원</p>
        <h2 id="map-hospital-title">{summary.hospitalName}</h2></div>
      <button className="control icon-only" type="button" aria-label="병원 상세 닫기" onClick={onClose}><Icon name="close" size={17}/></button>
    </header>
    <div className="fleet-map-hospital-metrics">
      <strong>장비 {localeNumber.format(summary.deviceCount)}대</strong>
      {summaryStatuses.map((status) => <span key={status} className={`fleet-map-count ${status}`}>
        <i/>{statusLabels[status]} {localeNumber.format(summary.counts[status])}
      </span>)}
    </div>
    <div className="fleet-map-hospital-body">
      {error ? <div className="fleet-map-inline-message" role="alert"><p>{error}</p>
        <button className="control" onClick={onRetry}>장비 목록 새로고침</button>
      </div> : !details ? <p className="fleet-map-inline-message" role="status">장비 목록 조회 중</p> : <>
        <div className="fleet-map-detail-meta">
          <span>조회 기준 {formatTime(details.asOf)} (한국 시간)</span>
          {details.sourceErrors.length > 0 && <span>일부 상태 정보 조회 불가</span>}
        </div>
        {details.devices.length ? <ul className="fleet-map-devices">
          {details.devices.map((device) => <li key={device.deviceSeq} className="fleet-map-device">
            <div className="fleet-map-device-top">
              <div><strong>{device.deviceName}</strong>{device.roomName && <p>{device.roomName}</p>}</div>
              <span className={`status ${device.status}`}><i/>{statusLabels[device.status]}</span>
            </div>
            {deviceFacts(device)}
            {hospital.country === "kr" && <button className="text-button" onClick={() => onOpenDevice(device.deviceSeq)}>
              장비 상세<Icon name="chevron" size={13}/>
            </button>}
          </li>)}
        </ul> : <p className="fleet-map-inline-message">등록 장비 없음</p>}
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
  const [compact, setCompact] = useState(() => window.matchMedia("(max-width: 850px)").matches);
  useEffect(() => {
    const media = window.matchMedia("(max-width: 850px)");
    const match = () => setCompact(media.matches);
    media.addEventListener("change", match);
    return () => media.removeEventListener("change", match);
  }, []);
  return compact;
}

export default function FleetMap({onOpenDevice, onSessionError}: {
  onOpenDevice: (deviceSeq: number) => void;
  onSessionError: (error: unknown) => void;
}) {
  const [snapshots, setSnapshots] = useState<CountrySnapshot[]>([]);
  const [loading, setLoading] = useState(true);
  const [failure, setFailure] = useState("");
  const [revision, setRevision] = useState(0);
  const [country, setCountry] = useState<Country | null>(null);
  const [query, setQuery] = useState("");
  const [limit, setLimit] = useState(pageSize);
  const [camera, setCamera] = useState<Camera>(worldCamera);
  const [group, setGroup] = useState<Set<string> | null>(null);
  const [unlocatedOnly, setUnlocatedOnly] = useState(false);
  const [selected, setSelected] = useState<HospitalEntry | null>(null);
  const [details, setDetails] = useState<HospitalDetails | null>(null);
  const [detailError, setDetailError] = useState("");
  const [detailRevision, setDetailRevision] = useState(0);
  const compact = useCompactMap();
  const directory = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const abort = new AbortController();
    void request<{countries: CountrySnapshot[]}>("/api/fleet-map", {signal: abort.signal}).then(({countries}) => {
      if (!abort.signal.aborted) setSnapshots(countries);
    }).catch((error: unknown) => {
      if (abort.signal.aborted) return;
      onSessionError(error);
      setFailure(error instanceof Error ? error.message : "운영 지도를 불러올 수 없습니다.");
    }).finally(() => {
      if (!abort.signal.aborted) setLoading(false);
    });
    return () => abort.abort();
  }, [onSessionError, revision]);

  useEffect(() => {
    if (!selected) return;
    const abort = new AbortController();
    void request<HospitalDetails>(
      `/api/fleet-map/${selected.country}/hospitals/${selected.hospitalSeq}`, {signal: abort.signal},
    ).then((value) => {
      if (!abort.signal.aborted) setDetails(value);
    }).catch((error: unknown) => {
      if (abort.signal.aborted) return;
      onSessionError(error);
      setDetailError(error instanceof Error ? error.message : "장비 목록을 불러올 수 없습니다.");
    });
    return () => abort.abort();
  }, [onSessionError, selected, detailRevision]);

  useEffect(() => {
    if (directory.current) directory.current.scrollTop = 0;
  }, [country, query, group, unlocatedOnly]);

  const summaries = useMemo(() => new Map(snapshots.map((snapshot) => [snapshot.country, snapshot])), [snapshots]);
  const entries = useMemo(() => snapshots.flatMap((snapshot) => snapshot.status === "ready" ?
    snapshot.hospitals.map((item): HospitalEntry => ({...item, country: snapshot.country,
      key: `${snapshot.country}-${item.hospitalSeq}`})) : []), [snapshots]);
  const entriesById = useMemo(() => new Map(entries.map((item) => [item.key, item])), [entries]);
  const countryEntries = country === null ? entries : entries.filter((item) => item.country === country);
  const unlocated = countryEntries.filter((item) => !coordinate(item)).length;
  const normalizedQuery = query.toLocaleLowerCase("ko-KR").trim();
  const matching = countryEntries.filter((item) => item.hospitalName.toLocaleLowerCase("ko-KR").includes(normalizedQuery));
  const pins = matching.flatMap((item): MapPin[] => {
    const location = coordinate(item);
    return location ? [{...location, id: item.key, label: item.hospitalName, status: hospitalStatus(item)}] : [];
  });
  const visibleEntries = unlocatedOnly ? matching.filter((item) => !coordinate(item)) :
    group ? matching.filter(({key}) => group.has(key)) : matching;
  const chosenSnapshot = country && summaries.get(country);

  function resetCamera(next: Country | null) {
    if (!next) {
      setCamera(worldCamera);
      return;
    }
    const configured = countries.find(({id}) => id === next);
    if (!configured) return;
    const {west, east, south, north} = configured.extent;
    const occupied = entries.flatMap((entry) => {
      const location = coordinate(entry);
      return entry.country === next && location ? [location] : [];
    });
    // 국가 기본 영역 밖에 있는 유효한 병원도 국가 선택 때 같은 화면에 포함한다.
    setCamera(cameraFor(pinExtent([{lng: west, lat: south}, {lng: east, lat: north}, ...occupied], 0)));
  }

  function chooseCountry(next: Country | null) {
    setCountry(next);
    setQuery("");
    setGroup(null);
    setUnlocatedOnly(false);
    setLimit(pageSize);
    setSelected(null);
    resetCamera(next);
  }

  function openHospital(item: HospitalEntry, center = false) {
    if (selected?.key !== item.key) {
      setDetails(null);
      setDetailError("");
      setSelected(item);
    }
    const location = center && coordinate(item);
    if (location) setCamera({...location, zoom: Math.max(camera.zoom, 35)});
  }

  function onGroup(items: MapPin[]) {
    setUnlocatedOnly(false);
    if (items.length === 1) {
      const item = entriesById.get(items[0].id);
      if (item) openHospital(item);
      return;
    }
    setSelected(null);
    setGroup(new Set(items.map(({id}) => id)));
    setLimit(pageSize);
    setCamera(cameraFor(pinExtent(items, 0.3)));
  }

  const mapUnavailable = country && chosenSnapshot?.status === "unavailable" && !loading && !failure;
  const knownList = country ? chosenSnapshot?.status === "ready" : snapshots.some(({status}) => status === "ready");
  const panel = selected && <HospitalDrawer compact={compact} onClose={() => setSelected(null)}>
    <HospitalPanel hospital={selected} details={details} error={detailError} onOpenDevice={onOpenDevice}
      onClose={() => setSelected(null)} onRetry={() => {
        setDetailError("");
        setDetails(null);
        setDetailRevision((value) => value + 1);
      }}/>
  </HospitalDrawer>;

  return <div className="fleet-map-page">
    <header className="page-heading fleet-map-heading">
      <div><h1>마미박스 운영 지도</h1>
        <p className="heading-meta">국가별 운영 병원과 등록 장비 현황</p>
      </div>
      <button className="control" disabled={loading} onClick={() => {
        setLoading(true);
        setFailure("");
        setGroup(null);
        setUnlocatedOnly(false);
        setSelected(null);
        setRevision((value) => value + 1);
      }}><Icon name="refresh" size={16}/>새로고침</button>
    </header>
    {failure && <p className="inline-error" role="alert">{failure}</p>}
    <div className="fleet-map-countries" aria-label="국가별 운영 현황" role="group">
      {countries.map(({id, label, flag}) => {
        const snapshot = summaries.get(id);
        const ready = snapshot?.status === "ready";
        const count = snapshot?.hospitals.reduce((sum, item) => sum + item.deviceCount, 0) ?? 0;
        const caption = snapshot?.status === "unavailable" ? "데이터 미연결" : loading ? "현황 조회 중" : "조회 불가";
        return <button type="button" className="fleet-map-country" key={id} aria-pressed={country === id}
          onClick={() => chooseCountry(country === id ? null : id)}>
          <span className="fleet-map-country-line"><span className="fleet-map-flag" aria-hidden="true">{flag}</span>
            <strong>{label}</strong><Icon name="chevron" size={14}/></span>
          {ready ? <span className="fleet-map-country-counts">
            <span><b>{localeNumber.format(snapshot.hospitals.length)}</b> 병원</span>
            <span><b>{localeNumber.format(count)}</b> 장비</span>
          </span> : <span className="fleet-map-country-caption"><i/>{caption}</span>}
        </button>;
      })}
    </div>
    <div className="fleet-map-layout">
      <section className="fleet-map-card" aria-label="세계 운영 지도">
        <div className="fleet-map-card-heading">
          <div><span className="fleet-map-context">세계 지도</span><h2>{country ? countryName(country) : "전체 운영 지역"}</h2></div>
          {country && <button type="button" className="fleet-map-all" onClick={() => chooseCountry(null)}>전체 국가</button>}
        </div>
        <FleetMapCanvas camera={camera} onCamera={setCamera} onGroup={onGroup} pins={pins} selectedId={selected?.key}
          onReset={() => {setGroup(null); resetCamera(country);}}/>
        {mapUnavailable && <div className="fleet-map-unavailable" role="status"><Icon name="pin" size={19}/>
          <span>{countryName(country)} 운영 데이터 미연결</span></div>}
        <div className="fleet-map-legend" aria-label="지도 표시 기준">
          {summaryStatuses.map((status) => <span key={status} className={status}><i/>{statusLabels[status]}</span>)}
          {unlocated > 0 && <button className="fleet-map-all fleet-map-coordinate-meta" aria-pressed={unlocatedOnly}
            onClick={() => {setGroup(null); setUnlocatedOnly(!unlocatedOnly); setLimit(pageSize);}}>
            위치 미등록 {localeNumber.format(unlocated)}곳
          </button>}
        </div>
      </section>
      <aside className={`fleet-map-sidebar${selected && !compact ? " has-hospital" : ""}`} aria-label="운영 병원 탐색">
        <section className="fleet-map-directory">
          <header><h2>병원 목록</h2>{knownList && <span className="fleet-map-directory-count">{localeNumber.format(visibleEntries.length)}곳</span>}</header>
          <label className="fleet-map-search"><Icon name="search" size={17}/>
            <input aria-label="병원명 검색" placeholder="병원명 검색" value={query} onChange={(event) => {
              setQuery(event.target.value);
              setGroup(null);
              setLimit(pageSize);
            }}/>
          </label>
          {(group || unlocatedOnly) && <div className="fleet-map-filter">
            <span>{unlocatedOnly ? "위치 미등록 병원" : "선택한 지도 영역"}</span>
            <button className="text-button" onClick={() => {setGroup(null); setUnlocatedOnly(false);}}>전체 병원</button>
          </div>}
          <div className="fleet-map-directory-list" ref={directory}>
            {visibleEntries.length ? <ul>{visibleEntries.slice(0, limit).map((item) => <li key={item.key}>
              <button type="button" className="fleet-map-hospital-link" aria-pressed={selected?.key === item.key}
                onClick={() => openHospital(item, true)}>
                <span className={`fleet-map-list-pin ${hospitalStatus(item)}`}><Icon name={coordinate(item) ? "pin" : "hospital"} size={17}/></span>
                <span className="fleet-map-list-info"><strong>{item.hospitalName}</strong>
                  <span>{countryName(item.country)} / 장비 {localeNumber.format(item.deviceCount)}대{!coordinate(item) && " / 위치 미등록"}</span></span>
                <Icon name="chevron" size={14}/>
              </button>
            </li>)}</ul> : <p className="fleet-map-inline-message" role="status">
              {loading ? "병원 목록 조회 중" : mapUnavailable ? "이 국가의 병원 데이터를 연결하면 목록이 표시됩니다." :
                failure ? "병원 목록을 조회할 수 없습니다." : normalizedQuery ? "검색 결과 없음" : "등록 병원 없음"}
            </p>}
            {limit < visibleEntries.length && <button className="fleet-map-more" onClick={() => setLimit(limit + pageSize)}>병원 더 보기</button>}
          </div>
          {chosenSnapshot?.status === "ready" && <footer>
            조회 기준 {formatTime(chosenSnapshot.asOf)} (한국 시간)
            {chosenSnapshot.sourceErrors.length > 0 && <span>일부 상태 정보 조회 불가</span>}
          </footer>}
        </section>
        {panel}
      </aside>
    </div>
  </div>;
}
