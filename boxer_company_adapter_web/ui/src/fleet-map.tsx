import {useCallback, useEffect, useMemo, useRef, useState, type ReactNode} from "react";
import {formatTime, recordingCountLabel, request, statusLabels, statusOrder, type Device, type DeviceStatus} from "./api";
import {DeviceStatusBadge} from "./fleet";
import {FleetMapCanvas, pinExtent, type Coordinate, type Extent, type MapFocus, type MapPin} from "./fleet-map-canvas";
import {Icon} from "./icons";
import "./fleet-map.css";

type Country = "kr" | "us" | "id" | "vn";
type Hospital = {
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
  country: Country;
  status: "ready" | "unavailable";
  asOf: string | null;
  sourceErrors: string[];
  hospitals: Hospital[];
};
type HospitalDetails = {
  verifiedAddress: string | null;
  directoryAddress?: string | null;
  locationSource?: string | null;
  locationUrl?: string | null;
  asOf: string;
  sourceErrors: string[];
  hospital: Hospital;
  devices: Device[];
};
type HospitalEntry = Hospital & {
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

function deviceFacts(device: Device) {
  return <dl className="fleet-map-device-facts">
    <div><dt>마지막 보고</dt><dd>{formatTime(device.lastReportedAt)}</dd></div>
    <div><dt>녹화 수</dt><dd>{recordingCountLabel(device.recordingCount)}</dd></div>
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
  const kind = summary.locationKind;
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
    <div className="fleet-map-hospital-metrics">
      <strong>장비 {localeNumber.format(summary.deviceCount)}대</strong>
      {!kind && statusOrder.map((status) => <span key={status} className={`fleet-map-count ${status}`}>
        <i/>{statusLabels[status]} {localeNumber.format(summary.counts[status])}
      </span>)}
    </div>
    <div className="fleet-map-hospital-body">
      {error ? <div className="fleet-map-inline-message" role="alert"><p>{error}</p>
        <button className="control" onClick={onRetry}>상세 새로고침</button>
      </div> : !details ? <p className="fleet-map-inline-message" role="status">병원 상세 조회 중</p> : <>
        <div className="fleet-map-detail-meta">
          <span>{kind ? "명부 기준" : "조회 기준"} {formatTime(details.asOf)} (한국 시간)</span>
          {details.sourceErrors.length > 0 && <span>일부 상태 정보 조회 불가</span>}
        </div>
        {kind ? <div className="fleet-map-directory-info">
          <p>해외 장비 실시간 정보 미연결</p>
          {details.locationUrl && <a href={details.locationUrl} target="_blank" rel="noopener noreferrer">
            위치 출처 {details.locationSource?.replace(/ \/ [a-f0-9-]{36}$/i, "")}
          </a>}
          {details.locationSource?.includes("OpenStreetMap") && <p>
            <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noopener noreferrer">
              © OpenStreetMap contributors
            </a>
          </p>}
        </div> : details.devices.length ? <ul className="fleet-map-devices">
          {details.devices.map((device) => <li key={device.deviceSeq} className="fleet-map-device">
            <div className="fleet-map-device-top">
              <div><strong>{device.deviceName}</strong>{device.roomName && <p>{device.roomName}</p>}</div>
              <DeviceStatusBadge status={device.status}/>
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
  const [compact, setCompact] = useState(() => window.matchMedia("(max-width: 650px)").matches);
  useEffect(() => {
    const media = window.matchMedia("(max-width: 650px)");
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
  const [focus, setFocus] = useState<MapFocus | null>(worldExtent);
  const [filter, setFilter] = useState<Set<string> | "unlocated" | null>(null);
  const unlocatedOnly = filter === "unlocated";
  const [selected, setSelected] = useState<HospitalEntry | null>(null);
  const [details, setDetails] = useState<HospitalDetails | null>(null);
  const [detailError, setDetailError] = useState("");
  const [detailRevision, setDetailRevision] = useState(0);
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
      else if (!document.fullscreenElement) setFullscreen(false);
    };
    document.addEventListener("fullscreenchange", sync);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("fullscreenchange", sync);
      document.removeEventListener("keydown", escape);
    };
  }, [compact, selected, listOpen]);

  // 서울 맞춤 범위에는 경기도 일부가 포함되므로 현재 좌표로 행정구역을 추정하지 않는다.
  const seoulFocused = focus === seoulExtent;
  const releaseFocus = useCallback(() => setFocus(null), []);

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
  }, [country, query, filter]);

  const summaries = useMemo(() => new Map(snapshots.map((snapshot) => [snapshot.country, snapshot])), [snapshots]);
  // 지도와 목록이 같은 상태와 좌표를 쓰도록 조회 결과가 바뀔 때만 계산한다.
  const entries = useMemo(() => snapshots.flatMap(({country, status, hospitals}) => status === "ready" ?
    hospitals.map((item): HospitalEntry => ({
      ...item, country, key: `${country}-${item.hospitalSeq}`, location: coordinate(item),
      status: statusOrder.find((key) => item.counts[key]) ?? "healthy",
      searchName: (item.siteCountry === "mx" ? "멕시코 " + item.hospitalName : item.hospitalName).toLocaleLowerCase("ko-KR"),
    })) : []), [snapshots]);
  const entriesById = useMemo(() => new Map(entries.map((item) => [item.key, item])), [entries]);
  const countryEntries = useMemo(() => country === null ? entries : entries.filter((item) => item.country === country),
    [country, entries]);
  const unlocated = useMemo(() => countryEntries.filter((item) => !item.location).length, [countryEntries]);
  const normalizedQuery = query.toLocaleLowerCase("ko-KR").trim();
  const matching = useMemo(() => normalizedQuery
    ? countryEntries.filter((item) => item.searchName.includes(normalizedQuery)) : countryEntries,
    [countryEntries, normalizedQuery]);
  const pins = useMemo(() => matching.flatMap(({location, key, hospitalName, status, locationKind}): MapPin[] =>
    location ? [{...location, id: key, label: hospitalName, status, estimated: locationKind === "interpolated"}] : []), [matching]);
  const visibleEntries = !filter ? matching : matching.filter((item) =>
    filter === "unlocated" ? !item.location : filter.has(item.key));
  const chosenSnapshot = country && summaries.get(country);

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
    setCountry(next);
    setListOpen(false);
    setQuery("");
    setFilter(null);
    setLimit(pageSize);
    setSelected(null);
    if (extent) setFocus(extent);
    else resetCamera(next);
  }

  function openHospital(item: HospitalEntry) {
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

  const showList = listOpen && !selected;
  const screenLabel = fullscreen ? "전체 화면 종료" : "전체 화면";
  const deviceCount = useMemo(() => deviceTotal(countryEntries), [countryEntries]);
  const hasDirectory = countryEntries.some((item) => item.locationKind);
  const hasKoreanSource = countryEntries.some((item) => item.country === "kr" && item.locationVerified);
  function showDirectory() {
    setSelected(null);
    setListOpen(true);
  }

  return <div ref={page} className={`fleet-map-page${fullscreen ? " is-immersive" : ""}${selected || listOpen ? " has-panel" : ""}`}>
    <FleetMapCanvas focus={focus} onManualMove={releaseFocus} onGroup={onGroup} pins={pins} selectedId={selected?.key}
      onReset={() => {setSelected(null); setListOpen(false); setFilter(null); resetCamera(country);}}/>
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
            ? `병원 ${localeNumber.format(snapshot.hospitals.length)}곳 / 장비 ${deviceTotal(snapshot.hospitals)}대`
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
    <button className="fleet-map-screen" onClick={toggleFullscreen} aria-label={screenLabel} title={screenLabel}>
      <Icon name={fullscreen ? "collapse" : "expand"} size={19}/>
    </button>
    {failure && <p className="inline-error" role="alert">{failure}</p>}
    {mapUnavailable && <div className="fleet-map-unavailable" role="status"><Icon name="pin" size={19}/>
      <span>{countryName(country)} 운영 데이터 미연결</span></div>}
    <section className="fleet-map-summary" aria-label="운영 현황">
      <header>
        <h1>마미박스 운영 지도</h1>
        <button aria-label="새로고침" title="새로고침" disabled={loading} onClick={() => {
          setLoading(true);
          setFailure("");
          setFilter(null);
          setSelected(null);
          setRevision((value) => value + 1);
        }}><Icon name="refresh" size={16}/></button>
      </header>
      {knownList && <p>{country ? countryName(country) : "전체 국가"} 병원 <b>{localeNumber.format(countryEntries.length)}</b>곳
        <span>장비 <b>{deviceCount}</b>대</span></p>}
      {hasDirectory && <div className="fleet-map-directory-note">
        해외 장비 수는 등록 명부 기준
        {countryEntries.some((item) => item.locationKind === "interpolated") && " / 점선 핀은 추정 위치"}
      </div>}
      <div className="fleet-map-legend" aria-label="지도 표시 기준">
        {statusOrder.map((status) => <span key={status} className={status}><i/>{statusLabels[status]}</span>)}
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
                <span className={`fleet-map-list-pin ${item.status}`}><Icon name={item.location ? "pin" : "hospital"} size={17}/></span>
                <span className="fleet-map-list-info"><strong>{item.hospitalName}</strong>
                  <span>{siteLabel(item)} / 장비 {localeNumber.format(item.deviceCount)}대{item.locationKind === "interpolated" ? " / 추정 위치" : !item.location && " / 위치 미등록"}</span></span>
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
      )}
      {panel}
    </aside>}
  </div>;
}
