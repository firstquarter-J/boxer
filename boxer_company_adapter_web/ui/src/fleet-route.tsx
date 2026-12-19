import {useEffect, useMemo, useRef, useState} from "react";
import type {Coordinate} from "./fleet-map-canvas";
import {Icon} from "./icons";
import "./fleet-route.css";

export type TripSite = {
  key: string; hospitalName: string; location: Coordinate | null; needsVisit: boolean; country: string;
};
type Located = TripSite & {location: Coordinate};

// 좌표 사이의 대권거리(km)를 계산한다.
export function distance(a: Coordinate, b: Coordinate) {
  const radians = Math.PI / 180;
  const h = Math.sin((a.lat - b.lat) * radians / 2) ** 2
    + Math.cos(a.lat * radians) * Math.cos(b.lat * radians) * Math.sin((a.lng - b.lng) * radians / 2) ** 2;
  return 12_742 * Math.asin(Math.sqrt(Math.min(1, h)));
}

function distanceLabel(km: number) {
  return km < 1 ? Math.round(km * 1_000) + " m" : km.toFixed(1) + " km";
}

// 출발지를 고정하고, 방문지를 추가할 때마다 직선거리 증가가 가장 작은 자리에 넣는다.
// 끝점에서 출발지로 복귀하는 구간은 계산하지 않는다.
function plan(start: Coordinate, visits: Located[]) {
  const stops: Located[] = [];
  let total = 0;
  for (const visit of visits) {
    let position = stops.length;
    let cost = distance(stops.at(-1)?.location ?? start, visit.location);
    for (let i = 0; i < stops.length; i++) {
      const prev = stops[i - 1]?.location ?? start;
      const next = stops[i].location;
      const extra = distance(prev, visit.location) + distance(visit.location, next) - distance(prev, next);
      if (extra < cost) {
        cost = extra;
        position = i;
      }
    }
    stops.splice(position, 0, visit);
    total += cost;
  }
  return {stops, total, points: [start, ...stops.map((stop) => stop.location)]};
}

export function TripPlanner({sites, onRoute, onOpen}: {
  sites: TripSite[];
  onRoute: (route: Coordinate[]) => void;
  onOpen: (key: string) => void;
}) {
  const [origin, setOrigin] = useState<string | Coordinate | null>(null);
  const [search, setSearch] = useState("");
  const [limit, setLimit] = useState(10);
  const [radius, setRadius] = useState(10);
  const [onlyChecks, setOnlyChecks] = useState(true);
  const [chosen, setChosen] = useState<string[]>([]);
  const [locating, setLocating] = useState(false);
  const [error, setError] = useState("");
  const locationRequest = useRef(0);
  const previous = useRef<Coordinate[]>([]);
  const located = useMemo(() => sites.filter((s): s is Located => !!s.location), [sites]);
  const first = typeof origin === "string" ? located.find((s) => s.key === origin) : undefined;
  const start = typeof origin === "string" ? first?.location : origin;
  const term = search.trim().toLowerCase();
  const options = start ? [] : located.filter((site) => site.hospitalName.toLowerCase().includes(term));
  const nearby = useMemo(() => start ? located
    .filter((site) => site.key !== first?.key && (!first || site.country === first.country))
    .map((site) => ({site, km: distance(start, site.location)}))
    .filter(({site, km}) => km <= radius && (!onlyChecks || site.needsVisit))
    .sort((a, b) => a.km - b.km) : [], [start, first, located, radius, onlyChecks]);

  // 반경과 점검 필터는 후보에만 적용한다. 현재 조회 범위에서 사라진 병원은 경로에서 제외한다.
  const route = useMemo(() => start ? plan(start, located.filter((site) => chosen.includes(site.key))) : null,
    [start, located, chosen]);
  useEffect(() => {
    const next = route?.points ?? [];
    if (next.length === previous.current.length &&
        next.every(({lat, lng}, i) => lat === previous.current[i].lat && lng === previous.current[i].lng)) return;
    previous.current = next;
    onRoute(next);
  }, [route, onRoute]);
  useEffect(() => () => {
    locationRequest.current++;
    onRoute([]);
  }, [onRoute]);

  function changeOrigin(value: typeof origin) {
    locationRequest.current++;
    setLocating(false);
    setError("");
    setSearch("");
    setLimit(10);
    setChosen([]);
    setOrigin(value);
  }

  function locate() {
    // 사용자가 눌렀을 때만 한 번 요청하고, 위치는 이 화면의 경로 계산에만 쓴다.
    const id = ++locationRequest.current;
    setLocating(true);
    setError("");
    const fail = (reason?: GeolocationPositionError) => {
      if (locationRequest.current !== id) return;
      setLocating(false);
      setError(reason?.code === 1 ? "위치 접근을 허용하거나 출발 병원을 선택해 주세요."
        : "현재 위치를 확인할 수 없습니다. 출발 병원을 선택해 주세요.");
    };
    try {
      navigator.geolocation.getCurrentPosition(({coords}) => {
        if (locationRequest.current === id) changeOrigin({lat: coords.latitude, lng: coords.longitude});
      }, fail, {timeout: 10_000});
    } catch {
      fail();
    }
  }

  function toggle(key: string) {
    setChosen((list) => list.includes(key) ? list.filter((id) => id !== key) : [...list, key]);
  }

  const more = (start ? nearby : options).length > limit &&
    <button type="button" className="trip-more" onClick={() => setLimit(limit + 20)}>병원 더 보기</button>;
  return <section className="fleet-route" aria-label="출장 계획">
    <div className="trip-row">
      <strong>출발지</strong>
      {start ? <button type="button" onClick={() => changeOrigin(null)}>출발지 변경</button>
        : <button type="button" onClick={locate} disabled={locating}>
          <Icon name="pin" size={14}/>{locating ? "위치 확인 중" : "현재 위치 사용"}
        </button>}
    </div>
    {!start || !route ? <>
      <p>현재 위치는 브라우저 안에서만 사용합니다.</p>
      {error && <p role="alert">{error}</p>}
      {origin && <p role="status">선택한 출발 병원 조회 불가</p>}
      <input type="search" placeholder="출발 병원 검색" aria-label="출발 병원 검색" value={search}
        autoComplete="off" onChange={(event) => {setSearch(event.target.value); setLimit(10);}}/>
      <div className="trip-options">
        {options.slice(0, limit).map((site) => <button type="button" key={site.key} onClick={() => changeOrigin(site.key)}>
          <small>{site.country.toUpperCase()}</small>{site.hospitalName}<Icon name="chevron" size={14}/>
        </button>)}
        {options.length === 0 && <p>{term ? "검색 결과 없음" : "현재 조회 범위에 위치가 확인된 병원이 없습니다."}</p>}
      </div>
      {more}
    </> : <>
      <div className="trip-start"><Icon name="pin" size={15}/>{first?.hospitalName ?? "현재 위치"}</div>
      <div className="trip-row">
        <label>반경 <select aria-label="출발지 반경" value={radius}
          onChange={(event) => {setRadius(Number(event.target.value)); setLimit(10);}}>
          {[2, 5, 10, 20, 50, 100].map((km) => <option key={km} value={km}>{km} km</option>)}
        </select></label>
        <label><input type="checkbox" checked={onlyChecks}
          onChange={(event) => {setOnlyChecks(event.target.checked); setLimit(10);}}/>점검 대상만</label>
      </div>
      {chosen.length > 0 && <div className="trip-plan">
        <div className="trip-row">
          <strong aria-live="polite">{route.stops.length
            ? `방문 ${route.stops.length}곳, 약 ${distanceLabel(route.total)}` : "현재 경로 없음"}</strong>
          <button type="button" onClick={() => setChosen([])}>선택 해제</button>
        </div>
        {route.stops.length > 0 && <ol>{route.stops.map((stop, i) => <li key={stop.key}>
          <span>{i + 1}</span>
          <button type="button" onClick={() => onOpen(stop.key)}>{stop.hospitalName}</button>
          <button type="button" aria-label={stop.hospitalName + " 방문 제외"} onClick={() => toggle(stop.key)}>
            <Icon name="close" size={14}/>
          </button>
        </li>)}</ol>}
        {chosen.length > route.stops.length && <p role="status">현재 조회 범위 밖 방문지 {chosen.length - route.stops.length}곳 제외</p>}
        <p>직선거리 기준 추천 순서입니다. 실제 도로 경로와 복귀 거리는 포함하지 않습니다.</p>
      </div>}
      <strong>주변 병원 {nearby.length}곳</strong>
      <div className="trip-nearby">
        {nearby.slice(0, limit).map(({site, km}) => <div key={site.key}>
          <label><input type="checkbox" checked={chosen.includes(site.key)} onChange={() => toggle(site.key)}/>
            <span>{site.hospitalName}{site.needsVisit && !onlyChecks && <small>점검 대상</small>}</span>
            <small>{distanceLabel(km)}</small>
          </label>
          <button type="button" aria-label={site.hospitalName + " 병원 상세"} onClick={() => onOpen(site.key)}>
            <Icon name="chevron" size={15}/>
          </button>
        </div>)}
        {!nearby.length && <p>{onlyChecks ? "반경 내 점검 대상 없음" : "반경 내 병원 없음"}</p>}
      </div>
      {more}
    </>}
  </section>;
}
