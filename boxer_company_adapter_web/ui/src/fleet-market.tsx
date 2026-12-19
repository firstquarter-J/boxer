import {useMemo, useRef, useState} from "react";
import {Icon} from "./icons";
import type {Country, HospitalEntry as Site} from "./fleet-map";
import "./fleet-market.css";

type Point = {lat: number; lng: number; label: string};
type Entry = Pick<Site, "country" | "hospitalName"> & {
  id: string; region: string; hospitalSeq?: number; status?: "uninstalled" | "unknown";
  lat?: number; lng?: number;
};
type Directory = {asOf: string; complete: boolean; hospitals: Entry[]};
const countryLabels: Record<string, string> = {kr: "한국", us: "미국", id: "인도네시아", vn: "베트남"};
const example: Directory = {
  asOf: "2026-01-01", complete: false, hospitals: [
    {country: "kr", region: "서울 강남구", id: "A1", hospitalName: "가상 등록병원", hospitalSeq: 12345},
    {country: "kr", region: "서울 강남구", id: "A2", hospitalName: "가상 미설치병원", status: "uninstalled",
      lat: 37.501, lng: 127.035},
    {country: "kr", region: "서울 송파구", id: "A3", hospitalName: "가상 확인대상병원", status: "unknown"},
  ],
};
const exampleLink = "data:application/json;charset=utf-8," + encodeURIComponent(JSON.stringify(example, null, 2));
const normalize = (s: string) => s.normalize("NFKC").trim().replace(/\s+/g, " ").toLowerCase();
const identity = (row: Site | Entry) => row.country + "-" + row.hospitalSeq;
const byName = (row: Site | Entry) => row.country + "-" + normalize(row.hospitalName);
const area = (row: Entry) => countryLabels[row.country] + " / " + row.region.trim();

async function readDirectory(file: File): Promise<Directory> {
  if (file.size > 10 * 1024 * 1024) throw new Error("10MB 이하의 JSON 파일을 선택해 주세요.");
  const data: Directory = JSON.parse(await file.text());
  const date = data?.asOf;
  const today = new Date();
  today.setMinutes(today.getMinutes() - today.getTimezoneOffset());
  if (typeof date !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(date) || !Number.isFinite(Date.parse(date))
    || new Date(date).toISOString().slice(0, 10) !== date || date > today.toISOString().slice(0, 10)
    || typeof data.complete !== "boolean" || !Array.isArray(data.hospitals) || !data.hospitals.length) {
    throw new Error("명부 기준일, 전체 명부 여부와 병원 목록을 확인해 주세요.");
  }
  const ids = new Set<string>(), assigned = new Set<string>(), names = new Set<string>();
  for (const [index, row] of data.hospitals.entries()) {
    const {hospitalSeq, status, lat, lng} = row ?? {};
    const validLink = hospitalSeq === undefined ? status === "uninstalled" || status === "unknown"
      : Number.isSafeInteger(hospitalSeq) && hospitalSeq > 0 && status === undefined;
    const validPoint = lat === undefined && lng === undefined || typeof lat === "number" && typeof lng === "number"
      && Math.abs(lat) <= 85 && Math.abs(lng) <= 180 && (lat !== 0 || lng !== 0);
    if (!row || typeof row.country !== "string" || !Object.hasOwn(countryLabels, row.country)
      || ![row.id, row.region, row.hospitalName].every(v => typeof v === "string" && v.trim() && v.length <= 200)
      || !validLink || !validPoint) {
      throw new Error(`병원 목록 ${index + 1}번째 항목의 필수 값, 등록 구분과 좌표를 확인해 주세요.`);
    }
    const key = row.country + "-" + normalize(row.id);
    const name = JSON.stringify([byName(row), normalize(row.region)]);
    if (ids.has(key) || names.has(name) || (hospitalSeq && assigned.has(identity(row)))) {
      throw new Error(`병원 목록 ${index + 1}번째 항목에 병원 키, 동일 지역 병원명 또는 등록 번호 중복이 있습니다.`);
    }
    ids.add(key);
    names.add(name);
    if (hospitalSeq) assigned.add(identity(row));
  }
  return data;
}

function compare(directory: Directory, sites: Site[], verifiedCountries: Set<Country>) {
  const byId = new Map(sites.map(site => [identity(site), site]));
  const knownNames = new Set(sites.map(byName));
  const countries = new Set(directory.hospitals.map(row => row.country));
  const verified = new Set<string>();
  const rows = directory.hospitals.map(row => {
    const match = byId.get(identity(row));
    // 등록은 명시한 국가, 번호, 병원명과 알려진 지역까지 확인한다. 이름 유사도만으로 연결하지 않는다.
    if (row.hospitalSeq && match && byName(match) === byName(row)
      && (!match.metrics?.region || normalize(match.metrics.region) === normalize(row.region))) {
      verified.add(identity(row));
      return {...row, result: "registered"};
    }
    // 장애 시 명부에서 빠진 병원이 미설치 대상으로 분류되지 않도록 한다.
    const absent = verifiedCountries.has(row.country) && row.status === "uninstalled" && !knownNames.has(byName(row));
    return {...row, result: absent ? "uninstalled" : "unknown"};
  });
  // 전체 명부를 선언해도 관리 병원이 빠졌거나 한 국가의 조회가 불가능하면 분모를 검증할 수 없다.
  const missing = sites.filter(site => countries.has(site.country) && !verified.has(identity(site))).length;
  const warning = !directory.complete ? "전체 명부 여부 미확인"
    : [...countries].some(country => !verifiedCountries.has(country)) ? "관리 병원 목록 미확인"
    : missing ? `관리 병원 ${missing}곳 누락 또는 등록 정보 불일치` : "";
  const regions = [...new Set(rows.map(area))].sort((a, b) => a.localeCompare(b, "ko"));
  return {rows, regions, warning};
}

const percent = new Intl.NumberFormat("ko-KR", {style: "percent", maximumFractionDigits: 1});

export function MarketCoverage({sites, verifiedCountries, onFocus}: {
  sites: Site[]; verifiedCountries: Set<Country>; onFocus: (point: Point) => void;
}) {
  const input = useRef<HTMLInputElement>(null);
  const [directory, setDirectory] = useState<Directory | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [region, setRegion] = useState("");
  const [query, setQuery] = useState("");
  const [limit, setLimit] = useState(12);
  const comparison = useMemo(() => directory && compare(directory, sites, verifiedCountries), [directory, sites, verifiedCountries]);
  const rows = useMemo(() => comparison?.rows.filter(row => !region || area(row) === region) ?? [], [comparison, region]);
  const registered = rows.filter(row => row.result === "registered").length;
  const uninstalled = rows.filter(row => row.result === "uninstalled");
  const unknown = rows.length - registered - uninstalled.length;
  const warning = comparison?.warning || (unknown ? `등록 여부 미확정 ${unknown}곳` : "");
  const term = normalize(query);
  const matches = uninstalled.filter(row => normalize(row.hospitalName + " " + area(row)).includes(term));

  async function open(file?: File) {
    setDirectory(null);
    setError("");
    setRegion("");
    setQuery("");
    setLimit(12);
    if (!file) return;
    setBusy(true);
    try {
      setDirectory(await readDirectory(file));
    } catch (e) {
      setError(e instanceof Error && e.constructor === Error ? e.message : "JSON 파일 형식을 확인해 주세요.");
    } finally {
      setBusy(false);
    }
  }

  return <section className="fleet-market" aria-label="외부 명부 대비 보급률">
    <header>
      <input hidden ref={input} type="file" accept=".json,application/json" aria-label="외부 병원 명부"
        onChange={event => {
          const file = event.target.files?.[0];
          if (file) void open(file);
          event.target.value = "";
        }}/>
      <button type="button" className="control" disabled={busy} onClick={() => input.current?.click()}>
        <Icon name="file" size={15}/>{busy ? "분석 중" : directory ? "명부 교체" : "명부 선택"}
      </button>
      <a href={exampleLink} download="boxer-market-example.json">JSON 예시</a>
      {directory && <button type="button" className="text-button" onClick={() => void open()}>초기화</button>}
    </header>
    <details>
      <summary>명부 작성 기준과 브라우저 내 분석</summary>
      <p>서버 전송 없이 이 화면에서만 비교합니다. 국가 코드(kr, us, id, vn)별 전체 대상 병원을 포함한 경우에만
        {" "}<code>complete</code>를 <code>true</code>로 지정해 주세요.</p>
      <p>등록 병원은 박서 병원 번호와 동일한 이름, 지역이 필요합니다. 미설치는 <code>uninstalled</code>,
        미확정은 <code>unknown</code>으로 구분해 주세요. 좌표는 선택 사항입니다.</p>
    </details>
    {error && <p role="alert">보급률 확인 불가<br/>{error}</p>}
    {directory && comparison && <>
      <select aria-label="보급률 비교 지역" value={region} onChange={e => {
        setRegion(e.target.value); setQuery(""); setLimit(12);
      }}>
        <option value="">명부 전체</option>
        {comparison.regions.map(name => <option key={name}>{name}</option>)}
      </select>
      <div className="fleet-market-totals">
        <span>명부 기준일 {directory.asOf} / {rows.length.toLocaleString()}곳</span>
        <div><strong>보급률</strong><b>{warning ? "확인 불가" : percent.format(registered / rows.length)}</b></div>
        {warning ? <p role="status">{warning}</p> :
          <progress aria-label="등록 병원 비율" value={registered} max={rows.length}/>}
        <div><span>등록 {registered.toLocaleString()}곳</span>
          <span>미설치 {uninstalled.length.toLocaleString()}곳{!warning && ` (${percent.format(uninstalled.length / rows.length)})`}</span></div>
        {unknown > 0 && <span>미확정 {unknown.toLocaleString()}곳</span>}
      </div>
      <input type="search" aria-label="미설치 병원 검색" placeholder="미설치 병원명, 지역 검색" value={query}
        onChange={event => {setQuery(event.target.value); setLimit(12);}}/>
      {matches.length ? <ul>{matches.slice(0, limit).map(row =>
        <li key={row.country + "-" + row.id}>
          <div><strong>{row.hospitalName}</strong><br/>{area(row)}</div>
          {row.lat != null && row.lng != null ?
            <button type="button" className="text-button" aria-label={row.hospitalName + " 지도 이동"}
              onClick={() => onFocus({lat: row.lat!, lng: row.lng!, label: row.hospitalName})}><Icon name="pin" size={14}/>지도</button>
            : <span>좌표 없음</span>}
        </li>)}</ul> : <p>미설치 병원 검색 결과 없음</p>}
      {limit < matches.length && <button type="button" className="control" onClick={() => setLimit(limit + 12)}>
        더 보기 ({limit}/{matches.length})</button>}
    </>}
  </section>;
}
