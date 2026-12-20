import {useEffect, useLayoutEffect, useRef, useState} from "react";
import {createPortal} from "react-dom";
import type {GeoJSONSource, Map as BaseMap} from "maplibre-gl";
import {statusLabels, statusOrder, type DeviceStatus} from "./api";
import {Icon} from "./icons";

export type Coordinate = {lng: number; lat: number};
export type Extent = {west: number; east: number; south: number; north: number};
export type MapPin = Coordinate & {id: string; label: string; status: DeviceStatus; estimated: boolean};
type PinGroup = {x: number; y: number; items: MapPin[]};
export type MapFocus = Extent | Coordinate;

export function pinExtent(pins: Coordinate[]): Extent {
  const longitudes = pins.map(({lng}) => lng);
  const latitudes = pins.map(({lat}) => lat);
  return {
    west: Math.min(...longitudes), east: Math.max(...longitudes),
    south: Math.min(...latitudes), north: Math.max(...latitudes),
  };
}

// 화면에 보이는 핀만 픽셀 간격으로 묶는다. 병원명, 상태와 선택 목록은 박서 안에 유지한다.
function groupVisiblePins(map: BaseMap, pins: MapPin[]) {
  const {clientWidth: width, clientHeight: height} = map.getContainer();
  const groups: PinGroup[] = [];
  for (const pin of pins) {
    const {x, y} = map.project(pin);
    if (x < 13 || x > width - 13 || y < 13 || y > height - 13) continue;
    const nearby = groups.find((group) => Math.hypot(x - group.x, y - group.y) < 37);
    if (nearby) {
      const count = nearby.items.push(pin);
      nearby.x += (x - nearby.x) / count;
      nearby.y += (y - nearby.y) / count;
    } else groups.push({x, y, items: [pin]});
  }
  return groups;
}

function focusMap(map: BaseMap, focus: MapFocus, area: HTMLElement) {
  // 도구와 병원 창을 제외한 영역의 중심에 핀을 맞춘다.
  const {clientWidth: width, clientHeight: height} = map.getContainer();
  const left = area.offsetLeft, top = area.offsetTop;
  const right = width - left - area.clientWidth, bottom = height - top - area.clientHeight;
  if ("lng" in focus) {
    // 병원 선택 시 주변 도로가 보이는 높이로 이동하되 더 확대해 둔 화면은 유지한다.
    map.easeTo({center: focus, zoom: Math.max(map.getZoom(), 16.4), duration: 0,
      offset: [(left - right) / 2, (top - bottom) / 2]});
    return;
  }
  const {west, south, east, north} = focus;
  // 세로 화면에서는 세계 지도 최소 배율에서도 경도가 잘려 한국을 포함한 아시아 쪽부터 보여준다.
  if (east - west >= 360 && width < height) {
    map.jumpTo({center: [115, 20], zoom: map.getMinZoom(true)});
    return;
  }
  map.fitBounds([west, south, east, north], {
    duration: 0, padding: east - west >= 360 ? 0 : {top, right, bottom, left},
  });
}

export function FleetMapCanvas({pins, selectedId, focus, onManualMove, onGroup, onReset}: {
  pins: MapPin[];
  selectedId?: string;
  focus: MapFocus | null;
  onManualMove: () => void;
  onGroup: (items: MapPin[]) => void;
  onReset: () => void;
}) {
  const visibleArea = useRef<HTMLDivElement>(null);
  const container = useRef<HTMLDivElement>(null);
  const [map, setMap] = useState<BaseMap | null>(null);
  const [initialView, setInitialView] = useState<{center?: Coordinate; zoom?: number}>({});
  const [status, setStatus] = useState<"loading" | "ready" | "unavailable">("loading");
  const [groups, setGroups] = useState<PinGroup[]>([]);
  const [zoom, setZoom] = useState(0);

  useEffect(() => {
    let disposed = false;
    let instance: BaseMap | undefined;
    const unavailable = () => {if (!disposed) setStatus("unavailable");};
    const timer = window.setTimeout(unavailable, 15_000);
    const ready = () => {
      window.clearTimeout(timer);
      if (!disposed) setStatus("ready");
    };
    // 지도 코드, WebGL 또는 외부 지도에 문제가 생겨도 병원 목록과 상세 조회는 독립적으로 동작한다.
    void import("./fleet-map-base").then(({createBaseMap}) => {
      if (disposed || !container.current) return;
      instance = createBaseMap(container.current);
      if (initialView.center) instance.jumpTo(initialView);
      instance.on("error", unavailable);
      instance.on("webglcontextlost", unavailable);
      // load는 타일이 모두 실패해도 발생한다. 실제 배경 타일이 도착하면 지연과 장애 표시를 해제한다.
      instance.on("sourcedata", ({sourceId, tile}) => {
        if (sourceId === "openmaptiles" && tile?.state === "loaded") ready();
      });
      instance.on("webglcontextrestored", ready);
      setMap(instance);
    }).catch(unavailable);
    return () => {
      disposed = true;
      window.clearTimeout(timer);
      instance?.remove();
    };
  }, [initialView]);

  useEffect(() => {
    if (!map) return;
    // 로컬 워커에서 핀과 선택된 이름표의 영역을 비운다. 병원명과 장비 정보는 전달하지 않는다.
    const update = () => {
      void map.getSource<GeoJSONSource>("hospital-pins")?.setData({
        type: "FeatureCollection",
        features: pins.map(({id, lng, lat}) => ({
          type: "Feature", properties: {selected: id === selectedId}, geometry: {type: "Point", coordinates: [lng, lat]},
        })),
      });
    };
    const subscription = map.on("style.load", update);
    update();
    return () => subscription.unsubscribe();
  }, [map, pins, selectedId]);

  useLayoutEffect(() => {
    if (!map) return;
    const updatePins = () => setGroups(groupVisiblePins(map, pins));
    const move = map.on("move", updatePins);
    updatePins();
    return () => move.unsubscribe();
  }, [map, pins]);

  useLayoutEffect(() => {
    const area = visibleArea.current;
    if (!map || !area) return;
    // 화면 회전 때 선택한 지역을 다시 맞추되 직접 이동한 지도를 원점으로 되돌리지 않는다.
    const start = map.on("movestart", (event) => {if (event.originalEvent) onManualMove();});
    const resize = new ResizeObserver(() => {if (focus) focusMap(map, focus, area);});
    if (focus) resize.observe(area);
    const end = map.on("moveend", () => setZoom(map.getZoom()));
    return () => {
      start.unsubscribe();
      resize.disconnect();
      end.unsubscribe();
    };
  }, [map, focus, onManualMove]);

  return <div className="fleet-map-viewport" role="group" aria-label="병원 지도">
    <div className="fleet-map-base" ref={container}/>
    <div className="fleet-map-visible-area" ref={visibleArea} aria-hidden="true"/>
    {map && createPortal(groups.map(({x, y, items}) => {
      const first = items[0];
      const isGroup = items.length > 1;
      const pinStatus = statusOrder.find((status) => items.some((item) => item.status === status)) ?? "unknown";
      const estimated = !isGroup && first.estimated;
      const label = isGroup ? `병원 ${items.length}곳 지도 영역` : first.label + (estimated ? " (도로 구간 추정)" : "");
      return <button key={first.id} className={`fleet-map-marker ${pinStatus}${isGroup ? " cluster" : estimated ? " estimated" : ""}`}
        style={{left: x, top: y}} aria-label={label} aria-description={statusLabels[pinStatus]}
        title={`${label}, ${statusLabels[pinStatus]}`} type="button"
        aria-pressed={items.some(({id}) => id === selectedId)} onClick={() => onGroup(items)}>
        {isGroup ? items.length : <Icon name="pin" size={15}/>}
        {!isGroup && first.id === selectedId && <span className="fleet-map-pin-label">{label}</span>}
      </button>;
    }), map.getCanvasContainer())}
    {map && <div className="fleet-map-zoom" role="group" aria-label="지도 보기 설정">
      <button type="button" aria-label="지도 확대" disabled={zoom >= map.getMaxZoom() - 0.001}
        onClick={(event) => map.zoomIn({}, {originalEvent: event.nativeEvent})}>
        <Icon name="plus" size={16}/>
      </button>
      <button type="button" aria-label="지도 축소" disabled={zoom <= map.getMinZoom(true) + 0.001}
        onClick={(event) => map.zoomOut({}, {originalEvent: event.nativeEvent})}>
        <Icon name="minus" size={16}/>
      </button>
      <button type="button" onClick={onReset} aria-label="지도 초기 위치" title="지도 초기 위치">
        <Icon name="map" size={16}/>
      </button>
    </div>}
    {status !== "ready" && <div className="fleet-map-notice" role="status">
      {status === "loading" ? "배경 지도 불러오는 중" : <>배경 지도 조회 불가
        <button type="button" onClick={() => {
          setMap(null);
          setStatus("loading");
          setInitialView(map ? {center: map.getCenter(), zoom: map.getZoom()} : {});
        }}>다시 시도</button>
      </>}
    </div>}
  </div>;
}
