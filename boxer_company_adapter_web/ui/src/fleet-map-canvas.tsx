import {useEffect, useRef, useState, type PointerEvent} from "react";
import type {DeviceStatus} from "./api";
import {Icon} from "./icons";
import worldOutline from "./world-outline.json";

export type Coordinate = {lng: number; lat: number};
export type Extent = {west: number; east: number; south: number; north: number};
export type Camera = Coordinate & {zoom: number};
export type MapPin = Coordinate & {id: string; label: string; status: DeviceStatus};
export const worldCamera: Camera = {lng: 0, lat: 11, zoom: 1};
const maximumZoom = 112;
const land = new Path2D();
for (const ring of worldOutline) {
  ring.forEach(([lng, lat], index) => {
    if (index === 0) land.moveTo(lng, lat);
    else land.lineTo(lng, lat);
  });
  land.closePath();
}

function clamp(value: number, min: number, max: number) {
  return Math.max(min, Math.min(max, value));
}

export function cameraFor(extent: Extent): Camera {
  const {west, east, south, north} = extent;
  return {
    lng: (west + east) / 2,
    lat: (south + north) / 2,
    // 화면 크기가 달라도 선택한 지역의 양쪽 경계가 보이도록 한다.
    zoom: clamp(Math.min(300 / (east - west), 124 / (north - south)), 1, maximumZoom),
  };
}

export function pinExtent(pins: Coordinate[], margin: number): Extent {
  return {
    west: Math.min(...pins.map(({lng}) => lng)) - margin,
    east: Math.max(...pins.map(({lng}) => lng)) + margin,
    south: Math.min(...pins.map(({lat}) => lat)) - margin,
    north: Math.max(...pins.map(({lat}) => lat)) + margin,
  };
}

function drawMap(canvas: HTMLCanvasElement, width: number, height: number, camera: Camera, scale: number) {
  const context = canvas.getContext("2d");
  if (!context || scale <= 0) return;
  const density = Math.min(window.devicePixelRatio ?? 1, 2);
  const pixelWidth = Math.round(width * density);
  const pixelHeight = Math.round(height * density);
  if (canvas.width !== pixelWidth) canvas.width = pixelWidth;
  if (canvas.height !== pixelHeight) canvas.height = pixelHeight;
  context.resetTransform();
  context.clearRect(0, 0, pixelWidth, pixelHeight);
  context.setTransform(
    density * scale, 0, 0, -density * scale,
    density * (width / 2 - camera.lng * scale), density * (height / 2 + camera.lat * scale),
  );
  const grid = camera.zoom >= 24 ? 2 : camera.zoom >= 5 ? 10 : 30;
  context.beginPath();
  for (let lng = -180; lng <= 180; lng += grid) {
    context.moveTo(lng, -90);
    context.lineTo(lng, 90);
  }
  for (let lat = -90; lat <= 90; lat += grid) {
    context.moveTo(-180, lat);
    context.lineTo(180, lat);
  }
  context.strokeStyle = "#b8e4e5";
  context.globalAlpha = 0.13;
  context.lineWidth = 0.7 / scale;
  context.stroke();
  context.globalAlpha = 1;
  context.fillStyle = "#295159";
  context.fill(land);
  context.strokeStyle = "#79a9ab";
  context.globalAlpha = 0.63;
  context.lineWidth = 0.75 / scale;
  context.stroke(land);
}

type PinGroup = {x: number; y: number; items: MapPin[]};

function groupVisiblePins(pins: MapPin[], width: number, height: number, camera: Camera, scale: number) {
  const groups: PinGroup[] = [];
  const gap = 37;
  for (const pin of pins) {
    const x = width / 2 + (pin.lng - camera.lng) * scale;
    const y = height / 2 - (pin.lat - camera.lat) * scale;
    if (x < 13 || x > width - 13 || y < 13 || y > height - 13) continue;
    const nearby = groups.find((group) => Math.hypot(x - group.x, y - group.y) < gap);
    if (nearby) {
      const count = nearby.items.push(pin);
      nearby.x += (x - nearby.x) / count;
      nearby.y += (y - nearby.y) / count;
    } else groups.push({x, y, items: [pin]});
  }
  return groups;
}

export function FleetMapCanvas({pins, selectedId, camera, onCamera, onGroup, onReset}: {
  pins: MapPin[];
  selectedId?: string;
  camera: Camera;
  onCamera: (camera: Camera) => void;
  onGroup: (items: MapPin[]) => void;
  onReset: () => void;
}) {
  const viewport = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const drag = useRef<{id: number; x: number; y: number; camera: Camera} | null>(null);
  const [size, setSize] = useState({width: 0, height: 0});
  const scale = Math.min(size.width / 362, size.height / 150) * camera.zoom;

  useEffect(() => {
    const target = viewport.current;
    if (!target) return;
    const observer = new ResizeObserver(([entry]) => {
      const {width, height} = entry.contentRect;
      setSize({width, height});
    });
    observer.observe(target);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    if (canvas.current) drawMap(canvas.current, size.width, size.height, camera, scale);
  }, [size, camera, scale]);

  function dragStart(event: PointerEvent<HTMLCanvasElement>) {
    if (event.button !== 0 || camera.zoom === 1 || scale === 0) return;
    drag.current = {id: event.pointerId, x: event.clientX, y: event.clientY, camera};
    event.currentTarget.setPointerCapture(event.pointerId);
  }

  function dragMove(event: PointerEvent<HTMLCanvasElement>) {
    const start = drag.current;
    if (start?.id !== event.pointerId) return;
    onCamera({...start.camera,
      lng: clamp(start.camera.lng - (event.clientX - start.x) / scale, -177, 177),
      lat: clamp(start.camera.lat + (event.clientY - start.y) / scale, -85, 85),
    });
  }

  function changeZoom(factor: number) {
    const zoom = clamp(camera.zoom * factor, 1, maximumZoom);
    onCamera(zoom === 1 ? worldCamera : {...camera, zoom});
  }

  const groups = scale > 0 ? groupVisiblePins(pins, size.width, size.height, camera, scale) : [];
  return <div className="fleet-map-viewport" ref={viewport} data-zoomed={camera.zoom > 1}>
    <canvas ref={canvas} aria-hidden="true" onPointerDown={dragStart} onPointerMove={dragMove}
      onLostPointerCapture={() => {drag.current = null;}}/>
    {groups.map(({x, y, items}) => {
      const first = items[0];
      const isGroup = items.length > 1;
      const status = items.some(({status}) => status === "attention") ? "attention" :
        items.some(({status}) => status === "unknown") ? "unknown" : "healthy";
      const label = isGroup ? `병원 ${items.length}곳 지도 영역` : first.label;
      return <button key={first.id} className={`fleet-map-marker ${status}${isGroup ? " cluster" : ""}`}
        style={{left: x, top: y}} aria-label={label} title={label}
        aria-pressed={items.some(({id}) => id === selectedId)} onClick={() => onGroup(items)}>
        {isGroup ? items.length : <Icon name="pin" size={15}/>}
      </button>;
    })}
    <div className="fleet-map-zoom" role="group" aria-label="지도 보기 설정">
      <button type="button" onClick={() => changeZoom(1.7)} aria-label="지도 확대" disabled={camera.zoom >= maximumZoom}>
        <Icon name="plus" size={16}/>
      </button>
      <button type="button" onClick={() => changeZoom(1 / 1.7)} aria-label="지도 축소" disabled={camera.zoom <= 1}>
        <Icon name="minus" size={16}/>
      </button>
      <button type="button" onClick={onReset} aria-label="지도 초기 위치" title="지도 초기 위치">
        <Icon name="map" size={16}/>
      </button>
    </div>
  </div>;
}
