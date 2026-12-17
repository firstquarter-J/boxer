import {Map, setWorkerUrl, type ExpressionSpecification, type StyleSpecification, type SymbolLayerSpecification} from "maplibre-gl";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import "maplibre-gl/dist/maplibre-gl.css";
import seoulDistricts from "./seoul-districts.json";

// 실행 코드와 워커는 웹 빌드에 포함하고, 배경 지도 데이터만 외부에서 받는다.
setWorkerUrl(workerUrl);
const tilesOrigin = "https://tiles.openfreemap.org";
const localName: ExpressionSpecification = ["coalesce", ["get", "name"], ["get", "name_en"], ""];

// 같은 벡터 타일의 장소와 아이콘을 쓴다. 이름 없는 주차장과 약국은 기호만으로도 구분된다.
function places(id: string, minzoom: number, classes: string[], color: string): SymbolLayerSpecification {
  return {
    id, type: "symbol", source: "openmaptiles", "source-layer": "poi", minzoom,
    filter: ["all",
      ["in", ["get", "class"], ["literal", classes]],
      ["any", ["!=", localName, ""], ["in", ["get", "class"], ["literal", ["parking", "pharmacy"]]]],
    ],
    layout: {
      "symbol-sort-key": ["coalesce", ["get", "rank"], 1000],
      "icon-image": ["match", ["get", "class"], "office", "building", ["get", "class"]],
      "icon-size": 0.75, "icon-padding": ["step", ["zoom"], 15, 14, 10, 16, 7, 17, 5],
      "text-field": localName, "text-font": ["Noto Sans Regular"],
      "text-size": ["interpolate", ["linear"], ["zoom"], 14, 11, 18, 13],
      "text-max-width": 8, "text-padding": 4,
      "text-variable-anchor": ["top", "bottom", "left", "right"], "text-radial-offset": 0.85,
    },
    paint: {"text-color": color, "text-halo-color": "#fff", "text-halo-width": 1.5},
  };
}

function styleForHospitals(style: StyleSpecification) {
  for (const layer of style.layers) {
    if (layer.type === "fill") {
      if (layer.id === "building") layer.paint = {...layer.paint, "fill-color": "#dce3e8"};
      if (layer.id === "water") layer.paint = {...layer.paint, "fill-color": "#bddce6"};
    }
    if (layer.type !== "symbol") continue;
    // 병원 주변에서는 큰 도시명과 영문 병기를 줄여 도로명과 핀이 읽히게 한다.
    if (/^label_(city|town|state|country)/.test(layer.id)) {
      layer.maxzoom = Math.min(layer.maxzoom ?? 14, 14);
    }
    if (layer.id.includes("shield") && layer.filter) {
      // 도로번호가 없는 구간에는 표지판 길이 비교를 적용하지 않는다.
      layer.filter = ["all", ["has", "ref_length"], layer.filter as ExpressionSpecification];
    }
    if (layer.id.startsWith("label_country")) {
      layer.layout = {...layer.layout, "text-field": ["coalesce", ["get", "name:ko"], ["get", "name_en"], ["get", "name"]]};
    } else if (layer.id.startsWith("highway-name") || layer.id.startsWith("label_")) {
      layer.layout = {...layer.layout, "text-field": localName};
      layer.paint = {...layer.paint, "text-color": "#465768"};
    }
  }
  // 뒤쪽 기호부터 배치하므로 도로명과 역을 상점보다 우선한다. 운영 병원 핀은 지도 위에 따로 표시한다.
  const labels = style.layers.findIndex((layer) => layer.type === "symbol");
  style.layers.splice(labels < 0 ? style.layers.length : labels, 0,
    places("nearby-shops", 16, ["cafe", "restaurant", "fast_food", "bakery", "shop", "clothing_store",
      "lodging", "office", "building", "commercial"], "#795338"),
    places("nearby-services", 15, ["bus", "parking", "pharmacy", "bank", "grocery", "post", "fuel"], "#455e78"),
    places("nearby-landmarks", 14, ["park", "school", "college", "hospital", "library", "museum",
      "town_hall", "police", "stadium", "attraction"], "#346956"),
    places("nearby-stations", 11, ["railway"], "#245388"),
  );
  // 서울 전체 배율의 기본 타일에 빠져 있는 자치구 이름만 보충한다. 도로와 경계는 공통 지도를 쓴다.
  style.sources.districts = {
    type: "geojson",
    data: {
      type: "FeatureCollection",
      features: Object.entries(seoulDistricts.labels).map(([name, coordinates]) => ({
        type: "Feature", properties: {name}, geometry: {type: "Point", coordinates},
      })),
    },
  };
  style.layers.push({
    id: "seoul-districts", source: "districts", type: "symbol", minzoom: 8, maxzoom: 14,
    layout: {
      "text-field": ["get", "name"], "text-font": ["Noto Sans Regular"], "text-size": 12,
      "text-variable-anchor": ["center", "top", "bottom", "left", "right"], "text-padding": 1,
    },
    paint: {"text-color": "#285665", "text-halo-color": "#fff", "text-halo-width": 1.5},
  });
  // MapLibre가 직접 그리지 않는 병원 버튼과 이름표 영역도 배경 글자의 충돌 검사에 포함한다.
  style.sources["hospital-pins"] = {type: "geojson", data: {type: "FeatureCollection", features: []}};
  style.layers.push({
    id: "hospital-pin-space", source: "hospital-pins", type: "symbol", minzoom: 11,
    layout: {
      "icon-image": "circle", "icon-allow-overlap": true,
      "icon-padding": ["case", ["get", "selected"], ["literal", [44, 58, 10, 58]], ["literal", [10]]],
    },
    paint: {"icon-opacity": 0},
  });
  return style;
}

export function createBaseMap(container: HTMLElement) {
  const map = new Map({
    container,
    style: `${tilesOrigin}/styles/positron`,
    transformStyle: (_, style) => styleForHospitals(style),
    transformRequest: (url) => {
      // 외부 스타일이나 타일 목록에서 내부 API 또는 다른 호스트를 참조하지 못하게 한다.
      if (new URL(url).origin !== tilesOrigin) throw new Error("허용되지 않은 지도 데이터 주소");
      return {url, credentials: "same-origin", referrerPolicy: "no-referrer"};
    },
    renderWorldCopies: false,
    maxZoom: 20,
    dragRotate: false,
    touchPitch: false,
    locale: {"Map.Title": "병원 지도", "AttributionControl.ToggleAttribution": "지도 출처"},
  });
  map.touchZoomRotate.disableRotation();
  map.keyboard.disableRotation();
  return map;
}
