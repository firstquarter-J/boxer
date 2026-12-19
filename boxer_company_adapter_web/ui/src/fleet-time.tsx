import {useCallback, useEffect, useState} from "react";
import "./fleet-time.css";

const minute = 60_000;
const tick = (time: number) => Math.floor(time / minute);
// 브라우저 시간대에 관계없이 날짜 입력과 양끝 눈금을 한국 시각으로 맞춘다.
const kst = (index: number) => new Date((index + 9 * 60) * minute).toISOString().slice(0, 16);
const caption = (index: number) => kst(index).slice(5).replace("T", " ");

export function ReplayBar({start, end, at, loading, onTime}: {
  start: number; end: number; at: number | null; loading: boolean; onTime: (at: number | null) => void;
}) {
  const [stride, setStride] = useState(1);
  const [playing, setPlaying] = useState(false);
  const [preview, setPreview] = useState<number | null>(null);
  const [dragging, setDragging] = useState(false);
  const [typed, setTyped] = useState<string | null>(null);
  const first = tick(start), last = tick(end);
  const current = tick(at ?? end);
  const shown = Math.min(last, Math.max(first, preview ?? current));

  // 분 중간에 수집된 관측값도 선택할 수 있게 해당 분 마지막 시각까지만 조회한다.
  const seek = useCallback((index: number) => {
    const bounded = Math.max(first, Math.min(index, last));
    setPreview(null);
    setTyped(null);
    onTime(Math.min((bounded + 1) * minute - 1, end));
  }, [first, last, end, onTime]);

  // 드래그 중에는 시각만 표시하고, 키보드 연속 이동도 마지막 선택 한 번만 전송한다.
  useEffect(() => {
    if (preview === null || dragging || loading) return;
    const timer = window.setTimeout(() => seek(preview), 200);
    return () => window.clearTimeout(timer);
  }, [preview, dragging, loading, seek]);

  useEffect(() => {
    if (!playing || loading || dragging) return;
    if (at === null || current >= last) {
      setPlaying(false);
      return;
    }
    // 직전 조회가 끝나야 다음 한 번을 예약한다. 느린 원천에 재생 요청이 쌓이지 않는다.
    const timer = window.setTimeout(() => seek(current + stride), 1200);
    return () => window.clearTimeout(timer);
  }, [playing, loading, dragging, at, current, last, stride, seek]);

  function toggle() {
    if (!playing && (at === null || current >= last)) seek(first);
    setPlaying(!playing);
  }

  return <section className="fleet-replay" aria-label="지도 이력 재생">
    <div className="replay-time">
      <form onSubmit={(event) => {
        event.preventDefault();
        if (!loading) seek(typed ? tick(Date.parse(typed + "+09:00")) : shown);
      }}>
        <input type="datetime-local" aria-label="조회 시각 (한국 시간)" min={kst(first)} max={kst(last)}
          value={typed ?? kst(shown)} required onFocus={() => setPlaying(false)}
          onChange={(event) => {setPlaying(false); setPreview(null); setTyped(event.target.value);}}/>
        <button type="submit" disabled={loading || typed === "" || (!typed && at !== null)}>이동</button>
      </form>
      <button type="button" className="replay-live" aria-pressed={at === null}
        onClick={() => {setPlaying(false); setPreview(null); setTyped(null); onTime(null);}}>실시간</button>
    </div>
    <input type="range" aria-label="지도 조회 시각" aria-valuetext={caption(shown) + " 한국 시간"}
      min={first} max={last} step={1} value={shown} disabled={first === last}
      onPointerDown={() => {setPlaying(false); setDragging(true);}}
      onPointerUp={() => setDragging(false)} onPointerCancel={() => setDragging(false)}
      onBlur={() => setDragging(false)}
      onChange={(event) => {setPlaying(false); setTyped(null); setPreview(Number(event.target.value));}}/>
    <div className="replay-range"><span>{caption(first)}</span>
      <span>{loading ? "조회 중" : "한국 시간"}</span><span>{caption(last)}</span>
    </div>
    <div className="replay-controls">
      <button type="button" disabled={loading || shown <= first}
        onClick={() => {setPlaying(false); seek(shown - stride);}}>이전</button>
      <button type="button" className="replay-play" disabled={!playing && (loading || first === last)}
        onClick={toggle}>{playing ? "정지" : "재생"}</button>
      <button type="button" disabled={loading || shown >= last}
        onClick={() => {setPlaying(false); seek(shown + stride);}}>다음</button>
      <select aria-label="이동 및 재생 간격" value={stride} onChange={(event) => setStride(Number(event.target.value))}>
        <option value={1}>1분씩</option><option value={10}>10분씩</option>
        <option value={60}>1시간씩</option><option value={1440}>1일씩</option>
      </select>
    </div>
  </section>;
}
