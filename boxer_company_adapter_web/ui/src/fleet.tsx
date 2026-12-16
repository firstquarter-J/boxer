import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";
import {
  ApiError, formatTime, request, statusLabels,
  type Device, type DeviceDetail, type DeviceSelection, type DeviceSnapshot, type DeviceStatus,
} from "./api";
import { Icon } from "./icons";

const statusOrder = ["attention", "unknown", "healthy"] as const;
const events: Record<string, string> = {
  recording: "녹화 이상",
  captureboard: "캡처보드 이상",
  capture_board: "캡처보드 이상",
  led: "LED 누락 확인",
  led_missing: "LED 누락 확인",
};
const sources: Record<string, string> = {
  inventory: "장비 목록",
  redis: "연결 상태",
  notifications: "최근 이벤트",
  led: "LED 점검",
  recordings: "녹화 기록",
};

function Status({ status }: {status: DeviceStatus}) {
  return <span className={"status " + status}><i/>{statusLabels[status]}</span>;
}

export function Fleet({
  active, selected, requestedDevice, onSelect, onChat, onSessionError, children,
}: {
  active: boolean;
  selected: DeviceSelection | null;
  requestedDevice: number | null;
  onSelect: (selection: DeviceSelection | null) => void;
  onChat: () => void;
  onSessionError: (error: unknown) => void;
  children: ReactNode;
}) {
  const [snapshot, setSnapshot] = useState<DeviceSnapshot | null>(null);
  const [detail, setDetail] = useState<DeviceDetail | null>(null);
  const [draft, setDraft] = useState("");
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState<DeviceStatus | "">("");
  const [page, setPage] = useState(1);
  const [revision, setRevision] = useState(0);
  const [snapshotId, setSnapshotId] = useState<string | null>(null);
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [mobilePanel, setMobilePanel] = useState<"fleet" | "selected" | "chat">("fleet");
  const refreshSelection = useRef<AbortController | null>(null);

  useEffect(() => () => refreshSelection.current?.abort(), []);

  useEffect(() => {
    if (requestedDevice !== null) refreshSelection.current?.abort();
  }, [requestedDevice]);

  useEffect(() => {
    if (!active) return;
    const abort = new AbortController();
    const params = new URLSearchParams({search, page: String(page)});
    if (status) params.set("status", status);
    if (snapshotId) params.set("snapshotId", snapshotId);
    setBusy(true);
    setError("");

    void request<DeviceSnapshot>("/api/devices?" + params, {signal: abort.signal})
      .then((value) => {
        if (!abort.signal.aborted) setSnapshot(value);
      })
      .catch((failure: unknown) => {
        if (abort.signal.aborted) return;
        onSessionError(failure);
        if (failure instanceof ApiError && failure.code === "snapshot_expired" && snapshotId) {
          setSnapshotId(null);
          setPage(1);
          return;
        }
        setSnapshot(null);
        setError(failure instanceof Error ? failure.message : "장비 목록 조회에 실패했습니다.");
      })
      .finally(() => { if (!abort.signal.aborted) setBusy(false); });
    return () => abort.abort();
  }, [search, status, page, revision, snapshotId, active, onSessionError]);

  useEffect(() => {
    if (!active || !selected) return;
    const abort = new AbortController();
    const params = new URLSearchParams({snapshotId: selected.snapshotId});
    setDetail(null);
    setDetailError("");
    void request<DeviceDetail>(
      "/api/devices/" + selected.device.deviceSeq + "?" + params,
      {signal: abort.signal},
    ).then((value) => {
      if (!abort.signal.aborted) setDetail(value);
    }).catch((failure: unknown) => {
      if (abort.signal.aborted) return;
      onSessionError(failure);
      setDetailError(failure instanceof Error ? failure.message : "장비 상세 조회에 실패했습니다.");
    });
    return () => abort.abort();
  }, [selected, active, onSessionError]);

  useEffect(() => {
    if (!active || requestedDevice === null) return;
    const abort = new AbortController();
    void request<DeviceDetail>("/api/devices/" + requestedDevice, {signal: abort.signal})
      .then((value) => {
        if (abort.signal.aborted) return;
        onSelect(value);
        setMobilePanel("selected");
      }).catch((failure: unknown) => {
        if (abort.signal.aborted) return;
        onSessionError(failure);
        setError(failure instanceof Error ? failure.message : "장비를 찾을 수 없습니다.");
      });
    return () => abort.abort();
  }, [active, requestedDevice, onSelect, onSessionError]);

  function resetSnapshot() {
    setSnapshotId(null);
    setPage(1);
    setRevision((value) => value + 1);
  }

  function refresh() {
    resetSnapshot();
    if (selected) {
      // 선택한 장비의 대화 범위는 유지하고 최신 현황으로 카드만 갱신한다.
      refreshSelection.current?.abort();
      const abort = new AbortController();
      refreshSelection.current = abort;
      void request<DeviceDetail>("/api/devices/" + selected.device.deviceSeq, {signal: abort.signal})
        .then((value) => { if (!abort.signal.aborted) onSelect(value); })
        .catch((failure: unknown) => {
          if (abort.signal.aborted) return;
          onSessionError(failure);
          setDetailError(failure instanceof Error ? failure.message : "장비 상세 갱신에 실패했습니다.");
        });
    }
  }

  function submitSearch(event: FormEvent) {
    event.preventDefault();
    if (draft.trim() === search) return;
    setSearch(draft.trim());
    setPage(1);
    setSnapshotId(snapshot?.snapshotId ?? null);
  }

  function filter(value: DeviceStatus | "") {
    setStatus(value);
    setPage(1);
    setSnapshotId(snapshot?.snapshotId ?? null);
  }

  function goToPage(value: number) {
    if (!snapshot) return;
    setSnapshotId(snapshot.snapshotId);
    setPage(value);
  }

  function select(device: Device) {
    if (!snapshot) return;
    refreshSelection.current?.abort();
    onSelect({device, asOf: snapshot.asOf, snapshotId: snapshot.snapshotId});
    setMobilePanel("selected");
  }

  const rowDevice = selected?.device;
  const currentDetail = detail?.device.deviceSeq === rowDevice?.deviceSeq
    && detail?.snapshotId === selected?.snapshotId ? detail : null;
  const device = currentDetail?.device ?? rowDevice;

  return <div hidden={!active} className={"fleet-page mobile-" + mobilePanel}>
    <header className="page-heading fleet-heading">
      <div><h1>장비 현황</h1>
        <div className="heading-meta">
          <span className="signal"/>{snapshot ? <>{formatTime(snapshot.asOf)} KST 기준</> : "한국 운영 장비"}
          {busy && <span className="loading-caption" role="status">조회 중</span>}
        </div>
      </div>
      <button className="control" onClick={refresh} disabled={busy}>
        <Icon name="refresh" size={16}/>새로고침
      </button>
    </header>
    <div className="metrics" aria-label="장비 상태 필터">
      {(["", ...statusOrder] as const).map((key) => <button key={key}
        className={"metric " + (key || "all")} aria-pressed={status === key}
        onClick={() => filter(key)} disabled={busy}>
        <span className="metric-label">
          <span className="metric-icon"><Icon size={17} name={
            !key ? "fleet" : key === "attention" ? "alert" : key === "unknown" ? "clock" : "check"
          }/></span>{key ? statusLabels[key] : "관리 대상"}
        </span>
        <strong>{snapshot ? (key ? snapshot.counts[key] : snapshot.total).toLocaleString("ko-KR") : "—"}
          <small>대</small>
        </strong>
      </button>)}
    </div>
    {snapshot?.sourceErrors?.length ? <div className="notice" role="status">
      <Icon name="alert" size={17}/>일부 조회 지연
      <span>{snapshot.sourceErrors.map((source) => sources[source] ?? "기타 원천").join(", ")}</span>
    </div> : null}
    {error && <p className="inline-error" role="alert">{error}</p>}
    <div className={"fleet-grid" + (device ? " has-selection" : "")}>
      <section className="panel fleet-list">
        <header className="panel-toolbar">
          <h2>장비 목록</h2>
          <form onSubmit={submitSearch} className="search-form">
            <Icon name="search" size={16}/>
            <input type="search" aria-label="장비 검색" placeholder="장비명, 병원, 진료실"
              value={draft} onChange={(event) => setDraft(event.target.value)} maxLength={100}/>
            <button className="text-button" disabled={busy}>검색</button>
          </form>
        </header>
        <div className="table-scroll">
          <table className="equipment" aria-busy={busy}>
            <thead><tr><th scope="col">장비 / 병원</th><th scope="col">현재 상태</th>
              <th scope="col">오늘 녹화</th><th scope="col">마지막 보고</th></tr></thead>
            <tbody>{snapshot?.devices.map((item) => <tr key={item.deviceSeq}
              className={item.deviceSeq === device?.deviceSeq ? "selected" : ""}
              onClick={() => select(item)}>
              <td>
                <button className="device-name" aria-current={item.deviceSeq === device?.deviceSeq ? "true" : undefined}
                  onClick={(event) => { event.stopPropagation(); select(item); }}>{item.deviceName}</button>
                <small>{item.hospitalName} {item.roomName}</small>
              </td>
              <td><Status status={item.status}/></td>
              <td className="numeral">{item.recordingCount == null ? "조회 불가" : item.recordingCount + "건"}</td>
              <td className="numeral muted">{formatTime(item.lastReportedAt)}</td>
            </tr>)}</tbody>
          </table>
        </div>
        {!snapshot?.devices.length && <p className="empty" role="status">
          {busy ? "장비 조회 중" : error ? "장비 조회 불가" : "조건에 맞는 장비 없음"}
        </p>}
        <footer className="pagination">
          <span>{page} 페이지</span>
          <div>
            <button className="control icon-only" aria-label="이전 페이지"
              disabled={busy || page <= 1} onClick={() => goToPage(page - 1)}><Icon name="back" size={15}/></button>
            <button className="control icon-only" aria-label="다음 페이지"
              disabled={busy || !snapshot?.nextPage} onClick={() => snapshot?.nextPage && goToPage(snapshot.nextPage)}>
              <Icon name="chevron" size={15}/>
            </button>
          </div>
        </footer>
      </section>
      {device && <section className="panel device-panel" aria-label="선택 장비">
        <header className="panel-toolbar">
          <button className="control icon-only mobile-back" aria-label="장비 목록"
            onClick={() => setMobilePanel("fleet")}><Icon name="back" size={16}/></button>
          <h2>{device.deviceName}</h2>
          <button className="control icon-only dismiss" aria-label="장비 상세 닫기"
            onClick={() => { refreshSelection.current?.abort(); onSelect(null); setMobilePanel("fleet"); }}>
            <Icon name="close" size={16}/>
          </button>
        </header>
        <div className={"device-summary " + (mobilePanel === "chat" ? "mobile-summary-hidden" : "")}>
          <div className="location"><Icon name="hospital" size={16}/>{device.hospitalName} {device.roomName}</div>
          <div className="device-status"><Status status={device.status}/><span>{device.reason}</span></div>
          <dl className="device-measure">
            <div><dt>오늘 녹화</dt>
              <dd>{device.recordingCount == null ? "조회 불가" : device.recordingCount + "건"}</dd></div>
            <div><dt>마지막 녹화</dt><dd>{device.recordingCount === 0 ? "없음" : formatTime(device.lastRecordedAt, true)}</dd></div>
          </dl>
          <dl className="device-facts">
            <div><dt>등록 버전</dt><dd>{device.version ?? "미확인"}</dd></div>
            <div><dt>마지막 보고</dt><dd>{formatTime(device.lastReportedAt)}</dd></div>
            <div><dt>조회 시각</dt><dd>{formatTime(currentDetail?.asOf ?? selected?.asOf)} KST</dd></div>
            {currentDetail?.sourceAsOf?.recordings && <div><dt>녹화 집계 시각</dt>
              <dd>{formatTime(currentDetail.sourceAsOf.recordings)} KST</dd></div>}
          </dl>
          <details className="recent">
            <summary>최근 24시간 이상 이력</summary>
            {!currentDetail && !detailError ? <p>이벤트 조회 중</p> : null}
            {detailError ? <p role="alert">{detailError}</p> : null}
            {currentDetail && (
              <ul>
                {currentDetail.sourceErrors.some((id) => ["notifications", "led", "inventory"].includes(id))
                  && <li>일부 이벤트 조회 불가</li>}
                {currentDetail.device.events.length ?
                  currentDetail.device.events.map((event, index) => <li key={index}>
                    <span>{events[event.kind] ?? "장비 이상"}</span><time>{formatTime(event.occurredAt)}</time>
                  </li>) : <li>수집 범위 내 이벤트 없음</li>}
              </ul>
            )}
          </details>
        </div>
        <div className="scope-header">
          <h3><Icon name="chat" size={17}/>이 장비에 질문</h3>
          <button className="text-button" onClick={onChat}>대화 화면</button>
          <button className="control open-mobile-chat" onClick={() => setMobilePanel("chat")}>질문 작성</button>
        </div>
        <div className="embedded-chat">{children}</div>
        <button className="text-button mobile-back mobile-summary-back"
          onClick={() => setMobilePanel("selected")}>장비 요약</button>
      </section>}
    </div>
  </div>;
}
