import { lazy, Suspense, useCallback, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { ApiError, post, request, type DeviceSelection, type Session } from "./api";
import { Chat, useConversation } from "./chat";
import { Fleet } from "./fleet";
import { Flows } from "./flows";
import { Icon } from "./icons";
import "./styles.css";

const FleetMap = lazy(() => import("./fleet-map"));
const views = [
  {id: "map", label: "운영 지도"},
  {id: "fleet", label: "장비 현황"},
  {id: "chat", label: "박서 대화"},
  {id: "flow", label: "질문 처리 구조"},
] as const;
type View = typeof views[number]["id"];

function Brand() {
  return <div className="brand"><span className="brand-icon"><Icon name="cube" size={22}/></span>
    <span>박서<small>운영 콘솔</small></span>
  </div>;
}

function Console({session, onSessionError}: {
  session: Session;
  onSessionError: (error: unknown) => void;
}) {
  const workspace = useRef<HTMLElement>(null);
  const [view, setView] = useState<View>("map");
  const [lastView, setLastView] = useState<Exclude<View, "flow">>("map");
  const [focusFlow, setFocusFlow] = useState("web");
  const [selection, setSelection] = useState<DeviceSelection | null>(null);
  const [requestedDevice, requestDevice] = useState<number | null>(null);
  const [logoutError, setLogoutError] = useState("");
  const selectedSeq = selection?.device.deviceSeq ?? null;
  const thread = useConversation(session.csrfToken ?? "", onSessionError);
  const {reset} = thread;

  const select = useCallback((item: DeviceSelection | null) => {
    const seq = item?.device.deviceSeq ?? null;
    if (selectedSeq !== seq) reset();
    setSelection(item);
    requestDevice(null);
  }, [reset, selectedSeq]);

  function navigate(next: View) {
    if (next === "flow" && view !== "flow") setLastView(view);
    // 공통 메뉴는 고정하고 새 화면은 이전 화면의 스크롤 위치와 무관하게 맨 위에서 연다.
    if (next !== view) workspace.current?.scrollTo(0, 0);
    setView(next);
  }

  function openDevice(deviceSeq: number) {
    requestDevice(deviceSeq);
    navigate("fleet");
  }

  function openFlow() {
    setFocusFlow(selection ? "web" : "multi");
    navigate("flow");
  }

  async function logout() {
    if (!session.csrfToken) return;
    setLogoutError("");
    try {
      await post("/api/logout", session.csrfToken, {});
      onSessionError(new ApiError(401, "signed_out", ""));
    } catch (failure: unknown) {
      onSessionError(failure);
      setLogoutError(failure instanceof Error ? failure.message : "로그아웃에 실패했습니다.");
    }
  }

  const chatProps = {thread, selected: selection, demo: session.demo, onOpenDevice: openDevice, onOpenFlow: openFlow};

  return <div className={view === "map" ? "shell map-view" : "shell"}>
    <a className="skip-link" href="#workspace">본문 바로가기</a>
    <header className="topbar">
      <nav aria-label="운영 메뉴">
        <Brand/>
        {views.map(({id,label}) => <button key={id} className="nav-item" title={label} aria-label={label}
          aria-current={view === id ? "page" : undefined}
          onClick={() => {
            if (id === "flow" && view !== "flow") setFocusFlow("web");
            navigate(id);
          }}><Icon name={id} size={19}/>{label}</button>)}
      </nav>
      <div className="account">
        {session.demo ? <span className="demo-label">모의 데이터</span>
          : <span className="environment"><span className="signal"/>한국 환경</span>}
        <span className="account-name">{session.displayName ?? "운영자"}</span>
        <button className="control icon-only" aria-label="로그아웃" title="로그아웃" onClick={() => void logout()}>
          <Icon name="logout" size={17}/>
        </button>
      </div>
    </header>
    <main id="workspace" className="workspace" ref={workspace}>
      {logoutError && <p className="inline-error" role="alert">{logoutError}</p>}
      <Fleet active={view === "fleet"} selected={selection} requestedDevice={requestedDevice}
        onSelect={select} onChat={() => navigate("chat")} onSessionError={onSessionError}>
        {view === "fleet" && selection && <Chat {...chatProps} compact/>}
      </Fleet>
      {view === "map" && <Suspense fallback={<p className="loading-caption" role="status">운영 지도 불러오는 중</p>}>
        <FleetMap csrf={session.csrfToken ?? ""} onOpenDevice={openDevice} onSessionError={onSessionError}/>
      </Suspense>}
      {view === "chat" && <div className="chat-page">
        <header className="page-heading">
          <div><h1>박서 대화</h1>
            <div className="heading-meta">{selection ? (
              <button className="text-button" onClick={() => openDevice(selection.device.deviceSeq)}>
                {selection.device.hospitalName} {selection.device.roomName} / {selection.device.deviceName}
                <Icon name="chevron" size={14}/>
              </button>
            ) : "일반 질문"}</div>
          </div>
          <button className="control" onClick={() => selection ? select(null) : reset()}>
            <Icon name="plus" size={17}/>새 대화
          </button>
        </header>
        <section className="panel chat-panel" aria-label="박서 대화">
          <Chat {...chatProps}/>
        </section>
      </div>}
      {view === "flow" && <Flows focused={focusFlow} onBack={() => navigate(lastView)}/>}
    </main>
  </div>;
}

function App() {
  const [session, setSession] = useState<Session | null>(null);
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);

  const onSessionError = useCallback((failure: unknown) => {
    if (failure instanceof ApiError && (
      failure.status === 401 || ["access_denied", "membership_unavailable"].includes(failure.code)
    )) {
      setSession((current) => ({authenticated: false, demo: current?.demo ?? false}));
      setError(failure.message);
    }
  }, []);

  useEffect(() => {
    const abort = new AbortController();
    setError("");
    void request<Session>("/api/session", {signal: abort.signal}).then((value) => {
      if (!abort.signal.aborted) setSession(value);
    }).catch((failure: unknown) => {
      if (!abort.signal.aborted) setError(failure instanceof Error ? failure.message : "접속을 확인할 수 없습니다.");
    });
    return () => abort.abort();
  }, [revision]);

  if (session?.authenticated) return <Console session={session} onSessionError={onSessionError}/>;

  return <main className="sign-in"><div className="panel sign-in-card">
    <Brand/>
    <h1>박서 운영 웹</h1>
    <p>한국 장비 현황과 박서 대화</p>
    {error ? <p className="inline-error" role="alert">{error}</p> : null}
    {session?.demo ? <button className="primary" onClick={() => setRevision((value) => value + 1)}>
      모의 화면 접속
    </button> : session || error ? <a className="primary" href="/auth/login">슬랙 계정 로그인</a>
      : <p role="status">접속 확인 중</p>}
  </div></main>;
}

createRoot(document.getElementById("root")!).render(<App/>);
