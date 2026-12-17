import { useCallback, useEffect, useRef, useState, type FormEvent } from "react";
import { ApiError, formatTime, post, recordingCountLabel, type DeviceSelection, type Evidence, type Turn } from "./api";
import { Icon } from "./icons";

interface Exchange {
  question: string;
  answer?: Turn;
  error?: string;
  requestId?: string;
}

export function useConversation(csrfToken: string, onSessionError: (error: unknown) => void) {
  const abort = useRef<AbortController | null>(null);
  const id = useRef<string | undefined>(undefined);
  const [exchanges, setExchanges] = useState<Exchange[]>([]);
  const [input, setInput] = useState("");
  const [pending, setPending] = useState(false);

  const reset = useCallback(() => {
    abort.current?.abort();
    abort.current = null;
    id.current = undefined;
    setExchanges([]);
    setInput("");
    setPending(false);
  }, []);

  useEffect(() => () => abort.current?.abort(), []);

  async function send(question: string, selected: DeviceSelection | null) {
    const text = question.trim();
    if (!text || abort.current || !csrfToken) return;

    const controller = new AbortController();
    abort.current = controller;
    setExchanges((list) => [...list, {question: text}]);
    setPending(true);
    setInput("");

    function finish(result: Partial<Exchange>) {
      if (controller.signal.aborted) return;
      setExchanges((list) => list.map((entry, index) => (
        index === list.length - 1 ? {...entry, ...result} : entry
      )));
    }

    try {
      if (!id.current) {
        const scope = selected
          ? {deviceSeq: selected.device.deviceSeq, snapshotId: selected.snapshotId}
          : {};
        const conversation = await post<{conversationId: string}>(
          "/api/conversations", csrfToken, scope, controller.signal,
        );
        if (controller.signal.aborted) return;
        id.current = conversation.conversationId;
      }
      const answer = await post<Turn>(
        "/api/conversations/" + encodeURIComponent(id.current) + "/turns",
        csrfToken, {question: text}, controller.signal,
      );
      finish({answer});
    } catch (failure: unknown) {
      if (controller.signal.aborted) return;
      if (!(failure instanceof ApiError)
        || [404, 410, 502, 503, 504].includes(failure.status)
        || ["conversation_expired", "snapshot_expired"].includes(failure.code)) {
        id.current = undefined;
      }
      onSessionError(failure);
      finish({
        error: failure instanceof Error ? failure.message : "답변을 받을 수 없습니다.",
        requestId: failure instanceof ApiError ? failure.requestId : undefined,
      });
    } finally {
      if (abort.current === controller) {
        abort.current = null;
        setPending(false);
      }
    }
  }

  return {exchanges, input, setInput, pending, reset, send};
}

const selectedExamples = ["오늘 몇 건이고 마지막은 언제야?", "그럼 어제는?"];
const defaultExample = "81000000000 2026-12-03 영상 수와 마지막 시각은?";

function formatBody(body: string) {
  // 모델 응답을 순수 텍스트로 표시하고 자주 쓰이는 마크다운 표시만 걷어낸다.
  return body.replaceAll("**", "").replace(/(^|\s)#{1,6}\s+/g, "$1").replace(/`([^`\n]+)`/g, "$1");
}

function EvidenceCard({evidence, onOpenDevice}: {
  evidence: Evidence;
  onOpenDevice: (deviceSeq: number) => void;
}) {
  return <div className="evidence-card">
    {evidence.deviceSeq && evidence.deviceName
      ? <button className="text-button" onClick={() => onOpenDevice(evidence.deviceSeq!)}>
        {evidence.deviceName} 장비 현황 <Icon name="chevron" size={14}/>
      </button>
      : evidence.deviceName && <strong>{evidence.deviceName}</strong>}
    <dl>
      <div><dt>원천</dt><dd>{evidence.source === "recordings" ? "서버 녹화 기록" : "조회 결과"}</dd></div>
      <div><dt>조회 기간</dt><dd>{!evidence.startDate && !evidence.endDate ? "전체 기간" :
        evidence.startDate === evidence.endDate ? evidence.startDate :
          [evidence.startDate, evidence.endDate].filter(Boolean).join(" ~ ")}</dd></div>
      <div><dt>녹화 건수</dt><dd>{recordingCountLabel(evidence.count)}</dd></div>
      <div><dt>마지막 녹화</dt><dd>{evidence.count === 0 ? "없음" : formatTime(evidence.lastRecordedAt)}</dd></div>
      <div><dt>조회 시각</dt><dd>{formatTime(evidence.queriedAt)} KST</dd></div>
    </dl>
  </div>;
}

export function Chat({selected, thread, demo, onOpenDevice, onOpenFlow, compact = false}: {
  selected: DeviceSelection | null;
  thread: ReturnType<typeof useConversation>;
  demo: boolean;
  onOpenDevice: (deviceSeq: number) => void;
  onOpenFlow: () => void;
  compact?: boolean;
}) {
  const {exchanges, input, setInput, pending, send} = thread;
  const log = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (log.current) log.current.scrollTop = log.current.scrollHeight;
  }, [exchanges, pending]);

  function submit(event: FormEvent) {
    event.preventDefault();
    void send(input, selected);
  }

  const examples = selected ? selectedExamples : demo ? [defaultExample] : [];
  return <div className={"chat " + (compact ? "compact" : "expanded")}>
    <div className="chat-log" role="log" ref={log} aria-label="박서 대화 내용">
      {!exchanges.length && !compact && <div className="chat-welcome">
        <div className="hero-icon"><Icon name="chat" size={23}/></div>
        <h2>{selected ? selected.device.deviceName + " 대화" : "박서에 질문하기"}</h2>
        <p>{selected ? "선택한 장비의 녹화 건수와 마지막 녹화 시각을 물어보세요."
          : "녹화 건수와 마지막 시각을 조회할 바코드를 질문에 포함해 주세요."}</p>
      </div>}
      {exchanges.map((entry, index) => <div className="exchange" key={index}>
        <p className="chat-user">{entry.question}</p>
        {entry.answer || entry.error ? <div className="chat-answer">
          <div className="answer-by"><Icon name="cube" size={16}/>박서</div>
          {entry.error ? <p className="inline-error" role="alert">{entry.error}</p> :
            entry.answer?.messages?.length
              ? entry.answer.messages.map((message, n) => <p key={n} className="plain-text">{formatBody(message.body)}</p>)
              : <p>표시할 답변이 없습니다.</p>}
          {entry.answer?.evidence?.length ? <details className="evidence">
            <summary><Icon name="file" size={15}/>조회 근거 <span>{entry.answer.evidence.length}건</span></summary>
            {entry.answer.evidence.map((evidence, n) => <EvidenceCard key={n}
              evidence={evidence} onOpenDevice={onOpenDevice}/>)}
          </details> : null}
          {(entry.answer?.requestId || entry.requestId) &&
            <div className="request-id">요청 번호 <code>{entry.answer?.requestId ?? entry.requestId}</code></div>}
          {entry.answer && entry.answer.outcome === "answered" && <button className="text-button answer-flow"
            onClick={onOpenFlow}>질문 처리 예시 <Icon name="chevron" size={14}/></button>}
        </div> : <p className="chat-answer chat-progress" role="status"><span className="signal"/>답변 확인 중</p>}
      </div>)}
    </div>
    {!!examples.length && <div className="question-ideas">
      {examples.filter((_, index) => !index || exchanges.some((entry) => entry.answer?.outcome === "answered"))
        .map((question) => <button className="question-chip" key={question} disabled={pending}
          onClick={() => void send(question, selected)}>{question}</button>)}
    </div>}
    <form onSubmit={submit} className="compose">
      <input aria-label="박서 질문" placeholder={selected ? "선택한 장비에 질문 입력" : "질문 입력"}
        value={input} onChange={(event) => setInput(event.target.value)} maxLength={800}/>
      <button className="send" aria-label="질문 전송" disabled={pending || !input.trim()}>
        <Icon name="send" size={20}/>
      </button>
    </form>
  </div>;
}
