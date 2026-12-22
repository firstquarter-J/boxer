import { useState } from "react";
import { Icon } from "./icons";

type Step = [owner: string, title: string, detail: string, output: string, code?: string];
interface Scenario {
  id: string;
  label: string;
  question: string;
  context?: string;
  route: string;
  result: string;
  steps: Step[];
  model?: string;
}

const verify: Step = ["슬랙 어댑터", "사용 권한 확인", "한국 워크스페이스와 작성자의 박서 사용 권한을 확인한다.",
  "작성자, 대화 ID, 질문", "boxer_company_adapter_slack/dispatch/mentions.py"];
const author: Step = ["회사 API", "호출 권한 검증", "등록한 호출자와 국가, 조직, 채널, 사용자를 확인한다.",
  "허용된 요청 범위", "boxer_company_api/transport/policies.py"];
const choose: Step = ["에이전트", "조회 도구 선택", "모델이 승인된 이름을 고르고 서버가 대상과 기간을 결정한다.",
  "video_count, last_recorded_at", "boxer_company/assistant/agent/planner.py"];
const count: Step = ["운영 DB", "녹화 기록 집계", "같은 바코드와 날짜 조건의 건수와 마지막 시각을 한 번에 집계한다.",
  "녹화 1건, 마지막 09:40:31 KST", "boxer_company/integrations/box_db.py"];
const barcode = "81000000000";

const samples: Scenario[] = [
  {
    id: "web", label: "선택 장비 대화", question: "오늘 몇 건이고 마지막은 언제야?",
    context: "선택 장비 MB2-X00001, 한국 시각 기준일 2026-12-04",
    route: "장비별 녹화 집계", result: "녹화 1건, 마지막 10:20:31 KST",
    steps: [
      ["운영자", "장비 선택과 질문", "장비 ID를 선택한 대화에서 오늘 녹화를 묻는다.", "장비와 대화 ID, 질문"],
      ["회사 웹 서버", "권한과 대화 소유권 확인", "박서 사용 권한과 대화의 소유자를 확인한다.",
        "인증된 웹 호출자, 검증할 장비 ID", "boxer_company_adapter_web/app.py"],
      author,
      ["회사 API", "장비와 기간 확정", "장비가 조회 범위에 있는지 검증하고 한국 자정 기준을 UTC 범위로 바꾼다.",
        "장비 ID, 2026-12-03 15:00 ~ 2026-12-04 15:00 UTC", "boxer_company_api/assistant/turns.py"],
      ["운영 DB", "녹화 기록 집계", "장비별 건수와 마지막 시각을 계산한다.", "녹화 1건, 마지막 10:20:31 KST",
        "boxer_company/recordings/device_summary.py"],
      ["회사 웹 서버", "답변과 근거 표시", "답변, 조회 범위와 시각, 요청 번호를 함께 표시한다.", "답변과 근거 카드"],
    ],
  },
  {
    id: "detail", label: "장비 상세", question: "MB2-X00001 장비 정보 알려줘",
    route: "device_detail", result: "등록 버전과 장비 상태, 접속 점검 결과",
    steps: [verify, author, ["회사 API", "장비 상세 권한 확인", "장비 점검과 SSH 연결 개방 권한을 확인한다.",
      "장비 정보 조회 승인", "boxer_company_api/transport/policies.py"],
      ["장비 연동", "상태 보강", "DB, MDA, Redis 상태와 필요시 SSH 도달 여부를 확인한다.", "버전과 연결 상태"]],
  },
  {
    id: "single", label: "녹화 건수", question: barcode + "의 12월 3일 녹화 건수 알려줘",
    route: "natural_language_read", result: "녹화 1건",
    model: "video_count 선택 후 한 번 집계한다.",
    steps: [verify, author, ["에이전트", "녹화 건수 선택", "바코드와 날짜를 확인한다.", "video_count"], count],
  },
  {
    id: "multi", label: "복합 조회", question: barcode + " 12월 3일 영상 수와 마지막 시각은?",
    route: "natural_language_read", result: "녹화 1건, 마지막 09:40:31 KST",
    model: "같은 대상과 기간의 두 도구를 한 번의 집계로 처리한다.",
    steps: [verify, author, choose, count],
  },
  {
    id: "follow", label: "후속 질문", question: "그럼 오늘은?",
    context: "같은 슬랙 스레드에서 같은 작성자가 바코드와 기간을 먼저 질문함",
    route: "natural_language_read", result: "같은 바코드의 오늘 녹화 건수",
    model: "이전과 같은 도구를 선택하고 새 기간으로 다시 조회한다.",
    steps: [verify, author, ["에이전트", "같은 작성자의 대상 복원", "앞선 질문의 바코드를 확인한다.",
      "바코드와 새 조회 기간", "boxer_company/assistant/agent/context.py"], count],
  },
  {
    id: "clarify", label: "증상 구분", question: "영상이 안 떠",
    route: "추가 질문", result: "업로드 문제인지 앱 재생 문제인지 확인",
    steps: [verify, author, ["회사 API", "증상 확인", "증상 범위가 모호해 조회 대상과 절차를 먼저 확인한다.",
      "업로드 문제와 앱 재생 문제 중 선택"]],
  },
  {
    id: "incident", label: "제한 바코드", question: "제한 목록에 있는데 왜 여기서 녹화됐어?",
    context: "바코드, 녹화일과 장비 확인이 끝난 한국 슬랙 합성 사례",
    route: "operations", result: "스캔 당시 미등록 판정 확인, 동기화 지연 원인 미확정",
    model: "스캔 판정과 등록 시각을 먼저 대조하고 동기화 로그를 확인한다.",
    steps: [verify, author, ["에이전트", "사건 대상 확인", "같은 장비, 바코드와 녹화 시점을 특정한다.",
      "스캔 판정과 등록 이력", "boxer_company/assistant/agent/investigation.py"],
      ["운영 DB / S3", "등록과 동기화 대조", "서버 등록 시각과 실제 장비의 문서화된 로그 판정을 대조한다.",
      "확인된 녹화 허용 근거와 미확정 원인"]],
  },
  {
    id: "update", label: "장비 업데이트", question: "MB2-X00001 장비 업데이트해 줘",
    context: "작업 실행 권한이 없는 한국 슬랙 테스트 호출자",
    route: "operations", result: "403 작업 권한 거절",
    steps: [verify, author, ["회사 API", "작업 권한 거절", "장비 변경에는 별도 호출자 권한이 필요하다.",
      "403 caller_not_allowed", "boxer_company_api/transport/policies.py"]],
  },
];

const modes = [
  ["flow", "처리 경로"], ["sequence", "호출 순서"], ["data", "데이터 흐름"], ["loop", "에이전트 반복"],
] as const;

export function Flows({focused, onBack}: {focused: string; onBack: () => void}) {
  const [sampleId, setSampleId] = useState(focused);
  const [mode, setMode] = useState<(typeof modes)[number][0]>("flow");
  const [stepIndex, setStepIndex] = useState(0);
  const sample = samples.find((entry) => entry.id === sampleId) ?? samples[0];
  const step = sample.steps[stepIndex];
  const previous = sample.steps[stepIndex - 1];
  return <div className="flows">
    <header className="page-heading">
      <div><h1>질문 처리 구조</h1><div className="heading-meta">한국 운영 경로의 합성 예시</div></div>
      <button className="control" onClick={onBack}><Icon name="back" size={16}/>이전 화면</button>
    </header>
    <div className="flow-layout">
      <nav className="panel scenarios" aria-label="질문 사례">
        <span className="scenario-group">운영 웹</span>
        <button className="scenario" aria-current={sample.id === "web" ? "true" : undefined}
          onClick={() => {setSampleId("web"); setStepIndex(0);}}>선택 장비 대화</button>
        <span className="scenario-group">한국 슬랙</span>
        {samples.slice(1).map((entry) => <button key={entry.id} className="scenario"
          aria-current={sample.id === entry.id ? "true" : undefined}
          onClick={() => {setSampleId(entry.id); setStepIndex(0);}}>
          {entry.label}
        </button>)}
      </nav>
      <section className="panel flow-panel">
        <header className="flow-summary">
          <div className="tag">{sample.id === "web" ? "웹 구현 경로" : "슬랙 합성 예시"}</div>
          <h2>{sample.label}</h2>
          <blockquote>{sample.question}</blockquote>
          {sample.context && <p className="muted">{sample.context}</p>}
          <div className="flow-result"><Icon name="file" size={15}/>{sample.result}</div>
        </header>
        <nav className="tabs" aria-label="구조 보기">
          {modes.map(([key,label]) => <button key={key} aria-pressed={mode === key}
            onClick={() => setMode(key)}>{label}</button>)}
        </nav>
        <div className="flow-content">
          {mode === "flow" && <div className="diagram-detail">
            <ol className="diagram">
              {sample.steps.map(([owner,title],index) => <li key={index}>
                <button aria-pressed={stepIndex === index} onClick={() => setStepIndex(index)}>
                  <span className="step-indicator">{index + 1}</span>
                  <span><small>{owner}</small>{title}</span>
                  <Icon name="chevron" size={16}/>
                </button>
              </li>)}
            </ol>
            <section className="step-detail">
              <small>{step[0]}</small><h3>{step[1]}</h3><p>{step[2]}</p>
              <dl><div><dt>입력</dt><dd>{previous?.[3] ?? sample.question}</dd></div>
                <div><dt>출력</dt><dd>{step[3]}</dd></div>
                {step[4] && <div><dt>코드 위치</dt><dd><code>{step[4]}</code></dd></div>}
              </dl>
            </section>
          </div>}
          {mode === "sequence" && <ol className="sequence">
            {sample.steps.map(([owner,title,detail],index) => <li key={index}>
              <span className="step-indicator">{index + 1}</span>
              <div><strong>{owner}</strong><span>{title}</span><p>{detail}</p></div>
            </li>)}
          </ol>}
          {mode === "data" && <div className="data-flow">
            <div><h3>입력</h3><p>{sample.question}</p>{sample.context && <p>{sample.context}</p>}</div>
            <div><h3>처리 경로</h3><code>{sample.route}</code></div>
            <div><h3>단계별 출력</h3><ol>{sample.steps.map(([owner,,,output],index) => <li
              key={index}><strong>{owner}</strong><span>{output}</span></li>)}</ol></div>
            <div><h3>응답</h3><p>{sample.result}</p></div>
          </div>}
          {mode === "loop" && <div className="loop">
            <div className="hero-icon"><Icon name={sample.model ? "flow" : "check"} size={22}/></div>
            <h3>{sample.model ? "모델 선택과 서버 검증" : "예시의 에이전트 호출 0회"}</h3>
            <p>{sample.model ?? "이 예시의 판단과 응답은 서버 규칙 및 권한 검사에서 처리한다."}</p>
            {sample.model && <ol><li>허용된 조회 도구 선택</li><li>서버 권한과 인자 검증</li>
              <li>확인된 근거에 따라 추가 조회 또는 응답</li></ol>}
          </div>}
        </div>
        {sample.id !== "web" && <footer className="flow-reference">코드 기준　한국 슬랙 b0d4ae2 / 회사 API 244757a</footer>}
      </section>
    </div>
  </div>;
}
