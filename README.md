# Boxer: Retrieval-Grounded Assistant Bot

Open-core framework for retrieval-grounded bots with domain-specific adapters.

Boxer는 오픈소스로 재사용 가능한 `Retrieval-Grounded Assistant (RGA)` LLM bot을 목표로 하는 프로젝트다.
질문을 받으면 승인된 데이터 소스(DB/S3/API/Notion)를 먼저 조회하고, 그 근거를 바탕으로 답변한다.

핵심 원칙:

- open core는 retrieval connector와 synthesis pipeline을 제공한다
- 추측보다 조회 결과
- LLM fallback보다 라우터 우선
- 서버가 실제 조회를 수행하고, LLM은 수집된 근거를 바탕으로만 문장화
- 근거가 없으면 아는 척하지 않고 `없음`, `확인 필요`로 답변
- 어떤 질문을 어떤 source로 라우팅할지는 각 adapter가 결정한다

## 이 저장소가 담고 있는 것

- `boxer/`: 채널 중립 RAG core
- `boxer_adapter_slack/`: Slack 문서 질의응답과 사용자 정의 앱용 이벤트 처리
- `boxer_adapter_web/`: 공개 FastAPI 기반 웹 adapter
- `widget/`: 공개 iframe SDK + 서비스 호스팅용 widget SPA + 분리된 admin 빌드

핵심 공개 설치 단위는 현재 4개다.

- `boxer`
- `boxer_adapter_slack`
- `boxer_adapter_web`
- `widget`

## Support Status

- `boxer`: 지금 설치해서 쓸 수 있는 open core
- `boxer_adapter_slack`: 지금 설치해서 쓸 수 있는 공개 Slack reference adapter
- `boxer_adapter_web`: 지금 설치해서 쓸 수 있는 공개 웹 adapter alpha
- `widget`: 지금 빌드해서 쓸 수 있는 공개 웹 widget alpha

## 공개 패키지와 소스 구조

| 패키지 | 기능별 소스 |
| --- | --- |
| `boxer/` | `answering.py`는 답변 엔진의 공개 진입점이다. `core/`는 설정과 모델 호출, `context/`는 대화 문맥, `retrieval/`은 지식 검색과 근거 합성, `observability/`는 요청 기록을 맡는다. |
| `boxer_adapter_slack/` | `apps/`에는 앱 선택, 샘플 앱과 문서 질의응답 앱이 있다. `events/`는 슬랙 이벤트, 스레드와 메시지 처리를 맡는다. |
| `boxer_adapter_web/` | `app.py`가 웹 서버를 조립한다. `admin/`은 관리자 인증과 API, `conversations/`는 대화와 상담원 연결, `data/`는 저장과 문서 동기화, `transport/`는 위젯 요청과 실시간 전송을 맡는다. |
| `widget/` | `src/sdk/`는 서비스에 설치하는 SDK, `src/widget/`은 고객용 채팅 화면, `src/admin/`은 관리자 화면이다. 공통 대화 타입과 스타일은 `src/shared/`에 있다. |

코어는 어떤 채널에서도 재사용할 수 있는 답변 엔진과 검색 기능을 제공한다. 어댑터는 이를 가져와 채널이나 조직에 필요한 질문 라우팅, 정책과 권한 검사를 적용한다.

`examples/`에는 어댑터 구현과 위젯 설치 예제가 있다. `tests/open_source/`의 `core/`, `slack/`, `web/`에서 각 영역의 테스트를 찾을 수 있다. 공개 패키지만 사용하는지 검사하는 스크립트는 `scripts/verify_open_core_boundary.sh`다.

## 환경 파일

- `.env.example`: open core / 공통 key만 기록
- `.env`: 실제 실행 값만 기록

실제 비밀값은 `.env`에만 두고 커밋하지 않는다.
필요하면 `BOXER_DOTENV_PATH`로 다른 env 파일을 지정하거나 `BOXER_SKIP_DOTENV=true`로 dotenv 로딩 자체를 끌 수 있다.
별도 설정이 없으면 retrieval synthesis 기본 응답 언어는 `질문 언어를 따라가고`, request log timezone 기본값은 `UTC`다.
S3 connector를 켜면 `AWS_REGION`은 명시적으로 넣어야 한다.
패키지 의존성 기준으로는 LLM은 기본 설치에 포함되고, DB/S3 connector만 optional extra로 분리돼 있다.
웹 adapter를 쓸 때는 아래 env를 추가로 사용한다.

- `BOXER_WEB_HOST`
- `BOXER_WEB_PORT`
- `BOXER_WEB_SECRET_KEY`
- `BOXER_WEB_DATA_PATH`
- `BOXER_WEB_KNOWLEDGE_SOURCE`
- `BOXER_WEB_MARKDOWN_ROOT`
- `BOXER_WEB_NOTION_PAGE_IDS`
- `BOXER_WEB_ADMIN_DIST_PATH`
- `BOXER_WEB_WIDGET_ALLOWED_ORIGINS`

Notion source를 쓸 때는 `BOXER_WEB_NOTION_PAGE_IDS`에 page ID를 쉼표로 나열한다.
기존 설치의 `NOTION_TEST_PAGE_ID`도 호환용 alias로 읽지만 새 설정 이름이 우선한다.

## 빠른 시작

### Slack 문서 질의응답

Slack에서 봇을 멘션하면 지정한 문서를 조회하고 답변과 출처를 스레드에 표시한다.
문서를 읽을 수 있는 채널은 Slack 채널 ID로 지정한다. 해당 채널의 구성원은 봇이 읽는 문서 내용을 답변으로 볼 수 있다.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e .
pip install -e ./boxer_adapter_slack
cp .env.example .env
```

Slack 앱에서 Socket Mode와 `app_mention` 이벤트를 활성화하고, `app_mentions:read`와 `chat:write` 권한으로 워크스페이스에 설치한다. 앱 토큰에는 `connections:write` 권한이 필요하다. 봇을 문서 답변용 채널에 초대하고 `.env`에 `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN`, `SLACK_SIGNING_SECRET`을 설정한다. [Slack의 Socket Mode 설정](https://docs.slack.dev/apis/events-api/using-socket-mode/)

저장소의 예제 문서로 시작하려면 아래 값을 `.env`에 추가한다. `C0123456789`는 실제 채널 ID로 교체한다. 여러 채널은 쉼표로 구분한다.

```dotenv
BOXER_SLACK_KNOWLEDGE_SOURCE=markdown
BOXER_SLACK_MARKDOWN_ROOT=examples/web_knowledge/markdown
BOXER_SLACK_ALLOWED_CHANNEL_IDS=C0123456789
```

노션을 쓰려면 `BOXER_SLACK_KNOWLEDGE_SOURCE=notion`과 `BOXER_SLACK_NOTION_PAGE_IDS`를 설정한다. 페이지 ID는 쉼표로 구분하고, 해당 페이지를 읽을 수 있는 노션 통합의 토큰을 `NOTION_TOKEN_PERSONAL`에 설정한다. 문서 소스와 허용 채널을 지정한 뒤 다음 명령으로 실행한다.

```bash
boxer-slack
```

예제 문서에서는 `@Bot How long does a refund review take?`로 환불 정책과 출처를 확인할 수 있다. 모델을 설정하지 않으면 질문의 단어와 일치하는 문서 발췌를 제공한다.

`LLM_SYNTHESIS_ENABLED=true`와 `LLM_PROVIDER`, 해당 제공자의 인증 또는 접속 설정을 지정하면 질문에 다른 표현이 쓰여도 검색어를 바꿔 한 번 더 찾을 수 있다. 모델이 고른 인용문을 원문과 대조한 뒤 해당 문서의 출처를 표시한다. 패키지를 wheel로 설치한 환경에서는 `BOXER_DOTENV_PATH`에 설정 파일의 절대 경로를 지정할 수 있다.

`ADAPTER_ENTRYPOINT`를 명시하면 해당 앱을 실행한다. 문서 설정과 엔트리포인트가 모두 비어 있으면 기본 샘플 앱이 `ping`에 답한다. `scripts/smoke_sample_adapter.sh`는 Slack에 연결하지 않고 샘플 앱의 조립을 확인한다.

### Web Chat Alpha

실제 서비스가 widget을 호스팅하고 Boxer Web이 API/WebSocket과 `/admin`을 제공하는 공개 웹 채널 alpha다.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e .
pip install -e ./boxer_adapter_web
pnpm --prefix widget install
pnpm --prefix widget build
cp .env.example .env
```

최소 환경 변수:

- `BOXER_WEB_SECRET_KEY`
- `LLM_PROVIDER`
- provider별 key (`ANTHROPIC_API_KEY`/`ANTHROPIC_AUTH_TOKEN` 또는 `OLLAMA_*`)

Markdown FAQ로 바로 시작할 때:

```bash
BOXER_WEB_KNOWLEDGE_SOURCE=markdown
BOXER_WEB_MARKDOWN_ROOT=examples/web_knowledge/markdown
```

첫 관리자 계정 생성:

```bash
boxer-web-bootstrap-admin --email admin@example.com --password admin1234 --name "Boxer Admin"
```

실행:

```bash
boxer-web
```

기본 경로:

- admin: `http://127.0.0.1:8000/admin/`
- health: `http://127.0.0.1:8000/api/health`

widget은 별도 터미널에서 `pnpm --prefix widget dev`로 띄운 뒤
`http://127.0.0.1:4173/?boxerWebUrl=http://127.0.0.1:8000`으로 확인한다.
실제 서비스의 iframe embed 예시는 [`examples/embed_widget.html`](examples/embed_widget.html)에 들어 있다.

## 내 Slack Adapter를 붙이는 방법

새 Slack 도메인을 붙일 때는 open core를 수정하기보다 Slack adapter를 추가하는 쪽을 권장한다.

1. `boxer_adapter_slack.apps.sample`를 시작점으로 삼는다
2. 질문 파싱, 정책 가드, retrieval 라우터를 도메인 모듈에 둔다
3. `ADAPTER_ENTRYPOINT=<your_module>:create_app` 으로 연결한다
4. 공통으로 재사용 가능한 코드는 `boxer/core`, `boxer/context`, `boxer/observability`, `boxer/retrieval`에만 올린다
5. 채널별 대화 문맥 수집은 각 adapter 패키지에서 처리한다

최소 adapter contract는 단순하다.

- `create_app() -> slack_bolt.App`
- 공통 Slack wrapper는 `boxer_adapter_slack.create_slack_app()`로 붙인다
- 엔트리포인트 선택은 `ADAPTER_ENTRYPOINT`가 담당한다

### Custom Adapter Example

실제 예제는 [`examples/custom_adapter/`](examples/custom_adapter/) 에 추가돼 있다.
예를 들면 이런 구조로 시작할 수 있다.

```text
examples/custom_adapter/
  adapters/
    slack.py
  routers/
    faq.py
```

`adapters/slack.py`:

```python
from slack_bolt import App

from boxer_adapter_slack import create_slack_app


def create_app() -> App:
    def _handle_mention(payload, reply, _client, _logger) -> None:
        question = payload["question"].strip()
        if question == "ping":
            reply("pong")
            return
        reply("custom adapter is running")

    return create_slack_app(_handle_mention)
```

핵심은 여기서 `DB/S3/API/Notion`을 직접 노출하지 않는다는 점이다.
먼저 adapter가 질문을 분기하고, 필요한 경우에만 자기 라우터가 open core helper를 호출하게 만드는 편이 안전하다.

그 다음 `.env`에는 아래처럼 연결하면 된다.

```bash
ADAPTER_ENTRYPOINT=my_project.adapters.slack:create_app
```

이 저장소에 포함된 예제를 바로 써보려면:

```bash
ADAPTER_ENTRYPOINT=examples.custom_adapter.adapters.slack:create_app boxer-slack
```

## 범용 기능 예시

open core에서 바로 쓸 수 있는 범용 기반은 이런 것들이다.

- request log 저장
- context builder / windowing
- read-only DB 실행 helper
- S3 client helper
- Notion page/block 로더
- retrieval evidence masking / serialization / synthesis
- Ollama / Claude provider 라우팅

이 위에 어떤 질문을 어떤 connector로 처리할지는 각 adapter가 정한다.

## Web Chat Alpha

`boxer_adapter_web`와 `widget`은 같이 동작하는 공개 웹 채널 alpha다.

- hosting: widget SDK/UI는 실제 서비스, admin UI/API는 Boxer Web
- transport: WebSocket
- persistence: SQLite
- knowledge source: Markdown 또는 Notion
- admin 기능: 로컬 계정 로그인, knowledge sync/status/preview, conversation log 조회, 상담 인계 claim/reply/close
- widget 기능: 서비스 호스팅 iframe, Boxer Web URL 주입, session restore, 대화 이력 복구, FAQ 기반 답변, workflow, 상담 인계, `EN/KO` 언어 선택, small talk 고정 응답

이번 alpha 범위는 FAQ 검색 + grounded answer + workflow + handoff + 상담사 reply + conversation log까지다.
multi-tenant는 아직 포함하지 않는다.

## Packaging And Install

공개 패키지 의존성 기준은 각 설치 단위의 `pyproject.toml`이다.

- 루트 `pyproject.toml`: `boxer`
- `boxer_adapter_slack/pyproject.toml`: `boxer-adapter-slack`
- `boxer_adapter_web/pyproject.toml`: `boxer-adapter-web`
- `widget/package.json`: `boxer-widget`

설치 예시:

- open core만 필요할 때:
  ```bash
  pip install -e .
  ```
- DB connector까지 필요할 때:
  ```bash
  pip install -e ".[db]"
  ```
- S3 connector까지 필요할 때:
  ```bash
  pip install -e ".[s3]"
  ```
- DB/S3 connector를 함께 쓸 때:
  ```bash
  pip install -e ".[all]"
  ```
- 공개 Slack reference adapter까지 필요할 때:
  ```bash
  pip install -e .
  pip install -e ./boxer_adapter_slack
  ```
- 공개 웹 adapter까지 필요할 때:
  ```bash
  pip install -e .
  pip install -e ./boxer_adapter_web
  ```
- 서비스에 widget SDK / SPA를 설치할 때:
  ```bash
  pnpm --prefix widget install
  pnpm --prefix widget build
  ```

패키징 기준:

- 기본 설치에는 LLM(`anthropic`)과 Notion connector가 포함된다
- DB connector는 `boxer[db]`에서 설치한다
- S3 connector는 `boxer[s3]`에서 설치한다
- Notion connector는 표준 라이브러리 기반이라 extra가 필요 없다

도메인 전용 adapter나 private package는 이 공개 패키지들 위에 별도로 얹는 구조를 권장한다.

빌드 경계:

- 루트 `pyproject.toml`은 `boxer`만 포함한다
- 공개 Slack adapter는 `boxer_adapter_slack/pyproject.toml`에서 따로 빌드한다
- 공개 웹 adapter는 `boxer_adapter_web/pyproject.toml`에서 따로 빌드한다
- 공개 widget은 `widget/package.json`에서 빌드하며 npm 배포물에는 `dist/sdk`, `dist/widget`만 포함한다
- `dist/admin`은 Boxer Web 배포물에만 포함한다

## 검증 스크립트

```bash
scripts/smoke_sample_adapter.sh
```

- sample adapter smoke test

```bash
scripts/verify_open_core_boundary.sh
```

- open core / domain-specific adapter 경계가 깨지지 않았는지 확인

```bash
./.venv/bin/python -m unittest discover -s tests/open_source
```

- 공개 패키지 기본 회귀 테스트

```bash
pnpm --prefix widget build
```

- 공개 widget 빌드 검증

전체 개발 의존성과 pytest를 설치한 체크아웃에서는 다음 명령으로 함수형 테스트까지 실행한다. 상태 파일 검증에 쓰는 임시 디렉터리는 현재 사용자만 접근할 수 있는 홈 디렉터리 아래에 만든다.

```bash
(
  test_tmp="$(mktemp -d "${HOME}/boxer-tests.XXXXXX")" || exit 1
  trap 'rm -rf -- "$test_tmp"' EXIT
  TMPDIR="$test_tmp" ./.venv/bin/python -m pytest -q --basetemp="$test_tmp/pytest" tests
)
```

## Contributing

새 adapter를 추가할 때는 아래 체크리스트를 권장한다.

- `boxer/core`, `boxer/context`, `boxer/observability`, `boxer/retrieval`에 도메인 고유 규칙을 넣지 않는다
- `boxer/observability`에도 도메인 고유 규칙을 넣지 않는다
- 질문 라우팅과 정책 가드는 adapter 쪽에 둔다
- 채널별 history/thread fetch는 adapter 쪽에 둔다
- connector 호출은 adapter가 명시적으로 선택한다
- DB 조회는 read-only만 유지한다
- 민감 정보가 필요한 질문은 adapter에서 명시적으로 차단하거나 마스킹한다
- 가능하면 sample adapter 또는 `examples/` 예제로 먼저 구조를 검증한다
- open core에 올릴 코드는 다른 도메인에서도 재사용 가능한지 먼저 확인한다

## License

Apache License 2.0을 따른다. 자세한 내용은 [`LICENSE`](LICENSE) 참고.

## 보안 / 운영 원칙

- DB 조회는 read-only만 허용
- 민감 조회는 adapter의 정책 가드에서 차단한다
- request log는 SQLite 기반으로 저장하고, 필요하면 S3 snapshot backup을 붙일 수 있다
- 비밀값은 `.env`에만 두고 예제 파일에는 key만 남긴다
