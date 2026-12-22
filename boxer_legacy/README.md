# Boxer

Boxer는 지정한 문서에서 근거를 찾아 Slack이나 웹 채팅으로 답하는 봇 프레임워크다. 코어는 문서 검색과 모델 호출을 제공하고, 어댑터는 질문을 분류하고 접근 권한을 확인한 뒤 조회할 자료를 선택한다.

| 공개 패키지 | 역할 |
| --- | --- |
| [`boxer/`](boxer/) | `answering.py`의 답변 엔진, `core/`의 설정과 모델 호출, `context/`의 대화 문맥 처리, `retrieval/`의 문서 검색과 데이터 연결, `observability/`의 요청 기록 |
| [`boxer_adapter_slack/`](boxer_adapter_slack/) | `apps/`의 문서 질의응답과 샘플 앱, `events/`의 멘션, 스레드와 답변 처리 |
| [`boxer_adapter_web/`](boxer_adapter_web/) | FastAPI 기반 웹 채팅, 상담원 연결, 관리자 API, SQLite 저장소와 문서 동기화 |
| [`widget/`](widget/) | 서비스에 설치하는 iframe SDK와 채팅 화면, 웹 서버에 별도로 배포하는 관리자 화면 |

## 문서 검색과 대화 문맥

기본 검색은 Markdown 디렉터리나 지정한 Notion 페이지의 제목과 본문을 대상으로 한다. 한글, 영문과 숫자를 단어로 나눠 검색어가 얼마나 많이 일치하는지 계산하고, 구문과 제목이 일치하면 점수를 더한다. 별도 벡터 데이터베이스는 필요 없다.

| 구분 | Slack 문서 질의응답 | 웹 채팅 |
| --- | --- | --- |
| 검색 | 현재 멘션으로 상위 3개 문서에서 발췌 | 동기화된 SQLite 문서에서 전문 검색과 부분 일치로 후보를 찾고 상위 5개 선택 |
| 모델 사용 | 직접 검색 결과가 없거나 모델이 답할 근거가 없다고 판단하면 검색어를 한 번 바꿔 재검색. 모델이 고른 인용문을 원문과 대조해 출처와 함께 표시 | 검색한 FAQ를 근거로 답변 생성. 이전 대화는 `LLM_SYNTHESIS_INCLUDE_THREAD_CONTEXT=true`일 때만 답변 생성에 포함 |
| 모델 미설정 | 질문과 직접 일치하는 발췌와 출처 제공 | FAQ 답변을 생성할 수 없음을 안내하고 설정에 따라 상담원 연결 |
| 근거 없음 | 근거를 찾지 못했음을 안내 | 안내 후 설정에 따라 상담원 연결 |

Slack 문서 앱은 같은 스레드에 답변을 보내며, 검색할 때 이전 메시지를 자동으로 읽지 않는다. 다른 검색 방식을 쓰려면 [`KnowledgeSource`](boxer/retrieval/knowledge.py)의 `load_documents()`와 `search()`를 구현해 어댑터에서 연결한다.

## 빠른 시작

Python 3.11 이상을 사용한다. 아래 명령은 이 문서와 `pyproject.toml`이 있는 폴더에서 실행한다. 기존 가상 환경이 있으면 활성화한 뒤 설치 단계부터 진행한다.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
```

처음 설정할 때는 `.env.example`을 복사해 `.env`를 만든다. 이 저장소에서는 `.env`와 `data/`를 저장소 루트에 두고, 공개 패키지만 별도로 받아 실행할 때는 이 문서가 있는 폴더에 둔다. 비밀값은 커밋하지 않는다. 다른 설정 파일은 `BOXER_DOTENV_PATH`로 지정하며, `BOXER_SKIP_DOTENV=true`를 설정하면 파일을 읽지 않는다.

모델을 사용하려면 `.env`에 `LLM_SYNTHESIS_ENABLED=true`를 설정하고 아래에서 하나를 선택한다.

| 제공자 | 설정 |
| --- | --- |
| Claude | `LLM_PROVIDER=claude`, `ANTHROPIC_MODEL`, `ANTHROPIC_API_KEY` 또는 `ANTHROPIC_AUTH_TOKEN` |
| Ollama | `LLM_PROVIDER=ollama`, `OLLAMA_BASE_URL`, `OLLAMA_MODEL` |

Notion을 사용할 때는 지정한 페이지를 읽을 수 있는 통합의 토큰을 `NOTION_TOKEN_PERSONAL`에 넣는다. 채널별 페이지 ID는 쉼표로 구분한다. Notion 페이지 내용은 같은 토큰과 페이지 ID에 대해 5분간 캐시한다.

### Slack 문서 질의응답

```bash
python -m pip install -e ./boxer_adapter_slack
```

1. [Slack 앱의 Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/)와 `app_mention` 이벤트를 켠다. 앱 토큰에 `connections:write`, 봇에 `app_mentions:read`와 `chat:write` 권한을 부여한다.
2. 앱을 워크스페이스에 설치하고 봇을 허용할 채널에 초대한다. 해당 채널의 구성원은 답변으로 문서 내용을 볼 수 있다.
3. `.env`에 `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN`, `SLACK_SIGNING_SECRET`과 아래 값을 설정한다. 채널 ID는 실제 값으로 바꾸고 여러 채널은 쉼표로 구분한다.

```dotenv
BOXER_SLACK_KNOWLEDGE_SOURCE=markdown
BOXER_SLACK_MARKDOWN_ROOT=examples/web_knowledge/markdown
BOXER_SLACK_ALLOWED_CHANNEL_IDS=C0123456789
```

Notion을 쓰려면 `BOXER_SLACK_KNOWLEDGE_SOURCE=notion`과 `BOXER_SLACK_NOTION_PAGE_IDS`를 설정한다.

```bash
boxer-slack
```

예제 문서에서는 `@Bot How long does a refund review take?`로 [환불 검토 기간](examples/web_knowledge/markdown/refund-policy.md)과 출처를 확인할 수 있다. 문서 설정과 `ADAPTER_ENTRYPOINT`가 모두 비어 있으면 샘플 앱이 `ping`에 답한다.

### Web Chat Alpha

단일 워크스페이스에서 FAQ, 워크플로, 상담원 연결과 대화 이력을 지원한다. 웹 서버에서 API, WebSocket과 관리자 화면을 제공하고 위젯은 설치한 서비스에서 호스팅한다.

Node.js 22와 pnpm을 사용하는 예시다.

```bash
python -m pip install -e ./boxer_adapter_web
pnpm --prefix widget install --frozen-lockfile
pnpm --prefix widget build
```

`.env`에 `BOXER_WEB_SECRET_KEY`와 위의 모델 설정을 넣는다. 로컬 위젯으로 예제 FAQ를 확인하려면 아래 값을 설정한다.

```dotenv
BOXER_WEB_KNOWLEDGE_SOURCE=markdown
BOXER_WEB_MARKDOWN_ROOT=examples/web_knowledge/markdown
BOXER_WEB_WIDGET_ALLOWED_ORIGINS=http://127.0.0.1:4173
```

Notion은 `BOXER_WEB_KNOWLEDGE_SOURCE=notion`과 `BOXER_WEB_NOTION_PAGE_IDS`로 설정한다. 서버는 시작할 때 저장된 문서가 없으면 동기화를 시도한다. 문서나 소스를 변경한 뒤에는 관리자 화면에서 다시 동기화한다.

첫 관리자 계정을 만들 때 예시 이메일과 비밀번호를 바꾼다. 이미 계정이 있으면 서버만 실행한다.

```bash
boxer-web-bootstrap-admin --email admin@example.com --password 'change-this-password' --name "Boxer Admin"
boxer-web
```

[서버 상태](http://127.0.0.1:8000/api/health)와 [관리자 화면](http://127.0.0.1:8000/admin/)을 확인한다. 별도 터미널에서 `pnpm --prefix widget dev`를 실행한 뒤 [로컬 위젯](http://127.0.0.1:4173/?boxerWebUrl=http://127.0.0.1:8000)을 연다.

자세한 설정은 [웹 서버와 워크플로](boxer_adapter_web/README.md), [위젯 SDK](widget/README.md), [서비스에 위젯을 넣는 HTML 예제](examples/embed_widget.html)를 참고한다.

## 어댑터 개발

### 답변 엔진과 구조화 출력

[`AnswerEngine`](boxer/answering.py)은 어댑터가 조회한 `evidence`와 현재 질문을 입력받는다. 이전 대화가 필요한 경우에만 허용된 메시지를 오래된 순서대로 `context_entries`에 넣는다. 엔진은 `THREAD_CONTEXT_MAX_CHARS` 안에 들어오는 최신 메시지를 유지한다.

```python
from boxer import AnswerRequest, create_answer_engine_from_settings

engine = create_answer_engine_from_settings()
result = engine.answer(AnswerRequest(
    question="환불 검토는 얼마나 걸려?",
    evidence={"policy": "환불 요청은 영업일 기준 3일 이내에 검토합니다."},
    context_entries=({"kind": "message", "source": "widget", "text": "환불 문의입니다."},),
    output_schema={
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"],
        "additionalProperties": False,
    },
))
print(result.text if result.used_llm else result.failure_reason)
```

`output_schema`를 생략하면 일반 텍스트로 답한다. 지정하면 프롬프트에 JSON 스키마를 넣고, [지원 목록에 있는 Claude 모델](boxer/core/llm.py)에는 API의 출력 형식도 지정한다. Ollama와 그 밖의 Claude 모델은 프롬프트로 형식을 요청한다. `AnswerResult.text`는 문자열이므로 호출자가 JSON을 파싱하고 필드와 값이 허용 범위에 있는지 검증한다.

### 사용자 정의 Slack 앱

[`create_slack_app`](boxer_adapter_slack/README.md)으로 멘션 처리 함수를 등록한 뒤 `ADAPTER_ENTRYPOINT=모듈:함수`로 앱을 지정한다. 이 설정은 문서 앱보다 우선한다. Slack 토큰 설정을 마친 뒤 이 문서가 있는 폴더에서 [FAQ 라우터 예제](examples/custom_adapter/)를 실행할 수 있다.

```bash
PYTHONPATH=. ADAPTER_ENTRYPOINT=examples.custom_adapter.adapters.slack:create_app boxer-slack
```

### 데이터 연결과 권한

- 기본 설치에 모델 호출과 Notion 연결이 포함된다. MySQL은 `python -m pip install -e ".[db]"`, S3는 `python -m pip install -e ".[s3]"`, 둘 다 필요하면 `python -m pip install -e ".[all]"`을 사용한다. S3에는 `AWS_REGION`을 지정한다.
- 질문 분류, 권한 확인, 대화 수집과 데이터 소스 선택은 어댑터에서 처리한다. DB는 읽기 전용으로 조회하고 민감 정보는 전달 전에 차단하거나 가린다.
- 요청 기록은 SQLite에 저장하고 필요하면 S3에 백업할 수 있다. 요청 기록의 기본 시간대는 UTC다.

## 공개 패키지 검증

코어와 Slack 어댑터를 설치한 가상 환경에서 실행한다. 첫 명령은 웹 어댑터와 테스트 의존성을 설치한다. 샘플 앱 검사는 Slack에 연결하지 않는다.

```bash
python -m pip install -e "./boxer_adapter_web[test]"
python -m unittest discover -s tests/open_source -q
PYTHON_BIN="$(command -v python)" scripts/smoke_sample_adapter.sh
PYTHON_BIN=python scripts/verify_open_core_boundary.sh
```

위젯은 [Web Chat Alpha](#web-chat-alpha)의 설치와 빌드 명령으로 검증한다.

## 라이선스

[Apache License 2.0](LICENSE)
