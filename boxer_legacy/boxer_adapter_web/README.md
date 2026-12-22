# Boxer Adapter Web

단일 워크스페이스용 FastAPI 서버다. 한국어와 영어로 FAQ 답변, 워크플로, 상담원 연결과 대화 이력을 제공한다. 서비스에서 위젯을 호스팅하고 이 서버에서 관리자 화면과 API, WebSocket을 제공한다.

## 코드 구조

- `app.py`에서 저장소와 서비스를 조립하고 `runtime.py`에서 서버를 실행한다. `settings.py`는 환경 설정과 관리자 정적 파일 경로를 읽는다.
- `admin/`은 관리자 인증, 초기 계정 생성, 관리자 API와 WebSocket을 담당한다.
- `conversations/`는 채팅 응답, 워크플로와 상담원 연결 정책을 담는다.
- `data/`는 SQLite 저장소와 지식 문서 동기화를 담당한다.
- `transport/`는 위젯 API와 WebSocket, 요청 보호, 메시지 스키마와 실시간 전달을 담당한다.

## 설치와 실행

[코어 설치 폴더](../README.md#빠른-시작)에서 `python -m pip install -e . -e ./boxer_adapter_web`으로 설치한다. 웹 테스트를 실행할 때는 `./boxer_adapter_web[test]`을 사용한다. 관리자 화면 빌드, 첫 계정 생성과 로컬 실행은 [Web Chat Alpha](../README.md#web-chat-alpha)를 따른다.

- 파이썬에서 앱을 조립하려면 `from boxer_adapter_web import create_web_app`을 사용한다.
- `boxer-web-bootstrap-admin`은 관리자 계정을 생성하거나 같은 이메일의 기존 계정을 갱신한다.
- `boxer-web`은 웹 서버를 실행한다. 관리자 화면은 `/admin/`, 상태 확인은 `/api/health`, 위젯 설정은 `/api/widget/config`에서 제공한다. 실시간 전송 경로는 `/ws/widget`과 `/ws/admin`이다.

## 문서 검색과 상담원 연결

- `BOXER_WEB_KNOWLEDGE_SOURCE`에 `markdown` 또는 `notion`을 지정한다. Markdown은 `BOXER_WEB_MARKDOWN_ROOT`, Notion은 `NOTION_TOKEN_PERSONAL`과 `BOXER_WEB_NOTION_PAGE_IDS`를 사용한다. 페이지 ID는 쉼표로 구분하며 기존 `NOTION_TEST_PAGE_ID`보다 새 설정이 우선한다.
- `BOXER_WEB_DATA_PATH`의 SQLite 파일에 문서와 대화 이력을 저장한다. 저장된 문서가 없을 때만 서버 시작 시 동기화를 시도한다. 이후에는 관리자 화면에서 동기화와 미리보기를 실행한다.
- 인사나 감사 표현은 고정 문구로 답한다. FAQ 검색 결과가 없거나 모델이 답변을 생성하지 못하면 `BOXER_WEB_HANDOFF_ON_MISSING_EVIDENCE`로 상담원 연결 여부를 정한다. `BOXER_WEB_HANDOFF_PROMPT_BEFORE_QUEUE=true`이면 대기열에 등록하기 전에 의사를 묻는다.
- `LLM_SYNTHESIS_ENABLED=false`이면 문서 검색은 유지하고 모델 호출을 생략한다. 이전 대화를 답변에 포함하려면 `LLM_SYNTHESIS_INCLUDE_THREAD_CONTEXT=true`를 사용한다. 검색에는 현재 질문만 쓴다.

## 워크플로

[`examples/web_config.sample.json`](../examples/web_config.sample.json)에 환영 문구, 시작 항목, 워크플로와 상담원 연결 설정이 있다. 로컬 HTTP 환경에서 샘플을 사용할 때는 다음 값을 `.env`에 설정한다.

```dotenv
BOXER_WEB_CONFIG_PATH=examples/web_config.sample.json
BOXER_WEB_WIDGET_ALLOWED_ORIGINS=http://127.0.0.1:4173
BOXER_WEB_ADMIN_COOKIE_SECURE=false
```

환경 변수와 JSON 양쪽에서 지정할 수 있는 항목은 환경 변수가 우선한다. JSON 값을 사용하려면 `.env`에서 같은 설정의 `키=` 항목도 제거한다.

## 서버 설정

`BOXER_WEB_SECRET_KEY`를 설정한 뒤 필요에 따라 `BOXER_WEB_HOST`와 `BOXER_WEB_PORT`를 변경한다. 다음은 HTTPS 서비스에서 위젯과 관리자 화면을 연결하는 예시다.

```dotenv
BOXER_WEB_ADMIN_COOKIE_SECURE=true
BOXER_WEB_WIDGET_ALLOWED_ORIGINS=https://www.example.com,https://app.example.com
BOXER_WEB_ADMIN_DIST_PATH=/opt/boxer-web/admin
BOXER_WEB_WS_RATE_LIMIT_PER_MINUTE=120
```

로그인 후 관리자 쓰기 요청에는 세션 쿠키와 `X-Boxer-Csrf-Token` 헤더가 필요하다. 기본 관리자 화면은 CSRF 쿠키를 읽어 헤더에 넣는다. 관리자 WebSocket은 `BOXER_WEB_ADMIN_ALLOWED_ORIGINS`를 설정하지 않으면 같은 호스트에서만 연결된다. 위젯의 CORS와 WebSocket은 `BOXER_WEB_WIDGET_ALLOWED_ORIGINS`를 함께 사용하므로 실제 위젯을 제공하는 출처만 지정한다.
