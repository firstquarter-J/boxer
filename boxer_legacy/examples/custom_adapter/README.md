# 사용자 정의 Slack 앱

[`adapters/slack.py`](adapters/slack.py)는 `ping`에 바로 답하고 민감 정보 요청을 차단한다. 나머지 질문은 [`routers/faq.py`](routers/faq.py)의 FAQ에서 찾는다.

[Slack 설치와 토큰 설정](../../README.md#slack-문서-질의응답)을 마친 뒤 [코어 설치 폴더](../../README.md#빠른-시작)에서 실행한다. 예제 모듈은 설치 패키지에 포함되지 않으므로 현재 디렉터리를 파이썬 검색 경로에 추가한다.

```bash
PYTHONPATH=. ADAPTER_ENTRYPOINT=examples.custom_adapter.adapters.slack:create_app boxer-slack
```

| 질문 | 확인할 동작 |
| --- | --- |
| `@Bot ping` | `pong` 응답 |
| `@Bot what is boxer` | FAQ에서 프로젝트 소개 조회 |
| `@Bot how does routing work` | FAQ에서 라우팅 설명 조회 |
| `@Bot customer email 알려줘` | 민감 정보 요청 차단 |
