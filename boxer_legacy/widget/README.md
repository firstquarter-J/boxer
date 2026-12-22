# Boxer Widget

서비스에서 iframe SDK와 채팅 화면을 호스팅한다. 서버 연결과 관리자 화면 빌드 순서는 [Web Chat Alpha](../README.md#web-chat-alpha)를 참고한다.

## 설치와 빌드

[코어 설치 폴더](../README.md#빠른-시작)에서 실행한다.

```bash
pnpm --prefix widget install --frozen-lockfile
pnpm --prefix widget build
```

npm 패키지에는 `dist/sdk`와 `dist/widget`만 포함한다. `dist/admin`은 Boxer Web이 `/admin/`에서 제공하는 관리자 화면으로 서버에 별도로 배포한다.

로컬 미리보기는 별도 터미널에서 실행한다.

```bash
pnpm --prefix widget dev
```

`http://127.0.0.1:4173/?boxerWebUrl=http://127.0.0.1:8000`으로 접속하면 로컬 Boxer Web과 연결된다.

## 공개 SDK

서비스는 `dist/widget`을 `/boxer-widget/` 같은 정적 경로로 복사한 뒤 SDK를 실행한다.

```ts
import { boot } from "boxer-widget";

const controller = boot({
  widgetUrl: "/boxer-widget/",
  boxerWebUrl: "https://boxer-web.example.com",
});

controller.identify({ id: "user-1", email: "user@example.com" });
controller.setContext({ language: "ko", tags: ["faq"], metadata: { locale: "ko-KR" } });
controller.open();
```

`boot`가 반환하는 컨트롤러에서 `open`, `close`, `identify`, `setContext`, `destroy`를 사용할 수 있다.

## 실행 환경

- `boxerWebUrl`에 지정한 서버의 `/api/widget/config`와 `/ws/widget`에 연결한다. 서버의 `BOXER_WEB_WIDGET_ALLOWED_ORIGINS`에는 위젯을 제공하는 출처를 설정한다.
- 위젯은 브라우저의 `localStorage`에 세션 ID와 언어를 저장한다. 저장된 언어가 없으면 브라우저 설정을 기준으로 영어와 한국어 중 하나를 선택한다.
- 위젯 설정을 가져오는 HTTP 요청에는 관리자 쿠키를 보내지 않는다.
- SDK는 위젯의 출처를 확인해 iframe과 `postMessage`로 통신한다.
