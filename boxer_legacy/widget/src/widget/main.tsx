import React from "react";
import { createRoot } from "react-dom/client";

import { WidgetApp } from "./app";
// 두 화면의 기본 스타일 뒤에 이 화면의 컴포넌트 규칙을 적용한다.
import "../shared/styles.css";
import "./styles.css";

// 서비스가 호스팅한 iframe 문서 안에서만 widget React tree를 시작한다.
const rootElement = document.getElementById("root");
if (rootElement) {
  createRoot(rootElement).render(
    <React.StrictMode>
      <WidgetApp />
    </React.StrictMode>,
  );
}
