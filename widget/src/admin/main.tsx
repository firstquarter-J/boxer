import React from "react";
import { createRoot } from "react-dom/client";

import { AdminApp } from "./app";
// 두 화면의 기본 스타일 뒤에 이 화면의 컴포넌트 규칙을 적용한다.
import "../shared/styles.css";
import "./styles.css";

// admin build output은 Boxer Web이 같은 origin에서 제공하므로 별도 entry로 시작한다.
const rootElement = document.getElementById("root");
if (rootElement) {
  createRoot(rootElement).render(
    <React.StrictMode>
      <AdminApp />
    </React.StrictMode>,
  );
}
