import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from boxer import AnswerResult
from boxer_adapter_web import create_web_app
from boxer_adapter_web.admin.auth import hash_password

ADMIN = {"email": "admin@example.com", "password": "admin1234"}
WIDGET_ORIGIN = "https://allowed.example"


class BoxerWebAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "refund-policy.md").write_text(
            "# Refund policy\n\nRefund requests are reviewed within 3 business days.\n",
            encoding="utf-8",
        )
        # 로컬 웹 설정과 분리해 각 테스트가 같은 문서 하나로 시작한다.
        self.enterContext(patch.dict(os.environ, {
            "BOXER_SKIP_DOTENV": "true",
            "BOXER_WEB_DATA_PATH": str(root / "web_chat.db"),
            "BOXER_WEB_MARKDOWN_ROOT": str(root),
            "BOXER_WEB_KNOWLEDGE_SOURCE": "markdown",
            "BOXER_WEB_SECRET_KEY": "test-secret",
            "BOXER_WEB_WIDGET_ALLOWED_ORIGINS": WIDGET_ORIGIN,
        }, clear=True))
        # 앱 생성 시 답변 엔진이 결정되므로 생성 전에 외부 모델 호출을 차단한다.
        self.engine = self.enterContext(
            patch("boxer_adapter_web.conversations.service.create_answer_engine_from_settings")
        ).return_value
        self.client = self.enterContext(TestClient(create_web_app()))

    def _login(self) -> dict[str, str]:
        self.client.app.state.web_store.upsert_admin_user(
            email=ADMIN["email"], name="Admin", password_hash=hash_password(ADMIN["password"]),
        )
        response = self.client.post("/api/admin/auth/login", json=ADMIN)
        self.assertEqual(response.status_code, 200)
        login = response.json()
        self.assertEqual(login["adminUser"]["email"], ADMIN["email"])
        self.assertTrue(login["csrfToken"])
        self.assertEqual(login["csrfToken"], self.client.cookies["boxer_web_admin_csrf"])
        return {"X-Boxer-Csrf-Token": login["csrfToken"]}

    def _receive(self, socket, event_type):
        event = socket.receive_json()
        self.assertEqual(event["type"], event_type)
        return event["payload"]

    def _start_widget(self):
        socket = self.enterContext(self.client.websocket_connect("/ws/widget", headers={"origin": WIDGET_ORIGIN}))
        socket.send_json({"type": "session.init", "payload": {"identity": {"id": "customer-01", "name": "Avery"}}})
        return socket, self._receive(socket, "session.ready")["sessionId"]

    def test_admin_login_and_knowledge_preview(self) -> None:
        headers = self._login()
        status = self.client.get("/api/admin/knowledge/status").json()
        self.assertEqual(status["activeSource"], "markdown")
        self.assertEqual(status["documentCount"], 1)
        self.assertEqual(status["lastSync"]["status"], "success")

        documents = "/api/admin/knowledge/documents"
        summary, = self.client.get(documents).json()["documents"]
        self.assertEqual(summary["title"], "Refund policy")
        detail = self.client.get(f"{documents}/{summary['id']}").json()["document"]
        self.assertIn("3 business days", detail["content"])

        sync = self.client.post("/api/admin/knowledge/sync", headers=headers)
        self.assertEqual(sync.status_code, 200)
        self.assertEqual(sync.json()["status"], "success")

    def test_widget_websocket_roundtrip(self) -> None:
        self.engine.answer.return_value = AnswerResult(
            text="Refunds are reviewed within 3 business days.", provider="ollama", used_llm=True,
        )
        socket, session_id = self._start_widget()
        question = "What is the refund policy?"
        socket.send_json({"type": "message.send", "payload": {"sessionId": session_id, "text": question}})

        user = self._receive(socket, "message.created")
        self.assertEqual(user["senderType"], "user")
        self.assertEqual(user["body"], question)
        answer = self._receive(socket, "message.created")
        self.assertEqual(answer["senderType"], "assistant")
        self.assertIn("3 business days", answer["body"])
        self.assertEqual(answer["sourceRefs"][0]["sourceUri"], "refund-policy.md")
        updated = self._receive(socket, "conversation.updated")
        self.assertEqual(updated["status"], "ai_active")
        self.assertEqual(updated["messages"], [user, answer])

    def test_admin_can_claim_and_reply_to_handoff_conversation(self) -> None:
        socket, session_id = self._start_widget()
        socket.send_json({"type": "handoff.request", "payload": {"sessionId": session_id, "reason": "I need a human."}})
        self._receive(socket, "message.created")
        self._receive(socket, "message.created")
        pending = self._receive(socket, "conversation.updated")
        self.assertEqual(pending["status"], "handoff_pending")

        headers = self._login()
        path = f"/api/admin/conversations/{pending['id']}"
        claim = self.client.post(f"{path}/claim", json={}, headers=headers)
        self.assertEqual(claim.status_code, 200)
        self.assertEqual(claim.json()["conversation"]["assignedAdminUserName"], "Admin")
        self.assertEqual(claim.json()["conversation"]["status"], "handoff_live")
        self.assertEqual(self._receive(socket, "conversation.updated")["status"], "handoff_live")

        text = "Support is checking this now."
        reply = self.client.post(f"{path}/reply", json={"text": text}, headers=headers)
        self.assertEqual(reply.status_code, 200)
        message = self._receive(socket, "message.created")
        self.assertEqual(message, reply.json()["message"])
        self.assertEqual(message["senderType"], "admin")
        self.assertEqual(message["senderName"], "Admin")
        self.assertEqual(message["body"], text)
        self.assertEqual(self._receive(socket, "conversation.updated")["status"], "handoff_live")

    def test_widget_websocket_rejects_disallowed_origin(self) -> None:
        with self.assertRaises(WebSocketDisconnect) as denied:
            self.enterContext(self.client.websocket_connect("/ws/widget", headers={"origin": "https://evil.example"}))
        self.assertEqual(denied.exception.code, 1008)

    def test_admin_post_requires_csrf_token(self) -> None:
        self._login()
        response = self.client.post("/api/admin/knowledge/sync", json={})
        self.assertEqual(response.status_code, 403)

    def test_admin_auth_and_websocket_contract(self) -> None:
        with self.assertRaises(WebSocketDisconnect) as denied:
            self.enterContext(self.client.websocket_connect("/ws/admin"))
        self.assertEqual(denied.exception.code, 1008)

        headers = self._login()
        me = self.client.get("/api/admin/auth/me")
        self.assertEqual(me.status_code, 200)
        self.assertEqual(me.json()["adminUser"]["email"], ADMIN["email"])
        with self.client.websocket_connect("/ws/admin") as socket:
            self.assertEqual(self._receive(socket, "admin.ready")["adminUser"], me.json()["adminUser"])

        logout = self.client.post("/api/admin/auth/logout", headers=headers)
        self.assertEqual(logout.status_code, 200)
        self.assertTrue(logout.json()["ok"])
        self.assertEqual(self.client.get("/api/admin/auth/me").status_code, 401)
