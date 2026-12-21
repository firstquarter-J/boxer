import unittest
from unittest.mock import Mock

from boxer_company.admin.routes import (
    AdminReadonlySqlAssistantRoute,
    AdminRequestLogAssistantRoute,
    AdminS3UltrasoundAssistantRoute,
    AppUserProfileAssistantRoute,
    PrivateOperationsRouteDeps,
    RecordingStreamingRestoreAssistantRoute,
    build_private_operations_routes,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
)
from boxer_company.assistant.routing.operations import (
    ADMIN_READONLY_SQL_ROUTE,
    APP_USER_BABY_ANALYSIS_ROUTE,
    APP_USER_PROFILE_ROUTE,
)
from boxer_company.assistant.service import CompanyAssistantService

BARCODE = "12345678910"


def _request(
    question: str,
    *,
    route_group: str | None = "operations",
    actor_id: str | None = "U123",
    metadata: dict[str, object] | None = None,
) -> CompanyAssistantRequest:
    actual_metadata: dict[str, object] = dict(metadata or {})
    if route_group is not None:
        actual_metadata["route_group"] = route_group
    return CompanyAssistantRequest(
        request_id="req-operations-1",
        tenant_id="company",
        actor_id=actor_id,
        channel="test",
        conversation_id="C123",
        question=question,
        locale="ko-KR",
        metadata=actual_metadata,
    )


def _assert_private_result(
    testcase: unittest.TestCase,
    result,
    *,
    route: str,
    delivery_scope: str,
) -> None:
    assert result is not None
    testcase.assertEqual(result.route, route)
    testcase.assertEqual(result.messages[0].delivery_scope, delivery_scope)
    testcase.assertEqual(result.messages[0].format, "commonmark")
    testcase.assertEqual(result.sources, ())
    testcase.assertFalse(result.used_llm)


class PrivateOperationsReadRouteTests(unittest.TestCase):
    def test_request_log_keeps_filters_and_rejects_ambiguous_scope(self) -> None:
        query = Mock(return_value="모의 요청 로그")
        route = AdminRequestLogAssistantRoute(query=query, enabled=lambda: True)

        route.handle(_request("요청 로그 사용자 오늘 알려줘"))
        self.assertEqual(query.call_args.args[0].mode, "users")
        route.handle(_request("요청 로그 최근 2026-12-18 20건 보여줘"))
        recent = query.call_args.args[0]
        self.assertEqual((recent.target_date, recent.limit), ("2026-12-18", 20))

        # 이름의 all과 숫자가 전체 기간 및 건수 조건으로 해석되면 안 된다.
        route.handle(_request("요청 로그 Allison42"))
        named = query.call_args.args[0]
        self.assertEqual((named.user_query, named.limit), ("Allison42", 100))
        self.assertIsNotNone(named.target_date)
        route.handle(_request('요청 로그 "홍 길동"'))
        self.assertEqual(query.call_args.args[0].user_query, "홍 길동")
        route.handle(_request("요청 로그 오늘 요약"))
        self.assertEqual(query.call_args.args[0].mode, "overview")

        query.reset_mock()
        for command in ("사용자 어제 오늘", "최근 2026-02-30", "오늘 하지마", "최근 요약"):
            self.assertIsNone(route.handle(_request(f"요청 로그 {command}")))
        query.assert_not_called()

    def test_app_user_routes_keep_legacy_conversation_delivery(self) -> None:
        profile_query = Mock(
            return_value=(
                "*바코드 조회 결과*\n"
                "• `userPhoneNumber`: `010-0000-0000`"
            )
        )
        # 실제 운영 순서로 앱 사용자 조회를 처리해도 개인 정보가 답변 합성에 전달되지 않아야 한다.
        baby_query = Mock(return_value="Lambda 조회 결과 원인을 확인했어")
        composer = Mock()
        routes = build_private_operations_routes(
            PrivateOperationsRouteDeps(
                app_user_profile_query=profile_query,
                app_user_baby_analysis_query=baby_query,
            ),
            answer_composer=composer,
        )
        service = CompanyAssistantService(routes)
        # 바코드가 뒤에 있을 때도 문장 일부만으로 개인 정보를 조회하지 않는다.
        service.answer(_request(f"유저 조회하지마 {BARCODE}"))
        profile_query.assert_not_called()
        profile_result = service.answer(_request(f"{BARCODE} 유저 조회"))
        _assert_private_result(
            self,
            profile_result,
            route=APP_USER_PROFILE_ROUTE,
            delivery_scope="conversation",
        )
        assert profile_result is not None
        self.assertEqual(profile_result.outcome, "answered")
        self.assertIn("**바코드 조회 결과**", profile_result.messages[0].body)
        profile_query.assert_called_once_with(BARCODE)

        baby_result = service.answer(
            _request(f"{BARCODE} 유저 조회 한 명만 나오는 원인 분석")
        )
        _assert_private_result(
            self,
            baby_result,
            route=APP_USER_BABY_ANALYSIS_ROUTE,
            delivery_scope="conversation",
        )
        baby_query.assert_called_once_with(BARCODE)
        composer.compose.assert_not_called()

    def test_s3_query_rejects_multiple_barcodes_before_storage_access(self) -> None:
        client = Mock()
        route = AdminS3UltrasoundAssistantRoute(s3_client_factory=client, enabled=lambda: True)
        result = route.handle(_request(f"s3 영상 {BARCODE} 82000000000"))
        self.assertEqual(result.outcome, "needs_input")
        client.assert_not_called()

    def test_readonly_sql_rejects_invalid_sql_without_raw_error(self) -> None:
        query = Mock()
        result = AdminReadonlySqlAssistantRoute(
            validate=Mock(side_effect=ValueError("password=do-not-expose")),
            query=query,
            enabled=lambda: True,
        ).handle(_request("db 조회 delete from users"))

        _assert_private_result(
            self,
            result,
            route=ADMIN_READONLY_SQL_ROUTE,
            delivery_scope="conversation",
        )
        assert result is not None
        self.assertEqual(result.outcome, "needs_input")
        self.assertEqual(
            result.messages[0].body,
            "DB 조회는 한 개의 읽기 전용 SQL만 사용할 수 있어",
        )
        self.assertNotIn("do-not-expose", result.messages[0].body)
        query.assert_not_called()

class PrivateOperationsMutationRouteTests(unittest.TestCase):
    def test_streaming_restore_fails_closed_without_actor_or_feature(self) -> None:
        restore = Mock()
        missing_actor = RecordingStreamingRestoreAssistantRoute(
            restore,
            enabled=lambda: True,
        ).handle(
            _request(
                f"{BARCODE} 2024년 4월 영상 복원",
                actor_id=None,
            )
        )
        disabled = RecordingStreamingRestoreAssistantRoute(
            restore,
            enabled=lambda: False,
        ).handle(_request(f"{BARCODE} 2024년 4월 영상 복원"))

        assert missing_actor is not None
        assert disabled is not None
        self.assertEqual(missing_actor.outcome, "denied")
        self.assertEqual(missing_actor.fallback_reason, "missing_actor")
        self.assertEqual(disabled.outcome, "denied")
        self.assertEqual(disabled.fallback_reason, "feature_disabled")
        self.assertEqual(
            disabled.messages[0].body,
            "스트리밍 종료 영상 복원 기능이 꺼져 있어. "
            ".env에서 RECORDING_STREAMING_RESTORE_ENABLED=true로 설정해줘",
        )
        restore.assert_not_called()

class PrivateOperationsSafetyAndBuilderTests(unittest.TestCase):
    def test_scope_mismatch_fails_closed_before_query(self) -> None:
        query = Mock()
        result = AppUserProfileAssistantRoute(query).handle(
            _request(
                f"{BARCODE} 유저 조회",
                metadata={"barcode": "99999999999"},
            )
        )

        assert result is not None
        self.assertEqual(result.route, "barcode_scope_guard")
        self.assertEqual(result.outcome, "denied")
        query.assert_not_called()


if __name__ == "__main__":
    unittest.main()
