# Boxer Company API

`boxer-company-api`는 인증된 서버에서만 호출할 수 있는 내부 API다. 일반 질문과 후속 질문, 운영 작업의 권한과 조회 범위를 확인한다.

## 실행 명령

| 명령 | 용도 |
| --- | --- |
| `boxer-company-api` | 내부 API 서버 |
| `boxer-company-api-automation` | 예약 작업 실행 |
| `boxer-company-api-hpa-coordinator` | HPA 변경 요청 처리 |
| `boxer-company-api-memory` | 대화 기억 처리 |
| `boxer-company-api-automation-resolve --help` | 자동화 상태 복구 도움말 |
| `boxer-company-api-memory-admin --help` | 대화 기억 관리 도움말 |

Python 3.11 이상에서 사용한다. 설치 의존성과 실행 진입점은 [설치 설정](pyproject.toml)을 따른다.
