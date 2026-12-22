# Boxer Company Slack Adapter

`boxer-company-adapter-slack`은 회사용 슬랙 어댑터다. 사용자 권한을 확인하고 질문과 스레드 문맥을 전달한다. 검증된 답변을 표시하고 전송 결과를 기록한다.

모든 조회와 작업은 내부 API를 통해 실행한다. 연결 오류가 발생하면 로컬에서 재실행하지 않는다.

Python 3.11 이상에서 사용한다. 설치 의존성과 제공 명령은 [설치 설정](pyproject.toml)을 따른다.
