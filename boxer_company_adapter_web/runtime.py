from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn

from .app import create_app
from .config import WebSettings


def main() -> None:
    parser = argparse.ArgumentParser(description="한국 사내 박서 운영 웹")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--demo", action="store_true", help="모의 데이터로 로컬 실행")
    parser.add_argument("--ui-path", type=Path, help="데모 화면의 Vite 빌드 경로")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("포트 범위를 확인해 주세요.")
    if args.ui_path and not args.demo:
        parser.error("운영 빌드 경로는 BOXER_COMPANY_WEB_UI_PATH로 설정해 주세요.")
    try:
        settings = WebSettings.demo_at(args.port, args.ui_path) if args.demo else WebSettings.from_env()
        app = create_app(settings)
    except ValueError as error:
        parser.error(str(error))
    # Slack 콜백의 세션 교환 코드가 access log에 남지 않게 한다.
    uvicorn.run(app, host="127.0.0.1", port=args.port, workers=1, access_log=False, limit_concurrency=120)


if __name__ == "__main__":
    main()
