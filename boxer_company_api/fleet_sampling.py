"""사용자 요청 없이 동작하는 단일 워커의 지도 관측 주기."""

import asyncio
import logging
from datetime import UTC, datetime
from pathlib import Path

from fastapi import FastAPI

from boxer_company.devices.dashboard import DashboardUnavailable, DeviceDashboard
from boxer_company.devices.fleet_history import FleetHistory
from boxer_company.devices.fleet_monitor import FleetMonitor


def register_monitor(app: FastAPI, dashboard: DeviceDashboard, path: str, ready) -> None:
    history = FleetHistory(Path(path), country=dashboard.country, tenant_id=dashboard.tenant_id)
    dashboard.monitor = FleetMonitor(history)
    stop = asyncio.Event()
    task = None

    async def sample():
        # 장시간 걸린 수집을 중복 실행하지 않는다. 서버 종료 시 진행 중인 읽기만 마친다.
        loop = asyncio.get_running_loop()
        while not stop.is_set():
            deadline = loop.time() + 60
            try:
                if await asyncio.to_thread(ready):
                    observed = await asyncio.to_thread(dashboard.sample)
                    # 화면이 먼저 수집한 경우에도 캐시 만료 직후에 다음 관측을 예약한다.
                    age = (datetime.now(UTC) - observed).total_seconds()
                    deadline = loop.time() + max(1.0, 60.05 - age)
            except (DashboardUnavailable, OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                logging.getLogger(__name__).warning("Fleet sample unavailable error_type=%s", type(exc).__name__)
            try:
                await asyncio.wait_for(stop.wait(), max(1, deadline - loop.time()))
            except TimeoutError:
                pass

    async def start():
        nonlocal task
        stop.clear()
        task = asyncio.create_task(sample(), name="fleet-sampling")

    async def finish():
        stop.set()
        if task:
            await task

    app.add_event_handler("startup", start)
    app.add_event_handler("shutdown", finish)
