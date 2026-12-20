export const statusOrder = ["attention", "unknown", "healthy"] as const;
export type DeviceStatus = typeof statusOrder[number];

export interface Session {
  authenticated: boolean;
  demo: boolean;
  displayName?: string;
  csrfToken?: string;
}

export interface DeviceEvent {
  kind: string;
  occurredAt: string;
}

export interface Device {
  deviceSeq: number;
  deviceName: string;
  hospitalName: string;
  roomName: string;
  version: string | null;
  status: DeviceStatus;
  reason: string;
  lastReportedAt: string | null;
  events: DeviceEvent[];
}

interface Snapshot {
  snapshotId: string;
  asOf: string;
  sourceAsOf?: Record<string, string | null>;
  sourceErrors: string[];
}

export interface DeviceSnapshot extends Snapshot {
  total: number;
  counts: Record<DeviceStatus, number>;
  devices: Device[];
  nextPage: number | null;
}

export interface DeviceDetail extends Snapshot {
  device: Device;
}

export interface RecordingLookup {
  todayRecordings?: {count: number; queriedAt: string; lastRecordedAt?: string | null} | null;
}

export type DeviceSelection = Pick<DeviceDetail, "device" | "snapshotId" | "asOf">;

export interface Evidence {
  source: string;
  deviceSeq?: number | null;
  deviceName?: string | null;
  startDate: string | null;
  endDate: string | null;
  queriedAt: string;
  count: number | null;
  lastRecordedAt: string | null;
}

export interface Turn {
  requestId: string;
  outcome: string;
  messages: {body: string}[];
  evidence?: Evidence[];
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly requestId?: string,
  ) {
    super(message);
  }
}

export async function request<T>(url: string, options: RequestInit = {}): Promise<T> {
  const response = await fetch(url, {
    ...options,
    credentials: "same-origin",
    cache: "no-store",
  });
  const payload = response.status === 204 ? null : await response.json().catch(() => null);
  if (!response.ok) {
    const defaults: Record<number, string> = {
      401: "로그인이 만료되었습니다.",
      403: "박서 사용 권한을 확인해 주세요.",
      409: "조회 기준 시각이 만료되었습니다. 새로고침해 주세요.",
      429: "요청이 많습니다. 잠시 후 다시 시도해 주세요.",
    };
    throw new ApiError(
      response.status,
      typeof payload?.code === "string" ? payload.code : "",
      typeof payload?.message === "string" ? payload.message : (
        defaults[response.status] ?? "서비스에 연결할 수 없습니다."
      ),
      payload?.requestId,
    );
  }
  if (payload === null && response.status !== 204) {
    throw new Error("서버 응답을 읽을 수 없습니다.");
  }
  return payload as T;
}

export function post<T>(
  url: string,
  csrfToken: string,
  data: object,
  signal?: AbortSignal,
): Promise<T> {
  return request<T>(url, {
    method: "POST",
    headers: {"Content-Type": "application/json", "X-CSRF-Token": csrfToken},
    body: JSON.stringify(data),
    signal,
  });
}

export const statusLabels: Record<DeviceStatus, string> = {
  attention: "확인 필요",
  unknown: "상태 미확인",
  healthy: "최근 보고 양호",
};

export function recordingCountLabel(count: number | null) {
  return count == null ? "조회 불가" : count.toLocaleString("ko-KR") + "건";
}

const dayTime = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul",
  month: "numeric",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});
const hourTime = new Intl.DateTimeFormat("ko-KR", {
  timeZone: "Asia/Seoul",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
});

export function formatTime(value: string | null | undefined, short = false) {
  if (!value) return "미확인";
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return "미확인";
  return (short ? hourTime : dayTime).format(date);
}
