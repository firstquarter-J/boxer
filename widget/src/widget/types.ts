import type { ConversationSnapshot, MessageRecord, WidgetLanguage } from "../shared/conversation";

export type WidgetTimeZoneMap = Partial<Record<WidgetLanguage, string>>;

export interface WidgetConfig {
  welcomeTitle?: string | null;
  welcomeMessage?: string | null;
  starterOptions?: string[];
  starterEntries?: StarterEntry[];
  workflowOptions?: WidgetWorkflowOptions;
  // 서버 계약 버전을 보존해 이후 BFF 전환 시 config 호환성을 판별한다.
  workflowConfigVersion?: string;
  welcomeTimeZones?: WidgetTimeZoneMap;
}

export interface StarterEntry {
  key: string;
  label: string;
}

export type WidgetWorkflowOptions = Record<string, WidgetWorkflowStep[]>;

export interface WidgetWorkflowStep {
  field: string;
  inputType?: string;
  skipAllowed?: boolean;
  choices?: WidgetWorkflowChoice[];
}

export interface WidgetWorkflowChoice {
  value: string;
  label?: string;
  labels?: string | Partial<Record<WidgetLanguage, string>>;
}

export interface QuickActionEntry {
  key: string;
  label: string;
  value: string;
  tone: "primary" | "neutral";
}

export interface ErrorPayload {
  code: string;
  message: string;
}

export interface WidgetSessionReadyEvent {
  type: "session.ready";
  payload: ConversationSnapshot;
}

export interface WidgetConversationUpdatedEvent {
  type: "conversation.updated";
  payload: ConversationSnapshot;
}

export interface WidgetMessageCreatedEvent {
  type: "message.created";
  payload: MessageRecord;
}

export interface WidgetSessionEndedEvent {
  type: "session.ended";
  payload: ConversationSnapshot;
}

export interface WidgetErrorEvent {
  type: "error";
  payload: ErrorPayload;
}

export type WidgetServerEvent =
  | WidgetSessionReadyEvent
  | WidgetConversationUpdatedEvent
  | WidgetMessageCreatedEvent
  | WidgetSessionEndedEvent
  | WidgetErrorEvent;
