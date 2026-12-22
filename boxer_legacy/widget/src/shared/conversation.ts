import type { WidgetContext, WidgetLanguage } from "../sdk";

// 서비스가 넘긴 SDK 문맥의 언어, 태그, 메타데이터를 두 화면이 함께 읽는다.
export type { WidgetLanguage };
export type ConversationContext = WidgetContext & Record<string, unknown>;

export interface SourceReference {
  documentId: string;
  title: string;
  score: number;
  sourceUri: string;
}

export interface MessageRecord {
  id: string;
  senderType: "user" | "assistant" | "system" | "admin";
  senderName?: string | null;
  body: string;
  sourceRefs: SourceReference[];
  createdAt: string;
}

export interface ConversationSnapshot {
  id: string;
  sessionId: string;
  customerId?: string | null;
  customerName?: string | null;
  customerEmail?: string | null;
  context: ConversationContext;
  status: string;
  workflowKey?: string | null;
  workflowState: Record<string, unknown>;
  assignedAdminUserId?: string | null;
  assignedAdminUserName?: string | null;
  handoffRequestedAt?: string | null;
  handoffStartedAt?: string | null;
  closedAt?: string | null;
  lastMessagePreview?: string | null;
  createdAt: string;
  updatedAt: string;
  messages: MessageRecord[];
}
