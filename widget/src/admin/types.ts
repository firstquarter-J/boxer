import type { ConversationSnapshot, MessageRecord } from "../shared/conversation";

export interface ConversationListResponse {
  conversations: ConversationSnapshot[];
  pagination: {
    limit: number;
    offset: number;
    total: number;
  };
}

export interface AdminUser {
  id: string;
  email: string;
  name: string;
}

export interface AdminAuthResponse {
  adminUser: AdminUser;
  csrfToken: string;
}

export interface KnowledgeStatus {
  activeSource: string;
  documentCount: number;
  lastSync?: {
    id: number;
    sourceType: string;
    status: string;
    documentCount: number;
    errorMessage?: string | null;
    startedAt: string;
    finishedAt?: string | null;
  } | null;
}

export interface KnowledgeDocumentSummary {
  id: string;
  title: string;
  sourceType: string;
  sourceUri: string;
  excerpt: string;
  syncedAt: string;
}

export interface KnowledgeDocumentDetail extends KnowledgeDocumentSummary {
  content: string;
  metadata: Record<string, unknown>;
}

export interface AdminReadyEvent {
  type: "admin.ready";
  payload: {
    adminUser: AdminUser;
  };
}

export interface AdminMessageCreatedEvent {
  type: "message.created";
  payload: {
    conversationId: string;
    message: MessageRecord;
  };
}

export interface AdminConversationUpdatedEvent {
  type: "conversation.updated";
  payload: ConversationSnapshot;
}

export type AdminRealtimeEvent = AdminReadyEvent | AdminMessageCreatedEvent | AdminConversationUpdatedEvent;
