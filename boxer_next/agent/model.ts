/** 허용된 업무의 호출 규격만 모델에 공개한다. 권한과 결과 검증 스키마는 서버에 남는다. */
export type Tool = {
  name: string
  description: string
  canDisplayResult: boolean
  inputSchema: Record<string, unknown>
}
export type ToolCall = { id: string; name: string; arguments: Record<string, unknown> }
export type ToolResult = { id: string; content: string; isError: boolean }
export type ModelReply =
  | { type: 'message'; content: string }
  | { type: 'tool_call'; calls: ToolCall[]; response_mode?: 'result' | 'analysis' }

export type ModelTurn = (input: {
  system: string
  message: string
  tools: Tool[]
  results: ToolResult[]
  signal: AbortSignal
}) => Promise<ModelReply>

// 요청 사이에 질문, 도구 실행 이력과 근거가 섞이지 않도록 매번 새 대화를 만든다.
export type Model = () => ModelTurn
