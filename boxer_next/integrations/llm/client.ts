/** 요청 전체의 남은 시간을 적용하고 공급자 응답 본문과 인증 정보가 오류에 섞이지 않게 한다. */
export async function postModelJson(
  request: typeof fetch,
  url: string,
  headers: Record<string, string>,
  body: unknown,
  signal: AbortSignal,
): Promise<unknown> {
  signal.throwIfAborted()
  let response: Response
  try {
    // 내장 fetch의 연결 풀을 재사용한다. 처리 여부를 알 수 없는 모델 요청은 중복 과금을 피하려고 재전송하지 않는다.
    response = await request(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...headers },
      body: JSON.stringify(body),
      redirect: 'error',
      signal,
    })
    if (response.ok) {
      const reply: unknown = await response.json()
      signal.throwIfAborted()
      return reply
    }
    // 오류 본문에는 요청 내용이 포함될 수 있으므로 상태 코드만 남기고 응답 스트림을 닫는다.
    await response.body?.cancel()
    signal.throwIfAborted()
  } catch {
    // 호출자가 시간 초과와 일반 통신 실패를 구분할 수 있도록 기존 취소 사유를 유지한다.
    signal.throwIfAborted()
    throw new Error('모델 요청에 실패했어.')
  }
  throw new Error(`모델 요청에 실패했어. HTTP ${response.status}`)
}
