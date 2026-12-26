import type { FastifyInstance, FastifyReply } from 'fastify'
import type { createQuestionsService } from './questions.service.js'

/** 인증 오류와 잘못된 JSON에 원문, 토큰, 내부 예외가 포함되지 않도록 HTTP 오류를 한 곳에서 만든다. */
function problem(reply: FastifyReply, status: number) {
  const titles: Record<number, string> = {
    400: '잘못된 질문 형식',
    401: '인증 필요',
    403: '접근 불가',
    409: '요청 ID 중복',
    413: '요청 크기 초과',
    415: '지원하지 않는 형식',
    429: '요청 한도 초과',
  }
  return reply
    .code(status)
    .type('application/problem+json')
    .send({ status, title: titles[status] ?? '질문 처리 오류' })
}

/** 웹과 슬랙의 공통 질문 경로다. 호출자와 전달 범위는 서비스에서 확인한다. */
export function registerQuestions(app: FastifyInstance, ask: ReturnType<typeof createQuestionsService>) {
  app.setErrorHandler((error, _request, reply) => {
    const code = error instanceof Error && 'statusCode' in error ? error.statusCode : undefined
    return problem(reply, typeof code === 'number' && code >= 400 && code < 500 ? code : 500)
  })
  app.post('/questions', async (request, reply) => {
    const result = await ask({
      authorization: request.headers.authorization,
      country: request.headers['x-boxer-country'],
      body: request.body,
    })
    return typeof result === 'number' ? problem(reply, result) : reply.send(result)
  })
}
