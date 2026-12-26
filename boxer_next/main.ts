import Fastify from 'fastify'
import type { Model } from './agent/model.js'
import type { OnExecution } from './api/execute-skill.js'
import { registerQuestions } from './api/questions/questions.controller.js'
import { createQuestionsService } from './api/questions/questions.service.js'
import { type Config, readConfig, readModelKey } from './config.js'
import { createAnthropicModel } from './integrations/llm/anthropic.js'
import { loadProducts } from './knowledge/products.js'
import { discoverSkills } from './skills/registry.js'

/** 서버 시작 시 배포된 스킬과 문서를 읽고 질문 처리에 필요한 의존성만 연결한다. */
export async function createApp(config: Config, model: Model, onExecution?: OnExecution) {
  const [skills, products] = await Promise.all([
    discoverSkills(Boolean(config.country), config.enabled),
    loadProducts(config.enabled.includes('product_knowledge') ? config.productDirectory : undefined),
  ])
  const app = Fastify({ bodyLimit: 32 * 1024 })
  try {
    registerQuestions(app, createQuestionsService(config, model, skills, products, onExecution))
    return app
  } catch (error) {
    await app.close()
    throw error
  }
}

if (import.meta.main) {
  const config = readConfig(process.env)
  const app = await createApp(config, createAnthropicModel(readModelKey(process.env)))
  await app.listen({ host: '127.0.0.1', port: 3000 })
}
