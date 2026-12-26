import Fastify from 'fastify'
import type { Model } from './agent/model.js'
import type { OnExecution } from './api/execute-skill.js'
import { registerQuestions } from './api/questions/questions.controller.js'
import { createQuestionsService } from './api/questions/questions.service.js'
import { type Config, type DatabaseConfig, readConfig, readModelKey, validateDatabase } from './config.js'
import { createAnthropicModel } from './integrations/llm/anthropic.js'
import { createNotion } from './integrations/notion/client.js'
import { loadProducts } from './knowledge/products.js'
import { createSearch } from './knowledge/search.js'
import { openStore } from './knowledge/store.js'
import { scheduleSync } from './knowledge/sync.js'
import { type Database, discoverSkills } from './skills/registry.js'

/** 공개판에는 회사 모듈과 DB 드라이버가 없다. 활성 스킬이 요구할 때만 고정된 서버 모듈을 연다. */
async function openDatabase(settings: DatabaseConfig): Promise<Database> {
  const path = new URL('./integrations/company/database.js', import.meta.url)
  const { connectDatabase } = await import(path.href)
  return connectDatabase(settings)
}

/** 서버 시작 시 배포된 스킬과 문서를 읽고 질문 처리에 필요한 의존성만 연결한다. */
export async function createApp(
  config: Config,
  model: Model,
  onExecution?: OnExecution,
  connect = openDatabase,
) {
  const [skills, products] = await Promise.all([
    discoverSkills(Boolean(config.country), config.enabled),
    loadProducts(config.enabled.includes('product_knowledge') ? config.productDirectory : undefined),
  ])
  const app = Fastify({ bodyLimit: 32 * 1024 })
  try {
    if ([...skills.values()].some((skill) => skill.bindDatabase)) {
      if (!config.country || !config.database) throw new Error('회사 조회 DB 설정 누락')
      validateDatabase(config.database, config.country)
      const { close, ...queries } = await connect(config.database)
      app.addHook('onClose', async () => close())
      for (const skill of skills.values()) {
        if (!skill.bindDatabase) continue
        const bound = skill.bindDatabase(queries)
        skill.execute = bound.execute
        if (bound.resolve) skill.resolve = bound.resolve
      }
    }
    let forSections: ReturnType<typeof createSearch> | undefined
    if (config.documents) {
      const settings = config.documents
      const source = createNotion(settings.token, settings.root)
      const store = openStore(settings.path)
      forSections = createSearch(store, source, settings.root)
      const stop = scheduleSync(store, source, settings)
      app.addHook('onClose', async () => {
        await stop()
        store.close()
      })
    }
    registerQuestions(
      app,
      createQuestionsService(config, model, skills, { ...products, forSections }, onExecution),
    )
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
