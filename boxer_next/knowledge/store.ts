import { chmodSync, mkdirSync } from 'node:fs'
import { dirname } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import type { Page } from '../integrations/notion/client.js'

export type Document = Page & { body: string }
export type Snapshot = { root: string; version: string; scope: string; synced: number }

/** DB에는 이 배포에서 허용한 본문만 쓴다. 제목과 키워드가 본문보다 우선하는 전문 검색 색인을 함께 관리한다. */
export function openStore(path: string) {
  if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
  const db = new DatabaseSync(path, { timeout: 1000 })
  if (path !== ':memory:') chmodSync(path, 0o600)
  db.exec(`
    CREATE TABLE IF NOT EXISTS snapshot (
      singleton INTEGER PRIMARY KEY CHECK (singleton=1), root TEXT NOT NULL, version TEXT NOT NULL,
      scope TEXT NOT NULL, synced INTEGER NOT NULL
    ) STRICT;
    CREATE TABLE IF NOT EXISTS documents (
      id TEXT PRIMARY KEY, title TEXT NOT NULL, section TEXT NOT NULL, keywords TEXT NOT NULL,
      body TEXT NOT NULL, edited TEXT NOT NULL, url TEXT NOT NULL
    ) STRICT;
    CREATE VIRTUAL TABLE IF NOT EXISTS search_index USING fts5(
      title, keywords, body, content='documents', content_rowid='rowid', tokenize='unicode61'
    );
  `)
  const state = () =>
    db.prepare('SELECT root,version,scope,synced FROM snapshot').get() as Snapshot | undefined
  const pages = () =>
    db.prepare('SELECT id,title,section,keywords,edited,url FROM documents').all() as Page[]

  /** 네트워크 호출이 모두 끝난 후에만 새 목록을 공개한다. 한 단계라도 실패하면 이전 색인까지 복원한다. */
  function publish(previous: Snapshot | undefined, next: Snapshot, changed: Document[], removed: string[]) {
    db.exec('BEGIN IMMEDIATE')
    try {
      if (state()?.synced !== previous?.synced) throw new Error('다른 동기화가 먼저 완료됐어.')
      const drop = db.prepare('DELETE FROM documents WHERE id=?')
      const write = db.prepare(
        'INSERT OR REPLACE INTO documents(id,title,section,keywords,body,edited,url) VALUES(?,?,?,?,?,?,?)',
      )
      for (const id of removed) drop.run(id)
      for (const p of changed) write.run(p.id, p.title, p.section, p.keywords, p.body, p.edited, p.url)
      // 수십 건 규모에서 본문을 두 번 저장하지 않고 변경이 있는 날에만 색인을 재구성한다.
      if (changed.length || removed.length)
        db.exec("INSERT INTO search_index(search_index) VALUES('rebuild')")
      db.prepare('INSERT OR REPLACE INTO snapshot VALUES(1,?,?,?,?)').run(
        next.root,
        next.version,
        next.scope,
        next.synced,
      )
      db.exec('COMMIT')
    } catch (error) {
      db.exec('ROLLBACK')
      throw error
    }
  }

  /** 호출자에게 허용된 섹션으로 제한한 뒤 상위 5개만 읽는다. FTS 연산자는 모델이 지정할 수 없다. */
  function candidates(terms: string[], sections: string[]) {
    if (!sections.length || !terms.length) return []
    const query = terms.map((term) => `"${term.replaceAll('"', '""')}"*`).join(' OR ')
    const rows = db
      .prepare(`
      SELECT d.* FROM search_index JOIN documents d ON d.rowid=search_index.rowid
      WHERE search_index MATCH ? AND d.section IN (SELECT value FROM json_each(?))
      ORDER BY bm25(search_index, 8, 4, 1), d.id LIMIT 5
    `)
      .all(query, JSON.stringify(sections))
    return rows as Document[]
  }
  const contains = db.prepare('SELECT 1 FROM documents WHERE id=? AND section=? AND edited=?')
  return {
    state,
    pages,
    publish,
    candidates,
    includes: (page: Pick<Page, 'id' | 'section' | 'edited'>) =>
      Boolean(contains.get(page.id, page.section, page.edited)),
    close: () => db.close(),
  }
}
export type Store = ReturnType<typeof openStore>
