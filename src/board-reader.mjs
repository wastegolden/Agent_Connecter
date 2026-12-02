import { DatabaseSync } from 'node:sqlite'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { fail } from './config.mjs'
import { submitCommand, commandStatus, lanWorkerId, boardActions } from './board-writer.mjs'

// The producer permits arbitrary JSON in facts. Only host vocabulary and typed
// counters/timestamps may cross the LAN, even inside otherwise public fields.
const stepKinds = new Set(['checkpoint', 'tool_started', 'tool_finished'])
const evidence = new Set(['owner', 'workspace', 'authorship', 'taskEvents'])
const parkReasons = new Set(['awaiting_input', 'awaiting_approval', 'waiting_for_input',
  'waiting_for_approval', 'manual', 'requested', 'idle', 'unknown'])
const integer = value => Number.isSafeInteger(value) ? value : null

export function openBoardReader({boardStateDir}) {
  const file = join(boardStateDir, 'board.sqlite')
  const writableFile = pathToFileURL(file).href + '?mode=rw'
  function transaction(query, {write=false, requireV2=false} = {}) {
    let db
    try {
      db = new DatabaseSync(write ? writableFile : file, {readOnly:!write})
      db.exec('PRAGMA busy_timeout=5000; PRAGMA cache_size=-1024')
      db.exec(write ? 'PRAGMA foreign_keys=ON; BEGIN IMMEDIATE' : 'PRAGMA query_only=ON; BEGIN')
      if (db.prepare('PRAGMA journal_mode').get().journal_mode !== 'wal') fail('BOARD_UNAVAILABLE', 503)
      const version = db.prepare('PRAGMA user_version').get().user_version
      if (version !== 2 && (requireV2 || version !== 1)) fail('BOARD_SCHEMA_UNSUPPORTED', 503)
      const result = query(db,version)
      db.exec('COMMIT')
      return result
    } catch (error) {
      if (db?.isTransaction) db.exec('ROLLBACK')
      if (error.status) throw error
      fail('BOARD_UNAVAILABLE', 503)
    } finally {
      db?.close()
    }
  }

  return {
    readJobBoard(job) {
      return transaction((db,version) => {
        const {principal, treeId} = job.boardBinding
        const steer = version === 2 && job.boardPermissions?.steerBoard === true
        const rows = db.prepare(`
          SELECT worker_id, harness, state, as_of, last_host_event_at, facts
          ${steer ? ', attempt_id, control_rev' : ''}
          FROM workers WHERE principal=? AND tree_id=? ORDER BY worker_id
        `).iterate(principal, treeId)
        const workers = []
        let lastHostEventAt = null
        for (const row of rows) {
          const facts = JSON.parse(row.facts)
          const ws = facts.workspace, step = facts.lastVerifiableStep
          const hostAt = integer(row.last_host_event_at)
          if (hostAt !== null && (lastHostEventAt === null || hostAt > lastHostEventAt)) lastHostEventAt = hostAt
          workers.push({
            id:lanWorkerId(job.id,row.worker_id),
            ...(steer ? {attemptId:row.attempt_id, controlRev:row.control_rev,
              supportedActions:boardActions.filter(action =>
                Array.isArray(facts.capabilities?.supportedActions) && facts.capabilities.supportedActions.includes(action))} : {}),
            harness:['codex','claude-code','antigravity','dsh'].includes(row.harness) ? row.harness : 'unknown',
            state:['ready','running','parking','parked','wake_pending','settled','unknown'].includes(row.state) ? row.state : 'unknown',
            parkedReason:parkReasons.has(facts.parkedReason) ? facts.parkedReason : null,
            lastHostEventAt:hostAt,
            lastVerifiableStep:stepKinds.has(step?.kind) ? {kind:step.kind, at:integer(step.at)} : null,
            workspace:ws ? {
              observedAt:integer(ws.observedAt ?? row.as_of), committedCount:integer(ws.committedCount),
              stagedCount:integer(ws.stagedCount), unstagedCount:integer(ws.unstagedCount),
              untrackedCount:integer(ws.untrackedCount),
              sharedCwdUnknownAuthor:typeof ws.sharedCwdUnknownAuthor === 'boolean' ? ws.sharedCwdUnknownAuthor : null
            } : null,
            pendingCommandCount:Array.isArray(facts.pendingCommands) ? facts.pendingCommands.length : 0,
            missingEvidence:Array.isArray(facts.missingEvidence) ? facts.missingEvidence.filter(v => evidence.has(v)) : []
          })
        }
        return {boardProtocolVersion:1, jobId:job.id, asOf:Date.now(), lastHostEventAt, workers}
      })
    },

    submitCommand(job,client,input) {
      return transaction(db => submitCommand(db,job,client,input), {write:true, requireV2:true})
    },

    commandStatus(job,client,commandId) {
      return transaction(db => commandStatus(db,job,client,commandId), {requireV2:true})
    },

    // board_events inherits its principal from the globally unique worker_id.
    // A board.changed frame invalidates the whole job snapshot. Coalesce source
    // events per job and checkpoint only those included in this read transaction.
    readBoardChanges(bindings, afterSeq = 0) {
      if (!bindings.length) return []
      return transaction(db => db.prepare(`
        SELECT b.value ->> '$.jobId' AS jobId, max(e.seq) AS seq
        FROM json_each(?) b
        JOIN workers w ON w.principal=b.value ->> '$.principal' AND w.tree_id=b.value ->> '$.treeId'
        JOIN board_events e ON e.worker_id=w.worker_id AND e.tree_id=w.tree_id
        WHERE e.seq > max(?, coalesce(b.value ->> '$.afterSeq', 0))
          AND (coalesce(b.value ->> '$.finished', 0)=0 OR e.kind IN ('command','receipt'))
        GROUP BY b.key ORDER BY seq, jobId
      `).all(JSON.stringify(bindings), afterSeq))
    }
  }
}
