import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { digest } from './auth.mjs'
import { fail } from './config.mjs'
import { submitCommand, commandStatus, lanWorkerId, boardHandle, boardActions } from './board-writer.mjs'

// The producer permits arbitrary JSON in facts. Only host vocabulary and typed
// counters/timestamps may cross the LAN, even inside otherwise public fields.
const stepKinds = new Set(['checkpoint', 'tool_started', 'tool_finished'])
const evidence = new Set(['owner', 'workspace', 'authorship', 'taskEvents'])
const parkReasons = new Set(['awaiting_input', 'awaiting_approval', 'waiting_for_input',
  'waiting_for_approval', 'manual', 'requested', 'idle', 'unknown', 'dependency', 'approval', 'instruction', 'hold'])
const integer = value => Number.isSafeInteger(value) ? value : null
const proofTitle = job => 'connecter-board-' + digest(JSON.stringify([job.id,job.runId]))

export function openBoardReader({boardStateDir}, handleKey) {
  const file = join(boardStateDir, 'board.sqlite')
  const writableFile = pathToFileURL(file).href + '?mode=rw'
  function transaction(query, {write=false, requireV2=false} = {}) {
    let db
    try {
      db = new DatabaseSync(write ? writableFile : file, {readOnly:!write})
      db.exec('PRAGMA busy_timeout=0; PRAGMA cache_size=-1024')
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
    proofTitle,
    // Only the peer host writes jobs/<id>/job.json. Its boardScope resolved the
    // creator's principal, tree and logical parent before accepting this peer job.
    verifyBinding(job, peerJobId) {
      if (typeof peerJobId !== 'string' || !/^peer-\d{13}-[0-9a-f]{8}$/.test(peerJobId)) fail('BOARD_SCOPE_DENIED',403)
      let record
      try { record = JSON.parse(readFileSync(join(boardStateDir,'jobs',peerJobId,'job.json'),'utf8')) }
      catch (error) {
        if (error.code === 'ENOENT') fail('BOARD_SCOPE_DENIED',403)
        fail('BOARD_UNAVAILABLE',503)
      }
      const scope = record?.boardBinding, chain = record?.chain
      if (record?.jobId !== peerJobId || !scope || record.title !== proofTitle(job) ||
          !Array.isArray(chain) || chain.length < 2 || chain.at(-2) !== job.targetHarness ||
          ![scope.principal,scope.treeId].every(value => typeof value === 'string' && value.trim()) ||
          (chain.length === 2 ? scope.parentWorkerId !== null :
            typeof scope.parentWorkerId !== 'string' || !scope.parentWorkerId.trim())) fail('BOARD_SCOPE_DENIED',403)
      return {principal:scope.principal,treeId:scope.treeId,callerWorkerId:scope.parentWorkerId}
    },
    readJobBoard(job) {
      return transaction((db,version) => {
        const {principal, treeId, callerWorkerId} = job.boardBinding
        const steer = version === 2 && job.boardPermissions?.steerBoard === true
        const rows = db.prepare(`
          SELECT worker_id, harness, state, as_of, last_host_event_at, facts
          ${steer ? ', attempt_id, control_rev' : ''}
          FROM workers WHERE principal=? AND tree_id=? AND (? IS NULL OR worker_id=? OR parent_worker_id=?)
          ORDER BY worker_id
        `).iterate(principal, treeId, callerWorkerId, callerWorkerId, callerWorkerId)
        const workers = []
        let lastHostEventAt = null
        for (const row of rows) {
          const facts = JSON.parse(row.facts)
          const ws = facts.workspace, step = facts.lastVerifiableStep
          const hostAt = integer(row.last_host_event_at)
          if (hostAt !== null && (lastHostEventAt === null || hostAt > lastHostEventAt)) lastHostEventAt = hostAt
          workers.push({
            id:lanWorkerId(job.id,row.worker_id),
            ...(steer ? {attemptId:boardHandle(handleKey,'attempt',job.id,row.attempt_id), controlRev:row.control_rev,
              supportedActions:boardActions.filter(action => row.worker_id !== callerWorkerId &&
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
      return transaction(db => submitCommand(db,handleKey,job,client,input), {write:true, requireV2:true})
    },

    commandStatus(job,client,commandId) {
      const view = transaction(db => commandStatus(db,handleKey,job,client,commandId), {requireV2:true})
      return view ?? transaction(db => commandStatus(db,handleKey,job,client,commandId,true), {write:true, requireV2:true})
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
          AND (b.value ->> '$.callerWorkerId' IS NULL OR w.worker_id=b.value ->> '$.callerWorkerId'
            OR w.parent_worker_id=b.value ->> '$.callerWorkerId')
        JOIN board_events e ON e.worker_id=w.worker_id AND e.tree_id=w.tree_id
        WHERE e.seq > max(?, coalesce(b.value ->> '$.afterSeq', 0))
          AND (coalesce(b.value ->> '$.finished', 0)=0 OR e.kind IN ('command','receipt'))
        GROUP BY b.key ORDER BY seq, jobId
      `).all(JSON.stringify(bindings), afterSeq))
    }
  }
}
