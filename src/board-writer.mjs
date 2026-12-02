import { digest } from './auth.mjs'
import { fail } from './config.mjs'
import { createHmac } from 'node:crypto'
import { realpathSync } from 'node:fs'
import { isAbsolute, resolve } from 'node:path'
import { hostname } from 'node:os'

const allowedStates = new Map([
  ['queued',['ready','running']], ['hold',['ready','running']],
  ['preempt',['running','parking']], ['wake',['parked']]
])
export const boardActions = [...allowedStates.keys()]
export const lanWorkerId = (jobId, workerId) => 'w_' + digest(jobId + ':' + workerId).slice(0,16)
export function boardHandle(key, type, jobId, value) {
  if (value === null) return null
  const mac = createHmac('sha256',key).update(type+':').update(JSON.stringify([jobId,value])).digest('hex')
  return type[0]+'_'+mac.slice(0,32)
}
const publicCodes = new Set(['OK','ACTION_UNSUPPORTED','INVALID_STATE','OWNER_OFFLINE','PRESERVATION_CHANGED',
  'PRESERVATION_SCOPE','PRESERVATION_UNVERIFIED','SESSION_CLEANUP_CLAIMED','SESSION_UNVERIFIED','STALE_ATTEMPT',
  'STALE_CONTROL_REV','STOP_UNCONFIRMED','STOP_UNKNOWN','WAKE_UNCONFIRMED','WORKSPACE_PINNED'])
const commandFields = ['commandId','targetWorkerId','expectedControlRev','expectedAttemptId','action','payload']
const identifier = value => typeof value === 'string' && value.length > 0 && value.isWellFormed() && !value.includes('\0')
const commandSelect = `SELECT c.command_id, c.target, c.expected_attempt_id, c.expected_control_rev, c.issuer,
  c.caller_worker_id, c.action, c.payload, w.principal, w.tree_id, w.parent_worker_id
  FROM commands c JOIN workers w ON w.worker_id=c.target`

function receipts(db,key,jobId,commandId,target,attempt) {
  return {commandId,targetWorkerId:lanWorkerId(jobId,target),expectedAttemptId:boardHandle(key,'attempt',jobId,attempt),
    receipts:db.prepare(`SELECT n,at,status,code,evidence_ref AS evidenceRef
      FROM command_receipts WHERE command_id=? ORDER BY n`).all(commandId).map(({n,at,status,code,evidenceRef}) => ({
        n,at,status,code:publicCodes.has(code) ? code : null,
        evidenceRef:boardHandle(key,'evidence',jobId,evidenceRef)
      }))}
}

export function commandStatus(db,key,job,issuer,commandId,persistOffline=false) {
  const {principal,treeId,callerWorkerId} = job.boardBinding
  const command = db.prepare(commandSelect + ` WHERE c.command_id=? AND c.issuer=? AND w.principal=? AND w.tree_id=?
    AND c.caller_worker_id IS ? AND (? IS NULL OR w.parent_worker_id=?)`)
    .get(commandId,issuer,principal,treeId,callerWorkerId,callerWorkerId,callerWorkerId)
  if (!command) fail('BOARD_COMMAND_NOT_FOUND',404)
  const target = command.target, attempt = command.expected_attempt_id
  const view = receipts(db,key,job.id,commandId,target,attempt)
  if (command.action !== 'preempt' ||
      !['received','owner_claimed','dispatched','acknowledged','stop_confirmed'].includes(view.receipts.at(-1)?.status)) return view
  const worker = db.prepare('SELECT facts,control_rev FROM workers WHERE worker_id=? AND attempt_id=?').get(target,attempt)
  if (!worker) return view
  const facts = JSON.parse(worker.facts), p = facts.preempt
  if (p?.commandId !== commandId || (p.ownerHost ?? facts.ownerHost) !== hostname()) return view
  const pid = p.ownerPid ?? facts.ownerPid
  if (!Number.isSafeInteger(pid) || pid <= 0) return view
  try { process.kill(pid,0); return view }
  catch (error) { if (error.code !== 'ESRCH') return view }
  if (!persistOffline) return null // Recheck in a write transaction before recording the transition.

  // Match the peer host's board_receipt transition while holding the board write lock.
  const at = Date.now(), n = view.receipts.at(-1).n + 1
  db.prepare('UPDATE commands SET consumed=1 WHERE command_id=?').run(commandId)
  p.status = 'owner_offline'
  if (Array.isArray(facts.pendingCommands)) facts.pendingCommands = facts.pendingCommands.filter(id => id !== commandId)
  db.prepare("UPDATE workers SET state='unknown',facts=?,as_of=? WHERE worker_id=?").run(JSON.stringify(facts),at,target)
  db.prepare("INSERT INTO command_receipts(command_id,n,at,status) VALUES (?,?,?,'owner_offline')").run(commandId,n,at)
  db.prepare(`INSERT INTO board_events(tree_id,worker_id,attempt_id,control_rev,at,kind,source_key)
    VALUES (?,?,?,?,?,'receipt',?)`).run(treeId,target,attempt,worker.control_rev,at,'receipt/'+commandId+'/'+n)
  return receipts(db,key,job.id,commandId,target,attempt)
}

// Same ingress contract as agent-bridge's boardControl/pinPreempt. The owner may be offline.
function protectPreempt(db, worker, facts, target, commandId, at) {
  const adapter = facts.adapter ?? facts.resumePoint?.adapter
  let preempt = 'unsupported'
  if ((!adapter || ['headless','peer_cancel','dsh'].includes(adapter)) && !['queue','agentapi'].includes(facts.mode)) {
    if (worker.harness === 'dsh' && facts.taskId) preempt = 'dsh'
    if (['codex','antigravity','claude-code'].includes(worker.harness) &&
        ['delegate','consult','review'].includes(facts.mode)) preempt = 'peer_cancel'
  }
  const actions = (facts.capabilities?.supportedActions ?? []).filter(action => action !== 'preempt')
  if (preempt !== 'unsupported') actions.push('preempt')
  facts.capabilities = {...facts.capabilities,supportedActions:actions,preempt}

  const cwd = facts.workspace?.path ?? facts.cwd ?? facts.workspace?.cwd ?? facts.resumePoint?.cwd
  let directory = null
  if (cwd && isAbsolute(cwd)) {
    try { directory = realpathSync.native(cwd) }
    catch (error) { if (error.code !== 'ENOENT') throw error; directory = resolve(cwd) }
    if (process.platform === 'win32') directory = directory.toLowerCase()
  }
  // Prepare even with no known sessions. An incomplete v2 schema cannot accept preempt.
  const claimed = db.prepare("SELECT 1 FROM session_pins WHERE harness=? AND session_id=? AND holder=''")
  const pin = db.prepare(`INSERT INTO session_pins(harness,session_id,holder,reason,at)
    VALUES (?,?,?,'dirty_workspace',?) ON CONFLICT DO NOTHING`)
  for (const id of new Set([directory && 'workspace:'+directory, facts.sessionId, facts.resumePoint?.initSessionId].filter(Boolean))) {
    if (claimed.get(worker.harness,id)) fail('SESSION_CLEANUP_CLAIMED',409)
    pin.run(worker.harness,id,target,at)
  }
  facts.preempt = {commandId,attemptId:worker.attempt_id,directory,stopConfirmed:false,status:'received'}
}

// The caller holds BEGIN IMMEDIATE across scope checks, mailbox writes and preempt protection.
export function submitCommand(db,key,job,issuer,input) {
  const {commandId,targetWorkerId,expectedAttemptId,expectedControlRev,action,payload} = input
  if (!identifier(commandId) || commandId === '.' || commandId === '..' ||
      Object.keys(input).some(key => !commandFields.includes(key))) fail('BOARD_ARGS_INVALID')
  const {principal,treeId,callerWorkerId} = job.boardBinding
  const existing = db.prepare(commandSelect + ' WHERE c.command_id=?').get(commandId)
  if (existing && existing.issuer !== issuer) fail('BOARD_COMMAND_NOT_FOUND',404)
  let json
  if (allowedStates.has(action) && payload && typeof payload === 'object' && !Array.isArray(payload)) {
    const keys = Object.keys(payload)
    if (action === 'queued') {
      if (keys.length === 1 && typeof payload.text === 'string' && payload.text && Buffer.byteLength(payload.text) <= 8192)
        json = JSON.stringify({text:payload.text})
    } else if (keys.length === 0) json = '{}'
  }
  if (existing) {
    if (existing.caller_worker_id !== callerWorkerId || existing.principal !== principal || existing.tree_id !== treeId ||
        (callerWorkerId !== null && existing.parent_worker_id !== callerWorkerId)) fail('BOARD_COMMAND_NOT_FOUND',404)
    if ((targetWorkerId !== existing.target && targetWorkerId !== lanWorkerId(job.id,existing.target)) ||
        expectedAttemptId !== boardHandle(key,'attempt',job.id,existing.expected_attempt_id) ||
        expectedControlRev !== existing.expected_control_rev ||
        action !== existing.action || json !== existing.payload) fail('IDEMPOTENCY_CONFLICT',409)
    return receipts(db,key,job.id,commandId,existing.target,existing.expected_attempt_id)
  }
  if (['completed','cancelled','failed'].includes(job.status)) fail('JOB_FINISHED',409)
  if (!json || !identifier(targetWorkerId) || !identifier(expectedAttemptId) ||
      !Number.isSafeInteger(expectedControlRev) || expectedControlRev < 0) fail('BOARD_ARGS_INVALID')
  let target = targetWorkerId
  if (/^w_[a-f0-9]{16}$/.test(target)) {
    const rows = db.prepare('SELECT worker_id FROM workers WHERE principal=? AND tree_id=?').iterate(principal,treeId)
    for (const {worker_id} of rows) {
      if (lanWorkerId(job.id,worker_id) === targetWorkerId) { target = worker_id; break }
    }
  }
  const worker = db.prepare(`SELECT owner,root_task,attempt_id,control_rev,state,facts,harness,parent_worker_id
    FROM workers WHERE principal=? AND tree_id=? AND worker_id=?`).get(principal,treeId,target)
  if (!worker) fail('BOARD_WORKER_NOT_FOUND',404)
  if (callerWorkerId !== null && worker.parent_worker_id !== callerWorkerId) fail('BOARD_SCOPE_DENIED',403)
  if (boardHandle(key,'attempt',job.id,worker.attempt_id) !== expectedAttemptId) fail('STALE_ATTEMPT',409)
  if (worker.control_rev !== expectedControlRev) fail('STALE_CONTROL_REV',409)
  const facts = JSON.parse(worker.facts)
  const supported = facts.capabilities?.supportedActions
  // The owner receipts unsupported preempt adapters after the entry protection is durable.
  if (action !== 'preempt' && (!Array.isArray(supported) || !supported.includes(action))) fail('ACTION_UNSUPPORTED',409)
  if (!allowedStates.get(action).includes(worker.state)) fail('INVALID_STATE',409)

  const at = Date.now()
  db.prepare(`INSERT INTO commands (command_id,issuer,caller_worker_id,owner,root_task,target,expected_control_rev,
    expected_attempt_id,action,payload,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)`)
    .run(commandId,issuer,callerWorkerId,worker.owner,worker.root_task,target,expectedControlRev,worker.attempt_id,action,json,at)
  const pending = Array.isArray(facts.pendingCommands) ? facts.pendingCommands : []
  pending.push(commandId)
  if (action === 'preempt') {
    facts.pendingCommands = pending
    protectPreempt(db,worker,facts,target,commandId,at)
    db.prepare("UPDATE workers SET control_rev=control_rev+1,state='unknown',facts=? WHERE worker_id=?")
      .run(JSON.stringify(facts),target)
  } else db.prepare(`UPDATE workers SET control_rev=control_rev+1,facts=json_set(facts,'$.pendingCommands',json(?))
    WHERE worker_id=?`).run(JSON.stringify(pending),target)
  db.prepare(`INSERT INTO command_receipts(command_id,n,at,status,code,evidence_ref)
    VALUES (?,1,?,'received',NULL,NULL)`).run(commandId,at)
  db.prepare(`INSERT INTO board_events(tree_id,worker_id,attempt_id,control_rev,at,kind,source_key)
    VALUES (?,?,?,?,?,'command',?)`).run(treeId,target,worker.attempt_id,expectedControlRev+1,at,'command/'+commandId)
  return receipts(db,key,job.id,commandId,target,worker.attempt_id)
}
