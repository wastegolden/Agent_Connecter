import { digest } from './auth.mjs'
import { fail } from './config.mjs'

const allowedStates = new Map([
  ['queued',['ready','running']], ['hold',['ready','running']],
  ['preempt',['running','parking']], ['wake',['parked']]
])
export const boardActions = [...allowedStates.keys()]
export const lanWorkerId = (jobId, workerId) => 'w_' + digest(jobId + ':' + workerId).slice(0,16)
const commandFields = ['commandId','targetWorkerId','expectedControlRev','expectedAttemptId','action','payload']
const identifier = value => typeof value === 'string' && value.length > 0 && value.isWellFormed() && !value.includes('\0')
const commandSelect = `SELECT c.command_id, c.target, c.expected_attempt_id, c.expected_control_rev, c.issuer,
  c.caller_worker_id, c.action, c.payload, w.principal, w.tree_id
  FROM commands c JOIN workers w ON w.worker_id=c.target`

function receipts(db,jobId,commandId,target,expectedAttemptId) {
  return {commandId,targetWorkerId:lanWorkerId(jobId,target),expectedAttemptId,
    receipts:db.prepare(`SELECT n,at,status,code,evidence_ref AS evidenceRef
      FROM command_receipts WHERE command_id=? ORDER BY n`).all(commandId)}
}

export function commandStatus(db,job,issuer,commandId) {
  const {principal,treeId} = job.boardBinding
  const command = db.prepare(commandSelect + ' WHERE c.command_id=? AND c.issuer=? AND w.principal=? AND w.tree_id=?')
    .get(commandId,issuer,principal,treeId)
  if (!command) fail('BOARD_COMMAND_NOT_FOUND',404)
  return receipts(db,job.id,commandId,command.target,command.expected_attempt_id)
}

// The caller holds BEGIN IMMEDIATE across the preconditions and all four writes.
export function submitCommand(db,job,issuer,input) {
  const {commandId,targetWorkerId,expectedAttemptId,expectedControlRev,action,payload} = input
  if (!identifier(commandId) || commandId === '.' || commandId === '..' ||
      Object.keys(input).some(key => !commandFields.includes(key))) fail('BOARD_ARGS_INVALID')
  const {principal,treeId} = job.boardBinding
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
    if (existing.caller_worker_id !== null || existing.principal !== principal || existing.tree_id !== treeId ||
        (targetWorkerId !== existing.target && targetWorkerId !== lanWorkerId(job.id,existing.target)) ||
        expectedAttemptId !== existing.expected_attempt_id || expectedControlRev !== existing.expected_control_rev ||
        action !== existing.action || json !== existing.payload) fail('IDEMPOTENCY_CONFLICT',409)
    return receipts(db,job.id,commandId,existing.target,expectedAttemptId)
  }
  if (!json || !identifier(targetWorkerId) || !identifier(expectedAttemptId) ||
      !Number.isSafeInteger(expectedControlRev) || expectedControlRev < 0) fail('BOARD_ARGS_INVALID')
  let target = targetWorkerId
  if (/^w_[a-f0-9]{16}$/.test(target)) {
    const rows = db.prepare('SELECT worker_id FROM workers WHERE principal=? AND tree_id=?').iterate(principal,treeId)
    for (const {worker_id} of rows) {
      if (lanWorkerId(job.id,worker_id) === targetWorkerId) { target = worker_id; break }
    }
  }
  const worker = db.prepare(`SELECT owner,root_task,attempt_id,control_rev,state,facts
    FROM workers WHERE principal=? AND tree_id=? AND worker_id=?`).get(principal,treeId,target)
  if (!worker) fail('BOARD_WORKER_NOT_FOUND',404)
  if (worker.attempt_id !== expectedAttemptId) fail('STALE_ATTEMPT',409)
  if (worker.control_rev !== expectedControlRev) fail('STALE_CONTROL_REV',409)
  const facts = JSON.parse(worker.facts)
  const supported = facts.capabilities?.supportedActions
  if (!Array.isArray(supported) || !supported.includes(action)) fail('ACTION_UNSUPPORTED',409)
  if (!allowedStates.get(action).includes(worker.state)) fail('INVALID_STATE',409)

  const at = Date.now()
  db.prepare(`INSERT INTO commands (command_id,issuer,caller_worker_id,owner,root_task,target,expected_control_rev,
    expected_attempt_id,action,payload,created_at) VALUES (?,?,NULL,?,?,?,?,?,?,?,?)`)
    .run(commandId,issuer,worker.owner,worker.root_task,target,expectedControlRev,expectedAttemptId,action,json,at)
  const pending = Array.isArray(facts.pendingCommands) ? facts.pendingCommands : []
  pending.push(commandId)
  db.prepare(`UPDATE workers SET control_rev=control_rev+1,facts=json_set(facts,'$.pendingCommands',json(?))
    WHERE worker_id=?`).run(JSON.stringify(pending),target)
  db.prepare(`INSERT INTO command_receipts(command_id,n,at,status,code,evidence_ref)
    VALUES (?,1,?,'received',NULL,NULL)`).run(commandId,at)
  db.prepare(`INSERT INTO board_events(tree_id,worker_id,attempt_id,control_rev,at,kind,source_key)
    VALUES (?,?,?,?,?,'command',?)`).run(treeId,target,expectedAttemptId,expectedControlRev+1,at,'command/'+commandId)
  return receipts(db,job.id,commandId,target,expectedAttemptId)
}
