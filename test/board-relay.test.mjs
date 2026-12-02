import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, readdir, realpath, rm, stat, writeFile } from 'node:fs/promises'
import { hostname, tmpdir } from 'node:os'
import { PassThrough } from 'node:stream'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { digest, pairingCode, pair, revoke } from '../src/auth.mjs'
import { openBoardReader } from '../src/board-reader.mjs'
import { dispatch, events, remote, workerRequest } from '../src/client/http.mjs'
import { toolService } from '../src/mcp/server.mjs'
import { packPreview } from '../src/packer/index.mjs'
import { startServer } from '../src/server/http.mjs'
import { Store } from '../src/store.mjs'

const binding = {principal:'private-principal', treeId:'private-tree'}
const workerId = 'private-worker'
const facts = {
  parkedReason:null, capabilities:{}, cwd:'C:/private-path', workerClaim:'private-claim',
  stderr:'private-error', stdout:'private-output', runId:'private-run', token:'private-token',
  lastVerifiableStep:{kind:'tool_finished', at:123, command:'private-command'},
  workspace:{cwd:'C:/private-path', committedCount:null, stagedCount:2, unstagedCount:1,
    untrackedCount:0, sharedCwdUnknownAuthor:true},
  pendingCommands:[{token:'private-token'}], missingEvidence:['authorship']
}

function producer(dir,version=1) {
  const db = new DatabaseSync(join(dir,'board.sqlite'))
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA user_version=${version}; PRAGMA foreign_keys=ON;
    CREATE TABLE workers(worker_id TEXT PRIMARY KEY, tree_id TEXT NOT NULL, root_task TEXT NOT NULL,
      principal TEXT NOT NULL, parent_worker_id TEXT REFERENCES workers(worker_id), owner TEXT NOT NULL,
      harness TEXT NOT NULL CHECK(harness IN ('codex','claude-code','antigravity','dsh')), attempt_id TEXT,
      control_rev INTEGER NOT NULL CHECK(control_rev>=0), state TEXT NOT NULL
      CHECK(state IN ('ready','running','parking','parked','wake_pending','settled','unknown')),
      as_of INTEGER NOT NULL, last_host_event_at INTEGER, facts TEXT NOT NULL CHECK(json_type(facts)='object')) STRICT;
    CREATE TABLE board_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, tree_id TEXT NOT NULL,
      worker_id TEXT NOT NULL REFERENCES workers(worker_id), attempt_id TEXT, control_rev INTEGER NOT NULL,
      at INTEGER NOT NULL, kind TEXT NOT NULL CHECK(kind IN ('worker','step','workspace','command','receipt','pin')),
      source_key TEXT NOT NULL, UNIQUE(worker_id,source_key)) STRICT`)
  if (version===2) db.exec(`
    CREATE TABLE commands(command_id TEXT PRIMARY KEY, issuer TEXT NOT NULL, caller_worker_id TEXT, owner TEXT NOT NULL,
      root_task TEXT NOT NULL, target TEXT NOT NULL REFERENCES workers(worker_id),
      expected_control_rev INTEGER NOT NULL CHECK(expected_control_rev>=0), expected_attempt_id TEXT NOT NULL,
      action TEXT NOT NULL CHECK(action IN ('queued','hold','preempt','wake')), payload TEXT NOT NULL CHECK(json_type(payload)='object'),
      created_at INTEGER NOT NULL, consumed INTEGER NOT NULL DEFAULT 0 CHECK(consumed IN (0,1))) STRICT;
    CREATE INDEX commands_mailbox ON commands(owner,root_task,target,consumed);
    CREATE TABLE command_receipts(command_id TEXT NOT NULL REFERENCES commands(command_id), n INTEGER NOT NULL CHECK(n>=1),
      at INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('received','owner_claimed','dispatched','queued_for_boundary',
        'acknowledged','stop_confirmed','artifact_preserved','unsupported','owner_offline','unknown')),
      code TEXT, evidence_ref TEXT, PRIMARY KEY(command_id,n)) STRICT;
    CREATE TABLE session_pins(harness TEXT NOT NULL CHECK(harness IN ('codex','claude-code','antigravity','dsh')),
      session_id TEXT NOT NULL, holder TEXT NOT NULL,
      reason TEXT NOT NULL CHECK(reason IN ('parked','dirty_workspace','cleanup_claim','cleaned')),
      at INTEGER NOT NULL, claim TEXT, CHECK((holder='') = (reason IN ('cleanup_claim','cleaned'))),
      PRIMARY KEY(harness,session_id,holder,reason)) STRICT`)
  return {
    db,
    worker(id=workerId, scope=binding, observation=facts, parent=null) {
      db.prepare(`INSERT INTO workers(worker_id,tree_id,root_task,principal,owner,harness,attempt_id,control_rev,
        state,as_of,last_host_event_at,facts,parent_worker_id) VALUES (?,?,'root',?,'owner','codex','attempt-1',0,'running',130,125,?,?)`)
        .run(id,scope.treeId,scope.principal,JSON.stringify(observation),parent)
    },
    event(id=workerId, tree=binding.treeId) {
      db.prepare('INSERT INTO board_events(tree_id,worker_id,control_rev,at,kind,source_key) VALUES (?,?,0,126,?,?)')
        .run(tree,id,'step','private-source-'+db.prepare('SELECT count(*) AS n FROM board_events').get().n)
    }
  }
}

async function fixture(t,version) {
  const root = await mkdtemp(join(tmpdir(),'connecter-board-'))
  const config = {mode:'both',lanHost:'127.0.0.1',lanPort:0,localPort:0,projects:{demo:root},
    dataDir:join(root,'data'),previewDir:join(root,'preview'),boardStateDir:root}
  const board = producer(root,version)
  const server = await startServer(config,()=>({available:()=>true,launch(){},wake(){},registered(){},close(){}}))
  t.after(async()=>{await server.close();board.db.close();await rm(root,{recursive:true,force:true})})
  config.localPort = server.localServer.address().port
  const serverUrl = 'http://127.0.0.1:'+server.lanServer.address().port
  function client(clientName) {
    const db = server.store.db
    return {...pair(db,{code:pairingCode(db),clientName}),serverUrl}
  }
  const alice=client('alice'), bob=client('bob')
  const {bundleHash}=await packPreview({previewDir:config.previewDir,plan:'Observe worker activity.'})
  const send=(creds,key)=>dispatch(config,remote(creds),{targetHarness:'codex',targetProject:'demo',bundleHash,idempotencyKey:key})
  const service=toolService(config)
  const worker=(job,scope)=>service.call('connecter_job_context',{jobId:job.id,runId:server.store.get(job.id).runId,
    harnessSessionId:job.id,pid:process.pid,boardBinding:scope})
  let peerSequence=0
  async function peerRecord(title,{principal,treeId,callerWorkerId=null}) {
    const peerJobId='peer-'+Date.now()+'-'+(++peerSequence).toString(16).padStart(8,'0')
    const dir=join(root,'jobs',peerJobId)
    await mkdir(dir,{recursive:true})
    const chain=callerWorkerId ? ['antigravity','codex','claude-code'] : ['codex','claude-code']
    await writeFile(join(dir,'job.json'),JSON.stringify({jobId:peerJobId,title,chain,
      boardBinding:{principal,treeId,parentWorkerId:callerWorkerId,workerId:peerJobId,owner:callerWorkerId?'delegate-owner':treeId}}))
    return peerJobId
  }
  async function bind(job,scope) {
    const {boardProofTitle}=await worker(job)
    return worker(job,{...scope,peerJobId:await peerRecord(boardProofTitle,scope)})
  }
  return {board,server,config,alice,bob,send,service,worker,bind,peerRecord,root}
}

async function subscribe(t,creds,cursor) {
  const stop = new AbortController()
  const response = await remote(creds)('/api/events',{signal:AbortSignal.any([stop.signal,AbortSignal.timeout(15000)]),
    headers:{'Last-Event-ID':String(cursor)}})
  t.after(()=>stop.abort())
  async function* frames() {
    let buffer=''
    for await(const chunk of response.body.pipeThrough(new TextDecoderStream())) {
      buffer+=chunk
      let end
      while((end=buffer.indexOf('\n\n'))>=0) {
        const frame=buffer.slice(0,end)
        buffer=buffer.slice(end+2)
        if(frame.startsWith('id: '))yield frame
      }
    }
  }
  return {frames:frames(),stop}
}

test('scoped board snapshot and MCP tool during planning and execution without progress reports',async t=>{
  const {board,server,config,alice,bob,send,service,worker,bind,root}=await fixture(t)
  const oldHome=process.env.AGENT_CONNECTER_HOME
  process.env.AGENT_CONNECTER_HOME=root
  t.after(()=>{if(oldHome===undefined)delete process.env.AGENT_CONNECTER_HOME;else process.env.AGENT_CONNECTER_HOME=oldHome})
  await writeFile(join(root,'credentials.json'),JSON.stringify(alice))
  const job=await send(alice,'snapshot'), path='/api/jobs/'+job.id+'/board'
  const read=()=>service.call('connecter_board_status',{jobId:job.id})
  const denied=(creds,code,status)=>assert.rejects(remote(creds)(path),{code,status})
  assert.equal(server.store.get(job.id).dispatchClientId,alice.clientId)
  assert.deepEqual(server.store.get(job.id).boardPermissions,{readBoard:true,steerBoard:true})
  await denied(alice,'BOARD_NOT_BOUND',404)
  await denied(bob,'BOARD_SCOPE_DENIED',403)
  for(const invalid of [null,{principal:'  ',treeId:'x'},{principal:'p',treeId:3}])
    await assert.rejects(worker(job,invalid),{code:'INVALID_BOARD_BINDING'})
  await bind(job,binding)
  await worker(job) // re-registering without a binding preserves it
  const replayed=await send(alice,'snapshot')
  assert.equal(replayed.id,job.id)
  assert.equal(replayed.boardAvailable,true)
  assert.deepEqual((await read()).workers,[])
  await denied(bob,'BOARD_SCOPE_DENIED',403)
  assert.equal((await fetch('http://127.0.0.1:'+config.localPort+path)).status,404)
  assert.equal((await fetch(alice.serverUrl+path)).status,401)
  board.worker()
  board.worker('other-principal',{...binding,principal:'bob'})
  board.worker('other-tree',{...binding,treeId:'other'})
  const expected={id:'w_'+digest(job.id+':'+workerId).slice(0,16),harness:'codex',state:'running',
    parkedReason:null,lastHostEventAt:125,lastVerifiableStep:{kind:'tool_finished',at:123},
    workspace:{observedAt:130,committedCount:null,stagedCount:2,unstagedCount:1,untrackedCount:0,sharedCwdUnknownAuthor:true},
    pendingCommandCount:1,missingEvidence:['authorship']}
  for(const phase of ['planning','executing']){
    assert.equal(server.store.get(job.id).status,phase)
    const snapshot=await read()
    assert.deepEqual(snapshot,{boardProtocolVersion:1,jobId:job.id,asOf:snapshot.asOf,lastHostEventAt:125,workers:[expected]})
    assert.ok(Number.isSafeInteger(snapshot.asOf))
    for(const endpoint of [path,'/api/jobs','/api/jobs/'+job.id]){
      const wire=await (await remote(alice)(endpoint)).text()
      assert.doesNotMatch(wire,/private-|stdout|stderr|workerClaim|"cwd"|"runId"|boardBinding/)
    }
    if(phase==='planning'){
      const args={jobId:job.id,runId:server.store.get(job.id).runId}
      const proposal=await service.call('connecter_submit_report',{...args,kind:'plan_proposal',text:'Ready'})
      const approval=await service.call('connecter_respond',{jobId:job.id,action:'approve',proposalId:proposal.proposalId})
      await service.call('connecter_ack_decision',{...args,seq:approval.seq})
    }
  }
  const stored=server.store.get(job.id)
  stored.boardPermissions.readBoard=false
  server.store.change(()=>server.store.save(stored))
  await denied(alice,'BOARD_SCOPE_DENIED',403)
  assert.equal(server.store.history(job.id).reports.some(r=>r.kind==='progress'),false)
})

test('Board v2 submits scoped commands over LAN and MCP, replays receipts and signals owner updates',async t=>{
  const {board,server,alice,bob,send,bind,service,root}=await fixture(t,2)
  const {db}=board
  const oldHome=process.env.AGENT_CONNECTER_HOME
  process.env.AGENT_CONNECTER_HOME=root
  t.after(()=>{if(oldHome===undefined)delete process.env.AGENT_CONNECTER_HOME;else process.env.AGENT_CONNECTER_HOME=oldHome})
  await writeFile(join(root,'credentials.json'),JSON.stringify(alice))
  const job=await send(alice,'commands'), other=await send(bob,'other')
  const path='/api/jobs/'+job.id+'/board/commands', commandId='steer/1 #%'
  const statusPath=path+'/'+encodeURIComponent(commandId)
  const post=(creds,input)=>remote(creds)(path,{method:'POST',body:JSON.stringify(input)})
  const initial={commandId,targetWorkerId:workerId,expectedAttemptId:'attempt-1',expectedControlRev:0,
    action:'queued',payload:{text:'First instruction'}}
  await assert.rejects(post(alice,initial),{status:404,code:'BOARD_NOT_BOUND'})
  await assert.rejects(remote(alice)(statusPath),{status:404,code:'BOARD_NOT_BOUND'})
  await bind(job,binding)
  await bind(other,{...binding,principal:'other'})
  board.worker(workerId,binding,{...facts,pendingCommands:null,capabilities:{supportedActions:['queued','wake','hold']}})
  board.worker('foreign',{...binding,principal:'other'})
  const [target]=(await service.call('connecter_board_status',{jobId:job.id})).workers
  const [otherTarget]=(await (await remote(bob)('/api/jobs/'+other.id+'/board')).json()).workers
  assert.match(target.attemptId,/^a_[0-9a-f]{32}$/)
  assert.notEqual(otherTarget.attemptId,target.attemptId)
  const input={...initial,targetWorkerId:target.id,expectedAttemptId:target.attemptId,expectedControlRev:target.controlRev}
  assert.equal((await fetch(alice.serverUrl+path,{method:'POST',body:'{}'})).status,401)
  await assert.rejects(post(bob,input),{status:403,code:'BOARD_SCOPE_DENIED'})
  await assert.rejects(remote(bob)(path,{method:'POST',body:'{broken'}),{status:403,code:'BOARD_SCOPE_DENIED'})
  await assert.rejects(remote(bob)(statusPath),{status:403,code:'BOARD_SCOPE_DENIED'})
  await assert.rejects(remote(alice)(statusPath),{status:404,code:'BOARD_COMMAND_NOT_FOUND'})
  for(const [change,code,status] of [
    [{targetWorkerId:'foreign'},'BOARD_WORKER_NOT_FOUND',404],
    [{targetWorkerId:'w_0000000000000000'},'BOARD_WORKER_NOT_FOUND',404],
    [{expectedAttemptId:'old',expectedControlRev:19},'STALE_ATTEMPT',409],
    [{expectedAttemptId:otherTarget.attemptId},'STALE_ATTEMPT',409],
    [{expectedAttemptId:'attempt-1'},'STALE_ATTEMPT',409],
    [{expectedControlRev:19},'STALE_CONTROL_REV',409],
    [{action:'wake',payload:{}},'INVALID_STATE',409],
    [{expectedControlRev:-1},'BOARD_ARGS_INVALID',400],
    [{payload:{text:'😀'.repeat(2049)}},'BOARD_ARGS_INVALID',400],
    [{issuer:bob.clientId},'BOARD_ARGS_INVALID',400]
  ]) await assert.rejects(post(alice,{...input,...change}),{status,code})

  db.exec("CREATE TRIGGER fail_event BEFORE INSERT ON board_events BEGIN SELECT raise(ABORT,'test'); END")
  await assert.rejects(post(alice,input),{status:503,code:'BOARD_UNAVAILABLE'})
  db.exec('DROP TRIGGER fail_event')
  for(const table of ['commands','command_receipts','board_events'])
    assert.equal(db.prepare('SELECT count(*) AS n FROM '+table).get().n,0)
  const response=await post(alice,input)
  assert.equal(response.status,202)
  const received=await response.json(), at=received.receipts[0].at
  assert.deepEqual(received,{commandId,targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    receipts:[{n:1,at,status:'received',code:null,evidenceRef:null}]})
  const row=db.prepare('SELECT * FROM commands').get()
  assert.deepEqual({...row},{command_id:commandId,issuer:alice.clientId,caller_worker_id:null,
    owner:'owner',root_task:'root',target:workerId,expected_control_rev:0,expected_attempt_id:'attempt-1',
    action:'queued',payload:JSON.stringify(input.payload),created_at:at,consumed:0})
  const updated=db.prepare('SELECT control_rev,facts FROM workers WHERE worker_id=?').get(workerId)
  assert.equal(updated.control_rev,1)
  assert.deepEqual(JSON.parse(updated.facts).pendingCommands,[commandId])
  const event=db.prepare('SELECT * FROM board_events').get()
  assert.deepEqual({...event},{seq:1,tree_id:binding.treeId,worker_id:workerId,attempt_id:'attempt-1',
    control_rev:1,at,kind:'command',source_key:'command/'+commandId})
  assert.equal(server.store.history(job.id).decisions.length,0)
  assert.equal(server.store.get(job.id).status,'planning')
  db.prepare("UPDATE workers SET attempt_id='attempt-2' WHERE worker_id=?").run(workerId)
  for (const expectedAttemptId of ['attempt-1',otherTarget.attemptId])
    await assert.rejects(post(alice,{...input,expectedAttemptId}),{status:409,code:'IDEMPOTENCY_CONFLICT'})
  assert.deepEqual(await service.call('connecter_board_command',{jobId:job.id,...input}),received)
  await assert.rejects(post(alice,{...input,payload:{text:'Different'}}),{status:409,code:'IDEMPOTENCY_CONFLICT'})
  assert.equal(db.prepare('SELECT count(*) AS n FROM board_events').get().n,1)
  const getStatus=()=>service.call('connecter_board_command_status',{jobId:job.id,commandId})
  assert.deepEqual(await getStatus(),received)
  const foreignPath='/api/jobs/'+other.id+'/board/commands'
  await assert.rejects(remote(bob)(foreignPath+'/'+encodeURIComponent(commandId)),{status:404,code:'BOARD_COMMAND_NOT_FOUND'})
  await assert.rejects(remote(bob)(foreignPath,{method:'POST',body:JSON.stringify({...input,targetWorkerId:'foreign'})}),
    {status:404,code:'BOARD_COMMAND_NOT_FOUND'})
  const [current]=(await service.call('connecter_board_status',{jobId:job.id})).workers
  const hold=await service.call('connecter_board_command',{jobId:job.id,commandId:'hold-1',targetWorkerId:workerId,
    expectedAttemptId:current.attemptId,expectedControlRev:current.controlRev,action:'hold',payload:{}})
  assert.equal(hold.targetWorkerId,target.id)
  assert.equal(hold.receipts[0].status,'received')
  db.exec('BEGIN IMMEDIATE')
  try {
    assert.deepEqual(await getStatus(),received)
    assert.deepEqual(await service.call('connecter_board_command_status',{jobId:job.id,commandId:'hold-1'}),hold)
  } finally { db.exec('ROLLBACK') }

  // The host can acknowledge a command after the relay job finishes.
  server.store.change(()=>{const j=server.store.get(job.id);j.status='completed';server.store.save(j)})
  const live=await subscribe(t,alice,'latest')
  db.exec('BEGIN IMMEDIATE')
  db.prepare("INSERT INTO command_receipts VALUES (?,2,?,'acknowledged','OK','host/7')").run(commandId,at+1)
  db.prepare("INSERT INTO board_events(tree_id,worker_id,attempt_id,control_rev,at,kind,source_key) VALUES (?,?,?,1,?,'receipt',?)")
    .run(binding.treeId,workerId,row.expected_attempt_id,at+1,'receipt/'+commandId+'/2')
  db.exec('COMMIT')
  const frame=(await live.frames.next()).value
  assert.match(frame,/event: board.changed/)
  assert.ok(frame.includes(job.id))
  assert.ok(!server.store.events(0,bob.clientId).some(e=>e.jobId===job.id))
  live.stop.abort()
  const status=await getStatus()
  assert.deepEqual(status,{...received,receipts:[...received.receipts,
    {n:2,at:at+1,status:'acknowledged',code:'OK',evidenceRef:status.receipts.at(-1).evidenceRef}]})
  assert.match(status.receipts.at(-1).evidenceRef,/^e_[0-9a-f]{32}$/)
  assert.deepEqual(await (await remote(alice)(statusPath)).json(),status)
  for (const phase of ['completed','cancelled','failed']) {
    server.store.change(()=>server.store.save({...server.store.get(job.id),status:phase}))
    assert.deepEqual(await (await post(alice,input)).json(),status)
    assert.deepEqual(await getStatus(),status)
    await assert.rejects(post(alice,{...input,commandId:'new-'+phase,expectedAttemptId:current.attemptId,
      expectedControlRev:2}),{code:'JOB_FINISHED',status:409})
  }
  assert.equal(db.prepare('SELECT count(*) AS n FROM commands').get().n,2)
  server.store.change(()=>{const j=server.store.get(job.id);j.boardPermissions.steerBoard=false;server.store.save(j)})
  await assert.rejects(post(alice,input),{status:403,code:'BOARD_SCOPE_DENIED'})
  assert.deepEqual(await getStatus(),status)
  server.store.change(()=>{const j=server.store.get(job.id);j.boardPermissions.readBoard=false;server.store.save(j)})
  await assert.rejects(getStatus(),{status:403,code:'BOARD_SCOPE_DENIED'})
})

test('registration requires this run’s host record and preserves its direct-child authority',async t=>{
  const {board,server,config,alice,send,worker,peerRecord}=await fixture(t,2)
  const job=await send(alice,'delegate'), other=await send(alice,'other-run')
  const {boardProofTitle:title}=await worker(job)
  const {boardProofTitle:otherTitle}=await worker(other)
  const scope={...binding,callerWorkerId:'delegate'}
  const foreign={principal:'another-principal',treeId:'another-tree'}
  const proof=await peerRecord(title,scope)
  const foreignProof=await peerRecord(otherTitle,foreign)
  const path='/api/jobs/'+job.id+'/board', request=remote(alice)
  for (const claim of [foreign,{...foreign,peerJobId:foreignProof},{...foreign,peerJobId:proof},
    {...scope,callerWorkerId:null,peerJobId:proof}]) {
    await assert.rejects(worker(job,claim),{code:'BOARD_SCOPE_DENIED',status:403})
    await assert.rejects(request(path),{code:'BOARD_NOT_BOUND'})
  }
  await worker(job,{...binding,peerJobId:proof})
  await worker(job)
  const rootProof=await peerRecord(title,binding)
  for (const claim of [foreign,{...binding,callerWorkerId:null},{...binding,peerJobId:rootProof}])
    await assert.rejects(worker(job,claim),{code:'BOARD_SCOPE_DENIED',status:403})
  assert.deepEqual(server.store.get(job.id).boardBinding,scope)

  const steerable={...facts,capabilities:{supportedActions:['hold']}}
  for (const [id,parent] of [['delegate',null],['child','delegate'],['sibling',null],['grandchild','child']])
    board.worker(id,binding,steerable,parent)
  const workers=(await (await request(path)).json()).workers
  assert.deepEqual(workers.map(w=>w.id),['child','delegate'].map(id=>'w_'+digest(job.id+':'+id).slice(0,16)))
  assert.deepEqual(workers.map(w=>w.supportedActions),[['hold'],[]])
  const input={commandId:'delegated',action:'hold',expectedAttemptId:workers[0].attemptId,expectedControlRev:0,payload:{}}
  const post=(targetWorkerId,change={})=>request(path+'/commands',{method:'POST',body:JSON.stringify({...input,targetWorkerId,...change})})
  for (const id of ['delegate','sibling','grandchild','w_'+digest(job.id+':sibling').slice(0,16)])
    await assert.rejects(post(id),{code:'BOARD_SCOPE_DENIED',status:403})
  await assert.rejects(post('child',{action:'queued',payload:{text:'instruction'}}),{code:'ACTION_UNSUPPORTED'})
  await assert.rejects(post('child',{callerWorkerId:null}),{code:'BOARD_ARGS_INVALID'})
  assert.equal(board.db.prepare('SELECT count(*) AS n FROM commands').get().n,0)
  assert.equal((await post(workers[0].id)).status,202)
  assert.equal((await post('child')).status,202)
  assert.deepEqual({...board.db.prepare('SELECT target,caller_worker_id FROM commands').get()},
    {target:'child',caller_worker_id:'delegate'})
  const lookup=()=>request(path+'/commands/delegated')
  assert.equal((await lookup()).status,200)
  board.db.exec("UPDATE workers SET parent_worker_id='sibling' WHERE worker_id='child'")
  await assert.rejects(post('child'),{code:'BOARD_COMMAND_NOT_FOUND'})
  await assert.rejects(lookup(),{code:'BOARD_COMMAND_NOT_FOUND'})
  board.event('sibling')
  const reader=openBoardReader(config)
  assert.deepEqual(reader.readBoardChanges(server.store.boardBindings()),[])
  board.event('delegate')
  assert.deepEqual(reader.readBoardChanges(server.store.boardBindings()).map(row=>({...row})),[{jobId:job.id,seq:3}])
})

test('LAN receipt and replay redact artifact_preserved paths, error codes and the physical attempt',async t=>{
  const {board,root,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'artifact')
  await bind(job,binding)
  const workspace=join(root,'private-worktree'), backup=join(root,'private-backup')
  await mkdir(backup)
  const src=process.env.AGENT_BRIDGE_TEST_SRC
  if (src) {
    const clone=spawn('git',['clone','--quiet','--no-local',process.cwd(),workspace],{windowsHide:true})
    assert.equal((await once(clone,'exit'))[0],0)
  } else await mkdir(workspace)
  await writeFile(join(workspace,'changes.txt'),'preserved changes\n')
  board.worker(workerId,binding,{...facts,workspace:{path:workspace},taskId:'private-task'})
  board.db.exec("UPDATE workers SET harness='dsh',attempt_id='private-physical-attempt'")
  const path='/api/jobs/'+job.id+'/board', request=remote(alice)
  const snapshot=await (await request(path)).json(), [target]=snapshot.workers
  const command={commandId:'artifact',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    expectedControlRev:target.controlRev,action:'preempt',payload:{}}
  const post=()=>request(path+'/commands',{method:'POST',body:JSON.stringify(command)})
  await (await post()).json()
  if (src) {
    const {BoardStore}=await import(pathToFileURL(join(src,'board/store.mjs')))
    const {consumeOwnerCommands}=await import(pathToFileURL(join(src,'board/wake.mjs')))
    const {dispatchPreempt}=await import(pathToFileURL(join(src,'board/preempt.mjs')))
    const host=new BoardStore({stateDir:root})
    try {
      const [claimed]=consumeOwnerCommands(host,'owner')
      await dispatchPreempt(host,claimed,{backupRoot:backup,stop:async()=>({
        acknowledged:true,stopConfirmed:true,evidenceRef:'private-physical-attempt'})})
    } finally {host.close()}
  } else {
    board.db.prepare("INSERT INTO command_receipts VALUES ('artifact',2,?,'artifact_preserved',NULL,?)")
      .run(Date.now(),workspace)
  }
  const artifact=board.db.prepare("SELECT * FROM command_receipts WHERE status='artifact_preserved'").get()
  assert.ok(artifact)
  if (src) {
    assert.equal(await readFile(join(artifact.evidence_ref,'reconstructed','changes.txt'),'utf8'),'preserved changes\n')
    t.diagnostic('Upstream dispatchPreempt preserved the worktree in a verified backup')
  } else assert.equal(artifact.evidence_ref,workspace)
  board.db.prepare("INSERT INTO command_receipts VALUES ('artifact',?,?,'unknown',?,?)")
    .run(artifact.n+1,Date.now(),workspace,backup)
  const status=await (await request(path+'/commands/artifact')).json()
  const preserved=status.receipts.find(r=>r.status==='artifact_preserved')
  assert.match(preserved.evidenceRef,/^e_[0-9a-f]{32}$/)
  assert.equal(status.receipts.at(-1).code,null)
  assert.match(status.receipts.at(-1).evidenceRef,/^e_[0-9a-f]{32}$/)
  assert.deepEqual(await (await post()).json(),status)
  assert.doesNotMatch(JSON.stringify([snapshot,status]),/private-|changes\.txt|connecter-board-/i)
})

test('receipt reads persist owner_offline only for the matching preempt attempt and dead local owner',async t=>{
  const {board,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'offline')
  await bind(job,binding)
  const exited=spawn(process.execPath,['-e',''],{windowsHide:true})
  await once(exited,'exit')
  const dead=exited.pid, host=hostname(), request=remote(alice), path='/api/jobs/'+job.id+'/board'
  for (const claimed of [false,true]) {
    const id='owner-'+claimed
    board.worker(id,binding,{...facts,mode:'delegate',ownerHost:host,ownerPid:process.pid})
    const target=(await (await request(path)).json()).workers.find(w=>w.state==='running')
    const command={commandId:id,targetWorkerId:target.id,expectedAttemptId:target.attemptId,
      expectedControlRev:0,action:'preempt',payload:{}}
    await (await request(path+'/commands',{method:'POST',body:JSON.stringify(command)})).json()
    const db=board.db
    if (claimed) {
      db.prepare("UPDATE workers SET facts=json_set(facts,'$.preempt.ownerHost',?,'$.preempt.ownerPid',?) WHERE worker_id=?")
        .run(host,process.pid,id)
      db.prepare('UPDATE commands SET consumed=1 WHERE command_id=?').run(id)
      db.prepare("INSERT INTO command_receipts VALUES (?,2,?,'owner_claimed',NULL,NULL)").run(id,Date.now())
    }
    const read=async()=>(await request(path+'/commands/'+id)).json()
    const initial=await read()
    assert.equal(initial.receipts.at(-1).status,claimed?'owner_claimed':'received')
    const owner=claimed?'$.preempt':'$'
    const setOwner=db.prepare('UPDATE workers SET facts=json_set(facts,?,?,?,?) WHERE worker_id=?')
    setOwner.run(owner+'.ownerPid',dead,owner+'.ownerHost','another-host',id)
    assert.deepEqual(await read(),initial)
    setOwner.run(owner+'.ownerPid',dead,owner+'.ownerHost',host,id)
    db.prepare("UPDATE workers SET attempt_id='replacement' WHERE worker_id=?").run(id)
    assert.deepEqual(await read(),initial)
    db.prepare("UPDATE workers SET attempt_id='attempt-1' WHERE worker_id=?").run(id)
    db.exec('BEGIN IMMEDIATE')
    try {
      await assert.rejects(read(),{code:'BOARD_UNAVAILABLE',status:503})
      assert.equal(db.prepare("SELECT count(*) AS n FROM command_receipts WHERE status='owner_offline' AND command_id=?").get(id).n,0)
    } finally { db.exec('ROLLBACK') }
    const offline=await read()
    assert.equal(offline.receipts.at(-1).status,'owner_offline')
    assert.deepEqual(await read(),offline)
    assert.equal(db.prepare('SELECT consumed FROM commands WHERE command_id=?').get(id).consumed,1)
    const row=db.prepare('SELECT state,facts FROM workers WHERE worker_id=?').get(id)
    assert.equal(row.state,'unknown')
    assert.equal(JSON.parse(row.facts).preempt.status,'owner_offline')
    assert.ok(!JSON.parse(row.facts).pendingCommands.includes(id))
    assert.equal(db.prepare("SELECT count(*) AS n FROM board_events WHERE kind='receipt' AND worker_id=?").get(id).n,1)
  }
})

test('attempt and evidence handles are scoped by host key, job and type and survive a relay restart',async t=>{
  const {board,server,config,root,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'handles'), request=remote(alice), path='/api/jobs/'+job.id+'/board'
  await bind(job,binding)
  board.worker(workerId,binding,{...facts,capabilities:{supportedActions:['hold']}})
  const [target]=(await (await request(path)).json()).workers
  const command={commandId:'handles',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    expectedControlRev:0,action:'hold',payload:{}}
  await (await request(path+'/commands',{method:'POST',body:JSON.stringify(command)})).json()
  board.db.prepare("INSERT INTO command_receipts VALUES ('handles',2,?,'acknowledged','OK','attempt-1')").run(Date.now())
  const view=await (await request(path+'/commands/handles')).json()
  const attempt=view.expectedAttemptId, evidence=view.receipts[1].evidenceRef
  const publicDigest=digest(JSON.stringify([job.id,'attempt-1'])).slice(0,32)
  assert.equal(attempt,target.attemptId)
  assert.notEqual(attempt.slice(2),publicDigest)
  assert.notEqual(evidence.slice(2),publicDigest)
  assert.notEqual(attempt.slice(2),evidence.slice(2))

  const saved=server.store.get(job.id)
  for (const dataDir of [config.dataDir,join(root,'second-relay')]) {
    const store=new Store(dataDir)
    try {
      const reader=openBoardReader(config,store.boardHandleKey())
      const receipt=reader.commandStatus(saved,alice.clientId,command.commandId)
      if (dataDir===config.dataDir) {
        assert.deepEqual(receipt,view)
        assert.deepEqual(reader.submitCommand(saved,alice.clientId,command),view)
        const otherJob=reader.commandStatus({...saved,id:'other-job'},alice.clientId,command.commandId)
        assert.notEqual(otherJob.expectedAttemptId,attempt)
        assert.notEqual(otherJob.receipts[1].evidenceRef,evidence)
      } else {
        assert.notEqual(receipt.expectedAttemptId,attempt)
        assert.notEqual(receipt.receipts[1].evidenceRef,evidence)
      }
    } finally { store.db.close() }
  }
})

test('receipt GET rechecks the host receipt committed between the read and write transactions',async t=>{
  const {board,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'offline-recheck')
  await bind(job,binding)
  board.worker(workerId,binding,{...facts,mode:'delegate',ownerHost:hostname(),ownerPid:12345})
  const request=remote(alice), path='/api/jobs/'+job.id+'/board'
  const [target]=(await (await request(path)).json()).workers
  const command={commandId:'recheck',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    expectedControlRev:0,action:'preempt',payload:{}}
  await (await request(path+'/commands',{method:'POST',body:JSON.stringify(command)})).json()
  // The first snapshot has already read 'received' when it probes this PID.
  t.mock.method(process,'kill',(pid,signal)=>{
    assert.equal(pid,12345)
    assert.equal(signal,0)
    board.db.prepare("INSERT INTO command_receipts VALUES ('recheck',2,?,'artifact_preserved',NULL,NULL)").run(Date.now())
    throw Object.assign(Error('owner exited'),{code:'ESRCH'})
  })
  const view=await (await request(path+'/commands/recheck')).json()
  assert.deepEqual(view.receipts.map(r=>r.status),['received','artifact_preserved'])
  assert.equal(board.db.prepare("SELECT count(*) AS n FROM board_events WHERE kind='receipt'").get().n,0)
})

test('reopening the relay retires legacy self-asserted bindings and their board notifications',async t=>{
  const {server,config,alice,send,bind}=await fixture(t)
  const legacy=await send(alice,'legacy'), current=await send(alice,'verified')
  await bind(current,binding)
  const store=server.store
  store.change(()=>{
    const job=store.get(legacy.id)
    store.save({...job,boardBinding:binding,boardSeq:100})
    for (const jobId of [legacy.id,current.id]) store.appendEvent({type:'board.changed',jobId,at:Date.now()})
  })
  const reopened=new Store(config.dataDir)
  try {
    assert.equal(reopened.get(legacy.id).boardBinding,undefined)
    assert.equal(reopened.get(legacy.id).boardSeq,undefined)
    assert.deepEqual(reopened.get(current.id).boardBinding,{...binding,callerWorkerId:null})
    assert.deepEqual(reopened.events(0,alice.clientId).filter(e=>e.type==='board.changed').map(e=>e.jobId),[current.id])
  } finally { reopened.db.close() }
  await assert.rejects(remote(alice)('/api/jobs/'+legacy.id+'/board'),{code:'BOARD_NOT_BOUND'})
})

test('a streamed command rechecks the dispatch permission and bearer after the first body chunk',async t=>{
  const {board,server,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'auth')
  await bind(job,binding)
  board.worker(workerId,binding,{...facts,capabilities:{supportedActions:['hold']}})
  const path='/api/jobs/'+job.id+'/board', [target]=(await (await remote(alice)(path)).json()).workers
  for (const revokeToken of [false,true]) {
    const body=new PassThrough(), part=Promise.withResolvers()
    server.lanServer.once('request',req=>req.once('data',part.resolve))
    const response=fetch(alice.serverUrl+path+'/commands',{method:'POST',body,duplex:'half',
      headers:{Authorization:'Bearer '+alice.token},signal:AbortSignal.timeout(5000)})
    body.write('{')
    await part.promise
    if (revokeToken) revoke(server.store.db,'alice')
    else server.store.change(()=>{
      const j=server.store.get(job.id)
      j.boardPermissions.steerBoard=false
      server.store.save(j)
    })
    body.end(JSON.stringify({commandId:'pending-upload',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
      expectedControlRev:0,action:'hold',payload:{}}).slice(1))
    const result=await response
    assert.equal(result.status,revokeToken?401:403)
    assert.equal((await result.json()).error,revokeToken?'UNAUTHORIZED':'BOARD_SCOPE_DENIED')
    assert.equal(board.db.prepare('SELECT count(*) AS n FROM commands').get().n,0)
    if (!revokeToken) server.store.change(()=>{
      const j=server.store.get(job.id)
      j.boardPermissions.steerBoard=true
      server.store.save(j)
    })
  }
})

test('SSE routes normal job transitions to the dispatcher with board reads disabled, including legacy dispatches',async t=>{
  const {server,config,alice,bob,send,bind,service}=await fixture(t)
  const job=await send(alice,'retained-legacy'), unowned=await send(alice,'pruned-legacy')
  await bind(job,binding)
  const store=server.store
  store.change(()=>{
    store.db.prepare("UPDATE jobs SET doc=json_remove(doc,'$.dispatchClientId','$.boardPermissions') WHERE id IN (?,?)")
      .run(job.id,unowned.id)
    store.db.prepare('DELETE FROM dedupe WHERE job=?').run(unowned.id)
  })
  const reopened=new Store(config.dataDir)
  try {
    assert.equal(reopened.get(job.id).dispatchClientId,alice.clientId)
    assert.equal(reopened.get(unowned.id).dispatchClientId,undefined)
  } finally { reopened.db.close() }
  const cursor=store.eventWindow().latest
  // Exercise both a missing legacy permission and an explicit board opt-out.
  const args={jobId:job.id,runId:store.get(job.id).runId}, request=remote(alice)
  const q=await service.call('connecter_submit_report',{...args,kind:'needs_input',text:'Choose a path'})
  const decide=async body=>(await request('/api/jobs/'+job.id+'/respond',{method:'POST',body:JSON.stringify(body)})).json()
  const reply=await decide({action:'reply',questionId:q.questionId,message:'Continue'})
  await service.call('connecter_ack_decision',{...args,seq:reply.seq})
  store.change(()=>{
    const j=store.get(job.id)
    j.boardPermissions={readBoard:false,steerBoard:false}
    store.save(j)
    store.appendEvent({type:'board.changed',jobId:job.id,at:Date.now()})
  })
  const proposal=await service.call('connecter_submit_report',{...args,kind:'plan_proposal',text:'Ready'})
  const approve=await decide({action:'approve',proposalId:proposal.proposalId})
  await service.call('connecter_ack_decision',{...args,seq:approve.seq})
  await service.call('connecter_submit_report',{...args,kind:'completed',text:'Done'})
  const stream=await subscribe(t,alice,cursor), seen=[]
  for await (const frame of stream.frames) {
    assert.ok(frame.includes(job.id))
    assert.doesNotMatch(frame,/board.changed/)
    const event=JSON.parse(frame.match(/^data: (.+)$/m)[1])
    seen.push(event.status)
    if (event.status==='completed') break
  }
  assert.ok(seen.includes('needs_input'))
  assert.ok(seen.includes('awaiting_approval'))
  assert.deepEqual(store.events(0,bob.clientId),[])
  assert.ok(!store.events(0,alice.clientId).some(e=>e.jobId===unowned.id))
})

test('a local owner assignment restores a pending legacy approval after dedupe expiry',async t=>{
  const {server,config,root,alice,bob,send,worker,service}=await fixture(t)
  const job=await send(alice,'orphan'), finished=await send(alice,'finished-orphan')
  await worker(job)
  const store=server.store
  const {proposalId}=await service.call('connecter_submit_report',{jobId:job.id,runId:store.get(job.id).runId,
    kind:'plan_proposal',text:'Waiting for approval'})
  store.change(()=>{
    store.db.prepare("UPDATE jobs SET doc=json_set(doc,'$.status','completed') WHERE id=?").run(finished.id)
    store.db.exec("UPDATE jobs SET doc=json_remove(doc,'$.dispatchClientId','$.boardPermissions'); UPDATE dedupe SET at=0")
  })
  // main prunes the previous dispatches on the next create.
  await send(bob,'prune')
  assert.equal(store.db.prepare('SELECT count(*) AS n FROM dedupe WHERE job IN (?,?)').get(job.id,finished.id).n,0)
  assert.ok(!store.events(0,alice.clientId).some(e=>e.jobId===job.id))
  assert.ok(!store.events(0,bob.clientId).some(e=>e.jobId===job.id))
  assert.throws(()=>store.assignLegacyOwner(job.id,'unknown-client'),{code:'CLIENT_UNKNOWN'})
  assert.throws(()=>store.assignLegacyOwner(finished.id,alice.clientId),{code:'JOB_FINISHED'})
  const cursor=store.eventWindow().latest
  await writeFile(join(root,'config.json'),JSON.stringify(config))
  const out=execFileSync(process.execPath,['bin/connecter-cli.mjs','assign-legacy-owner','--job',job.id,'--client',alice.clientId],
    {env:{...process.env,AGENT_CONNECTER_HOME:root},encoding:'utf8',windowsHide:true})
  assert.deepEqual(JSON.parse(out),{jobId:job.id,dispatchClientId:alice.clientId})
  const stream=await subscribe(t,alice,cursor)
  const frame=(await stream.frames.next()).value
  assert.ok(frame.includes(job.id) && frame.includes(proposalId) && frame.includes('awaiting_approval'))
  stream.stop.abort()
  assert.deepEqual(store.events(cursor,bob.clientId),[])
  assert.throws(()=>store.assignLegacyOwner(job.id,bob.clientId),{code:'JOB_OWNERSHIP_CONFLICT'})
  assert.equal(store.get(job.id).boardPermissions,undefined)
  await assert.rejects(remote(alice)('/api/jobs/'+job.id+'/board'),{code:'BOARD_SCOPE_DENIED'})
  assert.equal(store.get(finished.id).dispatchClientId,undefined)
})

test('LAN preempt pins workspace and sessions at receipt, and rolls back on cleanup conflict or incomplete schema',async t=>{
  const {board,root,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'preempt')
  await bind(job,binding)
  const db=board.db, session='current-session', init='init-session'
  const original={...facts,mode:'delegate',workspace:{path:root},sessionId:session,resumePoint:{initSessionId:init},
    capabilities:{observe:true,supportedActions:['hold']},pendingCommands:['previous']}
  board.worker(workerId,binding,original)
  const [target]=(await (await remote(alice)('/api/jobs/'+job.id+'/board')).json()).workers
  const input={commandId:'preempt-ingress',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    expectedControlRev:0,action:'preempt',payload:{}}
  const submit=(command=input)=>remote(alice)('/api/jobs/'+job.id+'/board/commands',{method:'POST',body:JSON.stringify(command)})
  const row=()=>db.prepare('SELECT state,control_rev,facts FROM workers WHERE worker_id=?').get(workerId)
  const before=row()
  // The final pin conflicts after earlier pins have been inserted in the same entry transaction.
  db.prepare("INSERT INTO session_pins VALUES ('codex',?,'','cleanup_claim',1,'cleanup-token')").run(init)
  assert.throws(()=>db.prepare("INSERT INTO session_pins VALUES ('other',?,'','cleanup_claim',1,NULL)").run(init),
    /CHECK constraint failed/)
  await assert.rejects(submit(),{code:'SESSION_CLEANUP_CLAIMED',status:409})
  assert.deepEqual(row(),before)
  assert.equal(db.prepare('SELECT count(*) AS n FROM session_pins').get().n,1)
  for (const table of ['commands','command_receipts','board_events'])
    assert.equal(db.prepare('SELECT count(*) AS n FROM '+table).get().n,0)
  const unsupported={...input,commandId:'preempt-queue',targetWorkerId:'queue'}
  board.worker('queue',binding,{mode:'queue',capabilities:{supportedActions:['hold','preempt']}})
  db.exec('ALTER TABLE session_pins RENAME TO saved_pins')
  await assert.rejects(submit(),{code:'BOARD_UNAVAILABLE',status:503})
  await assert.rejects(submit(unsupported),{code:'BOARD_UNAVAILABLE',status:503})
  assert.deepEqual(row(),before)
  db.exec("ALTER TABLE saved_pins RENAME TO session_pins; DELETE FROM session_pins WHERE holder=''")
  db.exec("CREATE TRIGGER fail_receipt BEFORE INSERT ON command_receipts BEGIN SELECT raise(ABORT,'fixture'); END")
  await assert.rejects(submit(),{code:'BOARD_UNAVAILABLE',status:503})
  assert.deepEqual(row(),before)
  assert.equal(db.prepare('SELECT count(*) AS n FROM session_pins').get().n,0)
  db.exec('DROP TRIGGER fail_receipt')

  const response=await submit(), view=await response.json()
  assert.equal(response.status,202)
  const [{status,at}]=view.receipts
  assert.equal(status,'received')
  assert.equal(db.prepare('SELECT consumed FROM commands').get().consumed,0)
  const native=await realpath(root), directory=process.platform==='win32' ? native.toLowerCase() : native
  const ids=['workspace:'+directory,session,init].sort()
  const pins=db.prepare('SELECT harness,session_id,holder,reason,at FROM session_pins ORDER BY session_id').all()
  assert.deepEqual(pins.map(p=>({...p})),ids.map(session_id=>({harness:'codex',session_id,holder:workerId,reason:'dirty_workspace',at})))
  const updated=row()
  assert.equal(updated.state,'unknown')
  assert.equal(updated.control_rev,1)
  assert.deepEqual(JSON.parse(updated.facts),{...original,pendingCommands:['previous',input.commandId],
    capabilities:{observe:true,supportedActions:['hold','preempt'],preempt:'peer_cancel'},
    preempt:{commandId:input.commandId,attemptId:'attempt-1',directory,stopConfirmed:false,status:'received'}})
  assert.deepEqual(await (await submit()).json(),view)
  assert.deepEqual(row(),updated)
  for (const id of ids) {
    const claim=db.prepare(`INSERT INTO session_pins SELECT 'codex',?,'','cleanup_claim',?,'cleanup-token'
      WHERE NOT EXISTS (SELECT 1 FROM session_pins WHERE harness='codex' AND session_id=?)`).run(id,at+1,id)
    assert.equal(claim.changes,0)
  }
  // Run the actual consumer checks too when the upstream source checkout is available.
  if (process.env.AGENT_BRIDGE_TEST_SRC) {
    const src=process.env.AGENT_BRIDGE_TEST_SRC
    const {BoardStore}=await import(pathToFileURL(join(src,'board','store.mjs')))
    const {isSessionPinned,tryClaimSessionCleanup}=await import(pathToFileURL(join(src,'board','commands.mjs')))
    const {assertWorkspaceAvailable}=await import(pathToFileURL(join(src,'board','preempt.mjs')))
    const store=new BoardStore({stateDir:root})
    try {
      for (const sessionId of ids) {
        const scope={harness:'codex',sessionId}
        assert.equal(isSessionPinned(store,scope),true)
        assert.deepEqual(tryClaimSessionCleanup(store,scope),{claimed:false,reasons:['dirty_workspace']})
      }
      assert.throws(()=>assertWorkspaceAvailable(store,join(root,'subdir'),'restart'),{code:'WORKSPACE_PINNED'})
    } finally { store.close() }
    t.diagnostic('Upstream session cleanup and overlapping workspace admission both rejected')
  }
  assert.equal((await submit(unsupported)).status,202)
  const queue=db.prepare("SELECT state,facts FROM workers WHERE worker_id='queue'").get()
  assert.equal(queue.state,'unknown')
  assert.deepEqual(JSON.parse(queue.facts).capabilities,{supportedActions:['hold'],preempt:'unsupported'})
  assert.equal(JSON.parse(queue.facts).preempt.directory,null)
})

test('SSE isolates job and board events, polls a live writer and resumes a disconnected cursor',async t=>{
  const {board,server,alice,bob,send,bind}=await fixture(t)
  const a=await send(alice,'a'), b=await send(bob,'b')
  await bind(a,binding)
  await bind(b,{...binding,principal:'bob'})
  board.worker()
  board.worker('bob-worker',{...binding,principal:'bob'})
  board.event('bob-worker')
  const live=await subscribe(t,alice,'latest')
  board.event()
  const next=(await live.frames.next()).value
  assert.match(next,/event: board.changed\n/)
  assert.ok(next.includes(a.id))
  assert.doesNotMatch(next,/private-|runId|stdout|workerClaim|"cwd"/)
  const cursor=Number(next.match(/^id: (\d+)/)[1])
  live.stop.abort()
  board.event()
  server.store.change(()=>server.store.save(server.store.get(b.id)))
  const replay=await subscribe(t,alice,cursor)
  const update=(await replay.frames.next()).value
  assert.match(update,/event: board.changed/)
  assert.ok(update.includes(a.id))
  replay.stop.abort()
  const bobStream=await subscribe(t,bob,0)
  server.store.change(()=>{const j=server.store.get(b.id);j.status='executing';server.store.save(j)})
  let sawChange=false
  for await(const frame of bobStream.frames){
    assert.ok(frame.includes(b.id))
    assert.ok(!frame.includes(a.id))
    if(frame.includes('event: board.changed'))sawChange=true
    if(frame.includes('"status":"executing"'))break
  }
  assert.ok(sawChange)
})

test('expired cursors reset and replay retained owner events after 500 events or 24 hours',async t=>{
  const {server,alice,bob,send}=await fixture(t)
  const job=await send(alice,'window'), store=server.store
  const other=await send(bob,'other')
  store.change(()=>{for(let i=0;i<501;i++)store.save(store.get(other.id));store.save(store.get(job.id))})
  for(const situation of ['too old','ahead','all expired']){
    if(situation==='all expired') store.db.exec('UPDATE events SET at=0')
    const {first,latest}=store.eventWindow()
    const cursor=situation==='ahead'?latest+100:1
    const stream=events(await remote(alice)('/api/events',{headers:{'Last-Event-ID':String(cursor)},
      signal:AbortSignal.timeout(10000)}))
    const reset=(await stream.next()).value
    assert.deepEqual(reset,{type:'reset_required',reason:'CURSOR_EXPIRED',id:first===null?latest:first-1})
    await stream.return()
    const reconnect=await subscribe(t,alice,reset.id)
    if(first===null)store.change(()=>store.save(store.get(job.id)))
    const retained=(await reconnect.frames.next()).value
    assert.ok(retained.includes(job.id))
    assert.doesNotMatch(retained,/reset_required/)
    reconnect.stop.abort()
  }
})

test('a real board writer lock returns a retryable 503 promptly and leaves loopback responsive',async t=>{
  const {board,server,config,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'lock-board')
  await bind(job,binding)
  board.worker(workerId,binding,{...facts,capabilities:{supportedActions:['hold']}})
  const path='/api/jobs/'+job.id+'/board', request=remote(alice)
  const [target]=(await (await request(path)).json()).workers
  const command={commandId:'locked',targetWorkerId:target.id,expectedAttemptId:target.attemptId,
    expectedControlRev:0,action:'hold',payload:{}}
  const post=()=>request(path+'/commands',{method:'POST',body:JSON.stringify(command)})
  const lock=new DatabaseSync(join(config.boardStateDir,'board.sqlite'))
  try {
    lock.exec('BEGIN IMMEDIATE')
    const start=performance.now()
    await Promise.all([
      assert.rejects(post(),{code:'BOARD_UNAVAILABLE',status:503}),
      workerRequest(config,'wait-decision',{jobId:job.id,runId:server.store.get(job.id).runId,seconds:0})
    ])
    const elapsed=performance.now()-start
    assert.ok(elapsed<1500,'locked board and loopback responses took '+elapsed+' ms')
    t.diagnostic('Locked board 503 and loopback reply: '+elapsed.toFixed(0)+' ms')
    assert.equal(board.db.prepare('SELECT count(*) AS n FROM commands').get().n,0)
  } finally {lock.close()}
  assert.equal((await post()).status,202)
})

test('LAN snapshots project the four host parking reasons',async t=>{
  const {board,alice,send,bind}=await fixture(t,2)
  const job=await send(alice,'parked')
  await bind(job,binding)
  const reasons=['approval','dependency','hold','instruction']
  for (const reason of reasons) board.worker(reason,binding,{...facts,parkedReason:reason})
  board.db.exec("UPDATE workers SET state='parked',attempt_id=NULL")
  const snapshot=await (await remote(alice)('/api/jobs/'+job.id+'/board')).json()
  assert.deepEqual(snapshot.workers.map(w=>[w.state,w.parkedReason,w.attemptId]),reasons.map(r=>['parked',r,null]))
})

test('scheduled board sync retries a busy relay write without losing its checkpoint',async t=>{
  const {server,alice,board,send,bind,config}=await fixture(t)
  const job=await send(alice,'busy')
  await bind(job,binding)
  board.worker()
  const callbacks=[]
  const interval=globalThis.setInterval
  t.mock.method(globalThis,'setInterval',(fn,ms,...args)=>{
    if(ms===5000) callbacks.push(fn)
    return interval(fn,ms,...args)
  })
  const stream=await subscribe(t,alice,'latest')
  board.event()
  const lock=new DatabaseSync(join(config.dataDir,'relay.sqlite'))
  server.store.db.exec('PRAGMA busy_timeout=1')
  try{
    lock.exec('BEGIN IMMEDIATE')
    const log=t.mock.method(console,'error',()=>{})
    for(const poll of callbacks)poll()
    assert.equal(log.mock.callCount(),1)
    assert.equal(server.store.get(job.id).boardSeq,undefined)
    lock.exec('ROLLBACK')
    for(const poll of callbacks)poll()
    assert.match((await stream.frames.next()).value,/event: board.changed/)
    assert.equal(server.store.get(job.id).boardSeq,1)
  }finally{lock.close();stream.stop.abort()}
})

test('reader opens existing WAL only and rejects unsupported schemas without modifying them',async t=>{
  const root=await mkdtemp(join(tmpdir(),'connecter-schema-'))
  t.after(()=>rm(root,{recursive:true,force:true}))
  const reader=openBoardReader({boardStateDir:root})
  const job={id:'job',boardBinding:{...binding,callerWorkerId:null}}, read=()=>reader.readJobBoard(job)
  assert.throws(read,{code:'BOARD_UNAVAILABLE'})
  assert.throws(()=>reader.submitCommand(job,'client',{}),{code:'BOARD_UNAVAILABLE'})
  await assert.rejects(stat(join(root,'board.sqlite')),{code:'ENOENT'})
  const board=producer(root)
  try {
    assert.throws(()=>reader.submitCommand(job,'client',{}),{code:'BOARD_SCHEMA_UNSUPPORTED'})
    assert.throws(()=>reader.commandStatus(job,'client','missing'),{code:'BOARD_SCHEMA_UNSUPPORTED'})
    assert.equal(board.db.prepare('PRAGMA user_version').get().user_version,1)
    board.worker(workerId,binding,{...facts,parkedReason:{stdout:'private-output'},
      missingEvidence:[facts.token,{cwd:facts.cwd}],workspace:{committedCount:{runId:facts.runId}},
      lastVerifiableStep:{kind:facts.cwd,at:facts.token}})
    board.db.exec('PRAGMA user_version=2')
    assert.doesNotMatch(JSON.stringify(read()),/private-|stdout|workerClaim|"cwd"|"runId"/)
    for(const version of [0,3]){
      board.db.exec('PRAGMA user_version='+version)
      assert.throws(read,{code:'BOARD_SCHEMA_UNSUPPORTED'})
      assert.equal(board.db.prepare('PRAGMA user_version').get().user_version,version)
    }
    board.db.exec('PRAGMA user_version=1; PRAGMA journal_mode=DELETE')
    assert.throws(read,{code:'BOARD_UNAVAILABLE'})
    assert.equal(board.db.prepare('PRAGMA journal_mode').get().journal_mode,'delete')
  }finally{board.db.close()}
})

// Runs in a fresh Node process, without the test runner or the measuring client.
async function measureServer() {
  const {startServer} = await import('./src/server/http.mjs')
  const {digest,machineId} = await import('./src/auth.mjs')
  const {setTimeout:delay} = await import('node:timers/promises')
  const {once} = await import('node:events')
  const {config,scenario,binding} = JSON.parse(process.argv[1])
  const server = await startServer(config)
  try {
    const token='a'.repeat(64)
    const job={id:'measured-job',status:'planning',boardBinding:{...binding,callerWorkerId:null}}
    server.store.db.prepare('INSERT INTO clients VALUES (?,?,?)').run('owner','measurement',digest(token))
    const dispatched=scenario==='dispatch + registration + SSE disconnected'
    if (!dispatched) server.store.change(()=>server.store.create(job,'unused','owner','measure','measure'))
    const disconnected=Promise.withResolvers()
    const sidecarClosed=Promise.withResolvers()
    server.lanServer.on('request',(req,res)=>{
      if(req.url==='/api/events')res.once('close',disconnected.resolve)
    })
    server.localServer.on('request',(req,res)=>{
      if(req.url==='/local/sidecar/events')res.once('close',sidecarClosed.resolve)
    })
    const sample=once(process,'message')
    process.send({port:server.lanServer.address().port,localPort:server.localServer.address().port,
      serverMachineId:machineId(server.store.db),token})
    await sample
    if(scenario==='SSE disconnected' || dispatched)await disconnected.promise
    if(dispatched)await sidecarClosed.promise
    // Allow the dispatch connections' keep-alive timers and normal idle GC to run.
    await delay(dispatched?10000:1000)
    const samples=[]
    for(let i=0;i<3;i++){
      samples.push(process.memoryUsage().rss / (1024*1024))
      await delay(250)
    }
    process.send({samples})
  }finally{
    await server.close()
    process.disconnect()
  }
}

test('actual idle server RSS before and after dispatch, registration and disconnect',{timeout:60000},async t=>{
  const measured=[]
  for(const scenario of ['board disabled','board enabled idle','SSE disconnected','dispatch + registration + SSE disconnected']){
    const root=await mkdtemp(join(tmpdir(),'connecter-rss-'))
    const config={mode:'server',lanHost:'127.0.0.1',lanPort:0,localPort:0,projects:{demo:root},
      dataDir:join(root,'relay'),previewDir:join(root,'previews')}
    if(scenario!=='board disabled'){
      config.boardStateDir=root
      const board=producer(root)
      board.worker();board.event();board.db.close()
    }
    const child=spawn(process.execPath,['--input-type=module','--eval','await ('+measureServer.toString()+')()',
      JSON.stringify({config,scenario,binding})],{windowsHide:true,stdio:['ignore','ignore','inherit','ipc']})
    const exit=once(child,'exit')
    try{
      const [{port,localPort,serverMachineId,token}]=await Promise.race([once(child,'message'),exit.then(([code])=>{throw Error('RSS child exited '+code)})])
      const url='http://127.0.0.1:'+port, headers={Authorization:'Bearer '+token}
      if(scenario==='dispatch + registration + SSE disconnected'){
        const request=remote({serverUrl:url,serverMachineId,token})
        const signal=AbortSignal.timeout(15000)
        const local='http://127.0.0.1:'+localPort+'/local/sidecar/'
        const sidecar=events(await fetch(local+'events',{signal}))
        const {bundleHash}=await packPreview({previewDir:config.previewDir,plan:'Measure the warmed relay.'})
        const launch=dispatch(config,request,{bundleHash,targetProject:'demo',targetHarness:'antigravity',idempotencyKey:'rss'})
        const command=(await sidecar.next()).value
        assert.ok(command.pointer.includes('PROMPT.md'))
        const ack=await fetch(local+'heartbeat',{method:'POST',body:JSON.stringify({requestId:command.requestId,ok:true}),signal})
        assert.equal(ack.status,200)
        await ack.json()
        const job=await launch
        assert.equal(job.status,'launching')
        const dir=join(config.dataDir,'jobs',job.id)
        const file=(await readdir(dir)).find(name=>name.startsWith('worker-'))
        const {runId}=JSON.parse(await readFile(join(dir,file),'utf8'))
        const stream=events(await request('/api/events',{headers:{'Last-Event-ID':'latest'},signal}))
        const registration=await workerRequest({...config,localPort},'register',{jobId:job.id,runId,harnessSessionId:'rss',pid:process.pid})
        assert.equal(registration.job.status,'planning')
        const event=(await stream.next()).value
        assert.equal(event.jobId,job.id)
        assert.equal(event.status,'planning')
        await stream.return()
        await sidecar.return()
      } else {
        const response=await fetch(url+(config.boardStateDir?'/api/jobs/measured-job/board':'/api/jobs/measured-job'),{headers})
        assert.equal(response.status,200)
        await response.json()
      }
      if(scenario==='SSE disconnected'){
        const stop=new AbortController()
        const stream=await fetch(url+'/api/events',{headers,signal:stop.signal})
        const reader=stream.body.getReader(), decoder=new TextDecoder()
        let frames=''
        while(!frames.includes('event: board.changed'))frames+=decoder.decode((await reader.read()).value)
        stop.abort()
        reader.releaseLock()
      }
      const result=once(child,'message')
      child.send('sample')
      const [{samples}]=await result
      assert.equal((await exit)[0],0)
      const rss=Math.max(...samples)
      t.diagnostic(scenario+' RSS: '+rss.toFixed(2)+' MiB ('+process.platform+', '+process.version+')')
      measured.push({scenario,rss})
    }finally{
      if(child.exitCode===null && child.signalCode===null){child.kill();await exit}
      await rm(root,{recursive:true,force:true})
    }
  }
  assert.deepEqual(measured.filter(r=>r.rss>60),[],'idle RSS exceeded 60 MiB')
})
