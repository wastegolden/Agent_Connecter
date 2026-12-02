import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { digest, pairingCode, pair } from '../src/auth.mjs'
import { openBoardReader } from '../src/board-reader.mjs'
import { dispatch, remote } from '../src/client/http.mjs'
import { toolService } from '../src/mcp/server.mjs'
import { packPreview } from '../src/packer/index.mjs'
import { startServer } from '../src/server/http.mjs'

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

function producer(dir) {
  const db = new DatabaseSync(join(dir,'board.sqlite'))
  db.exec(`PRAGMA journal_mode=WAL; PRAGMA user_version=1;
    CREATE TABLE workers(worker_id TEXT PRIMARY KEY, tree_id TEXT, principal TEXT, harness TEXT,
      state TEXT, as_of INTEGER, last_host_event_at INTEGER, facts TEXT) STRICT;
    CREATE TABLE board_events(seq INTEGER PRIMARY KEY AUTOINCREMENT, tree_id TEXT, worker_id TEXT,
      at INTEGER, kind TEXT, source_key TEXT) STRICT`)
  return {
    db,
    worker(id=workerId, scope=binding, observation=facts) {
      db.prepare('INSERT INTO workers VALUES (?,?,?,?,?,?,?,?)').run(id,scope.treeId,scope.principal,
        'codex','running',130,125,JSON.stringify(observation))
    },
    event(id=workerId, tree=binding.treeId) {
      db.prepare('INSERT INTO board_events(tree_id,worker_id,at,kind,source_key) VALUES (?,?,?,?,?)')
        .run(tree,id,126,'step','private-source')
    }
  }
}

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(),'connecter-board-'))
  const config = {mode:'both',lanHost:'127.0.0.1',lanPort:0,localPort:0,projects:{demo:root},
    dataDir:join(root,'data'),previewDir:join(root,'preview'),boardStateDir:root}
  const board = producer(root)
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
  return {board,server,config,alice,bob,send,service,worker,root}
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
  const {board,server,config,alice,bob,send,service,worker,root}=await fixture(t)
  const oldHome=process.env.AGENT_CONNECTER_HOME
  process.env.AGENT_CONNECTER_HOME=root
  t.after(()=>{if(oldHome===undefined)delete process.env.AGENT_CONNECTER_HOME;else process.env.AGENT_CONNECTER_HOME=oldHome})
  await writeFile(join(root,'credentials.json'),JSON.stringify(alice))
  const job=await send(alice,'snapshot'), path='/api/jobs/'+job.id+'/board'
  const read=()=>service.call('connecter_board_status',{jobId:job.id})
  const denied=(creds,code,status)=>assert.rejects(remote(creds)(path),{code,status})
  assert.equal(server.store.get(job.id).dispatchClientId,alice.clientId)
  assert.deepEqual(server.store.get(job.id).boardPermissions,{readBoard:true,steerBoard:false})
  await denied(alice,'BOARD_NOT_BOUND',404)
  await denied(bob,'BOARD_SCOPE_DENIED',403)
  for(const invalid of [null,{principal:'  ',treeId:'x'},{principal:'p',treeId:3}])
    await assert.rejects(worker(job,invalid),{code:'INVALID_BOARD_BINDING'})
  await worker(job,binding)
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

test('SSE isolates job and board events, polls a live writer and resumes a disconnected cursor',async t=>{
  const {board,server,alice,bob,send,worker}=await fixture(t)
  const a=await send(alice,'a'), b=await send(bob,'b')
  await worker(a,binding)
  await worker(b,{...binding,principal:'bob'})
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
  for(const allExpired of [false,true]){
    const cursor=allExpired ? store.eventWindow().latest : 1
    if(allExpired) store.db.exec('UPDATE events SET at=0')
    const stream=await subscribe(t,alice,cursor)
    assert.match((await stream.frames.next()).value,/event: reset_required\ndata: {"reason":"CURSOR_EXPIRED"}$/)
    if(!allExpired) {
      const retained=(await stream.frames.next()).value
      assert.ok(retained.includes(job.id))
      assert.ok(retained.startsWith('id: '+store.eventWindow().latest+'\n'))
    }
    store.change(()=>store.save(store.get(job.id)))
    assert.ok((await stream.frames.next()).value.includes(job.id))
    stream.stop.abort()
  }
})

test('scheduled board sync retries a busy relay write without losing its checkpoint',async t=>{
  const {server,alice,board,send,worker,config}=await fixture(t)
  const job=await send(alice,'busy')
  await worker(job,binding)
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
  const job={id:'job',boardBinding:binding}, read=()=>reader.readJobBoard(job)
  assert.throws(read,{code:'BOARD_UNAVAILABLE'})
  const board=producer(root)
  try {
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
  const {digest} = await import('./src/auth.mjs')
  const {setTimeout:delay} = await import('node:timers/promises')
  const {once} = await import('node:events')
  const {config,scenario,binding} = JSON.parse(process.argv[1])
  const server = await startServer(config)
  try {
    const token='a'.repeat(64)
    const job={id:'measured-job',status:'planning',boardBinding:binding}
    server.store.db.prepare('INSERT INTO clients VALUES (?,?,?)').run('owner','measurement',digest(token))
    server.store.change(()=>server.store.create(job,'unused','owner','measure','measure'))
    const disconnected=Promise.withResolvers()
    server.lanServer.on('request',(req,res)=>{
      if(req.url==='/api/events')res.once('close',disconnected.resolve)
    })
    const sample=once(process,'message')
    process.send({port:server.lanServer.address().port,token})
    await sample
    if(scenario==='SSE disconnected')await disconnected.promise
    await delay(1000)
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

test('actual idle server RSS in three scenarios',{timeout:45000},async t=>{
  const measured=[]
  for(const scenario of ['board disabled','board enabled idle','SSE disconnected']){
    const root=await mkdtemp(join(tmpdir(),'connecter-rss-'))
    const config={mode:'server',lanHost:'127.0.0.1',lanPort:0,localPort:0,projects:{},dataDir:join(root,'relay')}
    if(scenario!=='board disabled'){
      config.boardStateDir=root
      const board=producer(root)
      board.worker();board.event();board.db.close()
    }
    const child=spawn(process.execPath,['--input-type=module','--eval','await ('+measureServer.toString()+')()',
      JSON.stringify({config,scenario,binding})],{windowsHide:true,stdio:['ignore','ignore','inherit','ipc']})
    const exit=once(child,'exit')
    try{
      const [{port,token}]=await Promise.race([once(child,'message'),exit.then(([code])=>{throw Error('RSS child exited '+code)})])
      const url='http://127.0.0.1:'+port, headers={Authorization:'Bearer '+token}
      const response=await fetch(url+(config.boardStateDir?'/api/jobs/measured-job/board':'/api/jobs/measured-job'),{headers})
      assert.equal(response.status,200)
      await response.json()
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
