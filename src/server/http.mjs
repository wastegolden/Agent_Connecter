import { createReadStream, mkdirSync, writeFileSync } from 'node:fs'
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { Store } from '../store.mjs'
import { clientAuth, pair, digest, machineId, secret, matches } from '../auth.mjs'
import { harnesses, protocolVersion, pluginVersion, fail, targets, workerFile } from '../config.mjs'
import { createLauncher } from '../launcher/index.mjs'

// The Node 24 HTTP ESM namespace also initializes the fetch client (undici).
// The relay listeners only need the server constructor.
const {createServer} = process.getBuiltinModule('http')

async function body(req) {
  let bytes = 0
  const parts = []
  for await (const part of req) {
    if ((bytes += part.length) > 1024*1024) fail('REQUEST_TOO_LARGE', 413)
    parts.push(part)
  }
  const value = JSON.parse(Buffer.concat(parts).toString() || '{}')
  if (!value || Array.isArray(value) || typeof value !== 'object') fail('INVALID_BODY')
  return value
}
function json(res, data, status = 200) {
  res.writeHead(status, {'Content-Type':'application/json', 'Cache-Control':'no-store'})
  res.end(JSON.stringify(data))
}
const dashboard = new URL('./dashboard.html', import.meta.url)

export async function startServer(config, launcherFactory = createLauncher) {
  if (!['server','both'].includes(config.mode)) fail('SERVER_MODE_REQUIRED')
  if (config.lanPort && config.lanPort === config.localPort) fail('PORT_CONFLICT')
  const store = new Store(config.dataDir)
  const board = config.boardStateDir && (await import('../board-reader.mjs')).openBoardReader(config,store.boardHandleKey())
  const jobsDir = join(config.dataDir,'jobs')
  await mkdir(jobsDir, {recursive:true})
  const id = machineId(store.db)
  let sidecarStream, heartbeat = 0, update, closing = false
  const commands = new Map()
  const waiting = new Map()
  const streams = new Set()
  let boardPoll, boardSubscribers = 0
  function publicJob({runId, boardBinding, boardSeq, dispatchClientId, boardPermissions, ...job}, client) {
    if (board && boardBinding && dispatchClientId === client && boardPermissions?.readBoard === true) job.boardAvailable = true
    return job
  }
  function boardJob(jobId, client, permission) {
    const job = store.get(jobId)
    if (job.dispatchClientId !== client || job.boardPermissions?.[permission] !== true) fail('BOARD_SCOPE_DENIED',403)
    if (!job.boardBinding) fail('BOARD_NOT_BOUND',404)
    if (!board) fail('BOARD_UNAVAILABLE',503)
    return job
  }
  function syncBoard() {
    let changes
    try { changes = board.readBoardChanges(store.boardBindings()) }
    catch (error) {
      if (['BOARD_UNAVAILABLE','BOARD_SCHEMA_UNSUPPORTED'].includes(error.code)) return
      throw error
    }
    if (!changes.length) return
    store.change(() => {
      const checkpoint = store.db.prepare("UPDATE jobs SET doc=json_set(doc,'$.boardSeq',?) WHERE id=?")
      const at = Date.now()
      for (const {jobId, seq} of changes) {
        store.appendEvent({type:'board.changed', jobId, at})
        checkpoint.run(seq, jobId)
      }
    })
  }
  const sidecar = {
    connected: () => !!sidecarStream && Date.now()-heartbeat < 30000,
    send(command) {
      if (!sidecar.connected()) fail('TARGET_HARNESS_UNAVAILABLE',409)
      const requestId = randomUUID()
      return new Promise((resolve,reject) => {
        const timer = setTimeout(() => finish(false, 'Sidecar acknowledgement timed out'), 30000)
        function finish(ok,error,code,status) {
          clearTimeout(timer)
          commands.delete(requestId)
          if (ok) resolve()
          else reject(Object.assign(Error(error || 'Sidecar disconnected'),
            {code: code || 'TARGET_HARNESS_UNAVAILABLE', status: status || 409}))
        }
        commands.set(requestId,finish)
        sidecarStream.write('data: '+JSON.stringify({...command, requestId})+'\n\n')
      })
    }
  }
  const launcher = launcherFactory(config,sidecar)
  function capabilities() {
    return { serverMachineId:id, protocolVersion, pluginVersion, projects:Object.keys(config.projects),
      harnesses:harnesses.filter(h => launcher.available(h) || (h==='antigravity' && launcher.available(h,'cli'))),
      antigravityApp: launcher.available('antigravity'), antigravityCli:launcher.available('antigravity','cli') }
  }
  function sse(res) {
    res.writeHead(200, {'Content-Type':'text/event-stream','Cache-Control':'no-store','X-Accel-Buffering':'no'})
    res.write(': connected\n\n')
    streams.add(res)
    const timer = setInterval(() => res.write(': heartbeat\n\n'),15000)
    res.on('close', () => {clearInterval(timer); streams.delete(res)})
  }
  async function dispatch(req, res, client) {
    const key = req.headers['idempotency-key']
    if (typeof key !== 'string' || !key.trim() || key.length>256) fail('IDEMPOTENCY_KEY_REQUIRED')
    const meta = JSON.parse(Buffer.from(req.headers['x-connecter-dispatch'] || '', 'base64url').toString())
    if (!meta || typeof meta !== 'object') fail('INVALID_DISPATCH')
    const {targetHarness,targetProject,targetSessionId,targetModel,reasoningEffort,antigravityMode,approvalMode='plan_first',bundleHash} = meta
    if (approvalMode !== 'plan_first' || (antigravityMode && !['app','cli'].includes(antigravityMode))) fail('INVALID_DISPATCH')
    for (const value of [targetSessionId,targetModel,reasoningEffort])
      if (value !== undefined && (typeof value!=='string' || !value || /[;\x00-\x1f\x7f]/.test(value))) fail('INVALID_DISPATCH')
    if (targetSessionId?.startsWith('-')) fail('INVALID_SESSION_ID')
    if (targetHarness === 'antigravity' && antigravityMode !== 'cli' && (reasoningEffort || (targetSessionId && targetModel)))
      fail('UNSUPPORTED_SESSION_OPTION', 400)
    if (!/^[a-f0-9]{64}$/.test(bundleHash)) fail('BUNDLE_HASH_REQUIRED')
    const spec = {targetHarness,targetProject,targetSessionId,targetModel,reasoningEffort,antigravityMode,approvalMode,bundleHash}
    const signature = digest(JSON.stringify(spec))
    const existing = store.existing(client,key,signature)
    if (existing) { req.resume(); return json(res,publicJob(existing, client)) }
    targets(spec,capabilities())
    if (!launcher.available(targetHarness,antigravityMode)) fail('TARGET_HARNESS_UNAVAILABLE',409)
    const job = {id:randomUUID(), runId:randomUUID(), ...spec, status:'queued', createdAt:Date.now()}
    const dir = join(jobsDir,job.id)
    const {unpackBundle} = await import('../packer/index.mjs')
    await unpackBundle(req,dir,bundleHash)
    const token = secret()
    let persisted = false
    try {
      await writeFile(workerFile(config,job.id,job.runId), JSON.stringify({jobId:job.id,runId:job.runId,token}), {mode:0o600})
      const prior = store.change(() => {
        const cached = store.existing(client,key,signature)
        if (cached) return cached
        store.create(job,digest(token),client,key,signature)
        job.status = 'launching'
        store.save(job)
      })
      if (prior) return json(res,publicJob(prior, client))
      persisted = true
      await launcher.launch(job,dir)
      return json(res,publicJob(store.get(job.id), client),201)
    } catch (error) {
      if (persisted) store.change(() => {
        const current = store.get(job.id)
        current.status = 'failed'
        current.error = error.code || 'LAUNCH_FAILED'
        store.save(current)
      })
      throw error
    } finally {
      if (!persisted) await rm(dir,{force:true,recursive:true})
    }
  }

  async function respond(res, jobId, input) {
    const hasWaiter = waiting.has(jobId)
    const dir = join(jobsDir,jobId)
    const decision = store.change(() => {
      const recorded = store.respond(jobId,input)
      const decisionsDir = join(dir,'decisions')
      mkdirSync(decisionsDir,{recursive:true})
      const ref = recorded.proposalId || recorded.questionId
      writeFileSync(join(decisionsDir,'decision-'+recorded.seq+'.md'), '# '+recorded.action+'\n\n'+ref+'\n\n'+recorded.message+'\n')
      return recorded
    })
    const job = store.get(jobId)
    if (job.pendingSeq === decision.seq && job.status !== 'cancelled') {
      let result
      try { result = await launcher.wake(job,dir,hasWaiter) }
      catch { result = 'needs_resume' }
      if (result === 'needs_resume') store.change(() => {
        const latest = store.get(jobId)
        if (latest.pendingSeq === decision.seq) {latest.status='needs_resume'; store.save(latest)}
      })
    }
    json(res,decision)
  }

  function waitDecision(res,jobId,seconds) {
    if (!Number.isFinite(seconds) || seconds < 0) fail('INVALID_TIMEOUT')
    const timer = setTimeout(() => finish(null), Math.min(seconds,55)*1000)
    waiting.set(jobId,(waiting.get(jobId)||0)+1)
    function cleanup() {
      clearTimeout(timer)
      store.off('changed',check)
      res.off('close',cleanup)
      const count = waiting.get(jobId)-1
      if (count) waiting.set(jobId,count)
      else waiting.delete(jobId)
    }
    function finish(decision,finished=false) {cleanup(); json(res,{decision,finished})}
    function check() {
      const job = store.get(jobId)
      const decision = store.decision(job)
      const finished = ['completed','failed','cancelled'].includes(job.status)
      if (decision || finished) finish(decision,finished)
    }
    res.once('close',cleanup)
    store.on('changed',check)
    check()
  }

  async function local(req,res,path) {
    const post = req.method === 'POST'
    if (path === '/local/sidecar/events' && req.method === 'GET') {
      if (req.headers.origin) fail('FORBIDDEN',403)
      if (sidecarStream) fail('SIDECAR_CONNECTED',409)
      sidecarStream = res
      heartbeat = Date.now()
      sse(res)
      res.on('close',() => {sidecarStream=undefined; for (const finish of commands.values()) finish(false)})
      return
    }
    if (path === '/local/sidecar/heartbeat' && post) {
      if (req.headers.origin) fail('FORBIDDEN',403)
      const message = await body(req)
      heartbeat = Date.now()
      if (message.requestId) commands.get(message.requestId)?.(message.ok,message.error,message.code,message.status)
      return json(res,{ok:true})
    }
    const match = /^\/local\/jobs\/([^/]+)\/(register|reports|wait-decision|ack-decision)$/.exec(path)
    if (!match || !post) fail('NOT_FOUND',404)
    const [,jobId,action] = match
    const row = store.db.prepare('SELECT doc,workerHash FROM jobs WHERE id=?').get(jobId)
    const token = req.headers.authorization?.match(/^Bearer ([a-f0-9]{64})$/)?.[1]
    if (!row || !matches(token,row.workerHash) || req.headers['x-run-id'] !== JSON.parse(row.doc).runId)
      fail('WORKER_UNAUTHORIZED',403)
    const input = await body(req)
    if (action === 'register') {
      const job = store.change(()=>store.register(jobId,input,board?.verifyBinding))
      launcher.registered(jobId)
      const dir = join(jobsDir,jobId)
      return json(res,{job:publicJob(job),dir,plan:join(dir,'PLAN.md'),context:join(dir,'CONTEXT'),
        ...(board && !job.boardBinding ? {boardProofTitle:board.proofTitle(job)} : {}),
        decision:store.decision(job)})
    }
    if (action === 'wait-decision') return waitDecision(res,jobId,input.seconds ?? 50)
    if (action === 'ack-decision') {
      const job = store.change(()=>store.ack(jobId,input.seq))
      launcher.registered(jobId)
      return json(res,publicJob(job))
    }
    if (typeof input.text !== 'string' || !input.text.trim()) fail('REPORT_TEXT_REQUIRED')
    const report = store.change(()=>store.report(jobId,input))
    return json(res,report,201)
  }

  async function lan(req,res,path) {
    const get = req.method==='GET', post = req.method==='POST'
    if (get && path==='/') {
      res.writeHead(200,{
        'Content-Type':'text/html; charset=utf-8',
        'Referrer-Policy':'no-referrer',
        'X-Content-Type-Options':'nosniff',
        'X-Frame-Options':'DENY',
        'Content-Security-Policy':"default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'"
      })
      return res.end(await readFile(dashboard))
    }
    if (get && path==='/health') return json(res,{ok:true,serverMachineId:id,protocolVersion,pluginVersion})
    if (!path.startsWith('/api/')) fail('NOT_FOUND',404)
    if (post && path==='/api/pair') {
      const input = await body(req)
      const result = store.change(()=>pair(store.db,input))
      if (!result) fail('PAIR_DENIED',403)
      return json(res,result)
    }
    const client = clientAuth(store.db,req.headers.authorization)
    if (req.headers['x-server-machine-id'] && req.headers['x-server-machine-id']!==id) fail('MACHINE_ID_MISMATCH',409)
    if (req.headers['x-protocol-version'] && req.headers['x-protocol-version']!==String(protocolVersion)) fail('VERSION_MISMATCH',409)
    if (req.headers['x-plugin-version'] && req.headers['x-plugin-version'].split('.')[0]!==pluginVersion.split('.')[0]) fail('VERSION_MISMATCH',409)
    if (get && path==='/api/capabilities') return json(res,capabilities())
    if (get && path==='/api/sessions') {
      const qs = new URL(req.url, 'http://localhost').searchParams
      const harness = qs.get('harness') || undefined
      const activeOnly = qs.get('activeOnly') === 'true'
      if (harness && !harnesses.includes(harness)) fail('HARNESS_UNKNOWN')
      const {listSessions} = await import('../packer/index.mjs')
      return json(res, await listSessions({ harness, activeOnly, home: config.sourceHome, tempDir: config.previewDir }))
    }
    if (post && path==='/api/sessions/extract') {
      const input = await body(req)
      if (!harnesses.includes(input.harness)) fail('HARNESS_UNKNOWN')
      if (input.origin !== undefined && !['app', 'cli'].includes(input.origin)) fail('INVALID_ARGUMENTS')
      const {extractSession} = await import('../packer/index.mjs')
      return json(res, await extractSession({ ...input, home: config.sourceHome, tempDir: config.previewDir }))
    }
    if (get && path==='/api/jobs') return json(res,store.jobs().map(job => publicJob(job, client)))
    if (post && path==='/api/jobs') return dispatch(req,res,client)
    if (get && path==='/api/events') {
      const rawCursor = req.headers['last-event-id']
      let cursor = rawCursor === 'latest' ? 0 : Number(rawCursor || 0)
      if (!Number.isSafeInteger(cursor) || cursor < 0) fail('INVALID_CURSOR')
      if (board) {
        syncBoard()
        if (++boardSubscribers === 1) boardPoll = setInterval(() => {
          try { syncBoard() }
          catch (error) { console.error('Board poll failed', error.code) }
        }, 5000)
        res.on('close', () => { if (--boardSubscribers === 0) clearInterval(boardPoll) })
      }
      if (rawCursor === 'latest') cursor = store.eventWindow().latest
      sse(res)
      function deliver() {
        if (closing || res.destroyed) return
        if (!store.db.prepare('SELECT 1 FROM clients WHERE id=?').get(client)) return res.end()
        if (res.writableNeedDrain) return
        const {first, latest} = store.eventWindow()
        if (cursor === latest) return
        const replayFrom = first === null ? latest : first - 1
        if (cursor < replayFrom || cursor > latest) {
          // Announce the gap, then replay every surviving event in this client's scope.
          cursor = replayFrom
          if (!res.write('id: '+cursor+'\nevent: reset_required\ndata: {"reason":"CURSOR_EXPIRED"}\n\n')) return
        }
        for (const event of store.events(cursor, client)) {
          cursor = event.id
          const type = event.type === 'board.changed' ? 'event: board.changed\n' : ''
          if (!res.write('id: '+cursor+'\n'+type+'data: '+JSON.stringify(event)+'\n\n')) return
        }
        cursor = Math.max(cursor, latest)
      }
      // Revocation may be issued by a separate CLI process.
      const poll = setInterval(deliver,5000)
      store.on('changed',deliver)
      res.on('drain',deliver)
      res.on('close',()=>{clearInterval(poll);store.off('changed',deliver)})
      return deliver()
    }
    const boardRoute = /^\/api\/jobs\/([^/]+)\/board(\/commands(?:\/([^/]+))?)?$/.exec(path)
    if (boardRoute && (get && (!boardRoute[2] || boardRoute[3]) || post && boardRoute[2] === '/commands')) {
      const job = boardJob(boardRoute[1],client,post ? 'steerBoard' : 'readBoard')
      if (post) {
        const input = await body(req)
        const currentClient = clientAuth(store.db,req.headers.authorization)
        const current = boardJob(job.id,currentClient,'steerBoard')
        return json(res,board.submitCommand(current,currentClient,input),202)
      }
      if (boardRoute[3]) {
        let commandId
        try { commandId = decodeURIComponent(boardRoute[3]) } catch { fail('BOARD_ARGS_INVALID') }
        return json(res,board.commandStatus(job,client,commandId))
      }
      return json(res,board.readJobBoard(job))
    }
    const match = /^\/api\/jobs\/([^/]+)(\/respond)?$/.exec(path)
    if (match && get && !match[2]) {
      const history = store.history(match[1])
      history.job = publicJob(history.job, client)
      return json(res,history)
    }
    if (match && post && match[2] === '/respond') return respond(res,match[1],await body(req))
    if (get && config.serveUpdates && ['/api/update/manifest','/api/update/bundle'].includes(path)) {
      update ??= import('./updater.mjs').then(({createUpdate})=>createUpdate(config)).catch(error=>{update=undefined;throw error})
      const {manifest,bundlePath} = await update
      if (path.endsWith('manifest')) return json(res,manifest)
      res.writeHead(200,{'Content-Type':'application/gzip'})
      const stream = createReadStream(bundlePath)
      stream.on('error',e=>res.destroy(e))
      res.on('close',()=>stream.destroy())
      return stream.pipe(res)
    }
    fail('NOT_FOUND',404)
  }

  function listen(handler) {
    return createServer(async (req,res) => {
      res.setHeader('X-Protocol-Version',protocolVersion)
      res.setHeader('X-Plugin-Version',pluginVersion)
      res.setHeader('X-Server-Machine-Id',id)
      try { await handler(req,res,req.url.split('?')[0]) }
      catch (error) {
        if (res.destroyed || res.headersSent) return res.destroy()
        const status = error.status || (error instanceof SyntaxError ? 400 : 500)
        json(res,{error:error.status ? error.code : status===400?'INVALID_JSON':'INTERNAL_ERROR'},status)
        if (status===500) console.error(error)
      }
    })
  }
  const lanServer = listen(lan), localServer = listen(local)
  async function close() {
    if (closing) return
    closing = true
    clearInterval(boardPoll)
    for (const res of streams) res.end()
    launcher.close()
    await Promise.all([lanServer,localServer].map(s => new Promise(resolve => {
      s.close(resolve)
      s.closeAllConnections()
    })))
    store.db.close()
  }
  try {
    localServer.listen(config.localPort,'127.0.0.1')
    await once(localServer,'listening')
    lanServer.listen(config.lanPort,config.lanHost || '0.0.0.0')
    await once(lanServer,'listening')
  } catch (error) { await close(); throw error }
  return {store,lanServer,localServer,close}
}
