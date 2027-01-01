// Node 22+, run after building the service and production UI.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { copyFile, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'

const host = '127.0.0.1'
const fixture = name => new URL(name, import.meta.url)
const json = path => readFile(path, 'utf8').then(JSON.parse)
const timeout = () => AbortSignal.timeout(10000)

async function freePort() {
  const server = createServer().listen(0, host)
  await once(server, 'listening')
  const { port } = server.address()
  server.close()
  await once(server, 'close')
  return port
}

async function websocket(base, instance) {
  const ws = new WebSocket(base.replace('http:', 'ws:') + '/ws')
  const signal = timeout()
  try {
    await once(ws, 'open', { signal })
    const replies = {}
    await new Promise((resolve, reject) => {
      signal.onabort = () => reject(Error('WS replies missing: ' + Object.keys(replies)))
      ws.onmessage = ({data}) => {
        if (typeof data !== 'string') return
        const msg = JSON.parse(data)
        if (msg.type === 'version' || msg.type === 'pong') replies[msg.type] = msg
        if (replies.version && replies.pong) resolve()
      }
      ws.send(JSON.stringify({ action: 'version', instance_id: 'fixture-peer' }))
      ws.send(JSON.stringify({ action: 'ping' }))
    })
    assert.equal(replies.version.instance_id, instance)
    return replies
  } finally {
    ws.close()
  }
}

async function mcp(base) {
  const headers = { 'Content-Type': 'application/json', Accept: 'application/json, text/event-stream' }
  let seq = 0
  async function rpc(method, params, notify = false) {
    const id = notify ? undefined : ++seq
    const response = await fetch(base + '/mcp', {
      method: 'POST', headers, signal: timeout(),
      body: JSON.stringify({ jsonrpc: '2.0', method, params, id }),
    })
    assert.equal(response.status, notify ? 202 : 200, method)
    if (notify) return
    if (method === 'initialize') {
      const session = response.headers.get('mcp-session-id')
      assert.ok(session)
      headers['Mcp-Session-Id'] = session
    }
    const data = (await response.text()).split(/\r?\n/).find(line => /^data:\s*\{/.test(line))
    assert.ok(data, method)
    const msg = JSON.parse(data.slice(5))
    assert.equal(msg.id, id)
    if (method === 'prompts/get' && params.name === 'missing') {
      assert.equal(msg.error?.code, -32602)
      assert.equal(msg.error.message, 'Unknown prompt: missing')
      return
    }
    assert.ok(msg.result, method)
    return msg.result
  }
  const init = await rpc('initialize', {
    protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'baseline', version: '1' },
  })
  await rpc('notifications/initialized', {}, true)
  const { tools } = await rpc('tools/list', {})
  const { prompts } = await rpc('prompts/list', {})
  for (const prompt of prompts) {
    const { messages } = await rpc('prompts/get', { name: prompt.name })
    assert.deepEqual(prompt.arguments, [])
    const source = prompt.name === 'serial_usage_guide'
      ? '../../crates/devicerack/src/usage.md'
      : '../../crates/devicerack/src/script-guide.md'
    const expected = await readFile(fixture(source), 'utf8')
    assert.equal(messages[0]?.content?.text?.replaceAll('\r\n', '\n'), expected.replaceAll('\r\n', '\n'))
  }
  await rpc('prompts/get', { name: 'missing' })
  // Discovery and dispatch are independent. A hidden legacy alias is still callable.
  const alias = await rpc('tools/call', { name: 'serial_list_scripts', arguments: {} })
  assert.ok(!alias.isError)
  assert.ok(!tools.some(tool => tool.name === 'serial_list_scripts'))
  const name = 'list_my_leases'
  const call = await rpc('tools/call', { name, arguments: {} })
  assert.ok(!call.isError)
  {
    await eventDuring(base, 'lease_changed', async () => {
      const result = await rpc('tools/call', {
        name: 'acquire_lease', arguments: { topology: 'fixture-topology' },
      })
      assert.ok(!result.isError)
    })
    const leases = async () => (await fetch(base + '/api/leases', { signal: timeout() })).json()
    const active = await leases()
    assert.equal(active.length, 1)
    assert.ok(active[0].id)
    await eventDuring(base, 'lease_changed', async () => {
      const result = await rpc('tools/call', {
        name: 'release_lease', arguments: { lease_id: active[0].id },
      })
      assert.ok(!result.isError)
    })
    assert.deepEqual(await leases(), [])
  }
  const end = await fetch(base + '/mcp', { method: 'DELETE', headers, signal: timeout() })
  assert.ok(end.ok)
  return {
    server: init.serverInfo, protocol: init.protocolVersion,
    tools: tools.map(t => t.name).sort(), prompts: prompts.map(p => p.name).sort(),
    name, call, deleteStatus: end.status,
  }
}

async function eventDuring(base, name, operation) {
  const stream = await fetch(base + '/api/events', { signal: timeout() })
  assert.equal(stream.status, 200)
  const reader = stream.body.pipeThrough(new TextDecoderStream()).getReader()
  try {
    const value = await operation()
    let buffer = ''
    while (!buffer.includes('\n\n')) {
      const part = await reader.read()
      assert.ok(!part.done)
      buffer += part.value.replaceAll('\r', '')
    }
    const event = buffer.split('\n\n')[0]
    assert.equal(event, 'event: ' + name + '\ndata: 1')
    return { value, event }
  } finally {
    await reader.cancel()
  }
}

async function topology(base, dir) {
  const url = base + '/api/topologies'
  const get = async () => (await fetch(url, { signal: timeout() })).json()
  const [legacy] = await get()
  const devices = await json(join(dir, 'devices.json'))
  assert.equal(devices.length, 1)
  const [device] = devices
  assert.ok(device.id)
  assert.equal(device.channels[0].port, 'fixture-serial')
  assert.equal(legacy.members.length, 1)
  assert.equal(legacy.members[0].device, device.id)
  const { value: row, event } = await eventDuring(base, 'topo_changed', async () => {
    const created = await fetch(url, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: 'second' }), signal: timeout(),
    })
    assert.equal(created.status, 201)
    return created.json()
  })
  assert.ok(row.id && (await get()).some(t => t.id === row.id))
  return { migrated: { ...legacy, members: [{ ...legacy.members[0], device: '<device>' }] },
    created: { ...row, id: '<new>', created_at: '<time>', updated_at: '<time>' },
    status: 201, event }
}

async function rackSettings(base, dir, instance, port) {
  const url = base + '/api/settings'
  const { lease, ...initial } = await (await fetch(url, { signal: timeout() })).json()
  assert.deepEqual(initial, {
    instance_id: instance, ws_host: host, ws_port: port, telnet_port: 0,
    enable_scripting: false, script_log_to_disk: false,
  })
  for (const on of [true, false]) {
    const response = await fetch(url, {
      method: 'PUT', headers: { 'Content-Type': 'application/json' }, signal: timeout(),
      body: JSON.stringify({ script_log_to_disk: on, instance_id: 'ignored' }),
    })
    assert.equal(response.status, 200)
    const expected = { ...initial, script_log_to_disk: on }
    assert.deepEqual(await response.json(), { ...expected, lease })
    assert.deepEqual(await json(join(dir, 'settings.json')), expected)
  }
}

async function capture(name) {
  const dir = await mkdtemp(join(tmpdir(), 'split-baseline-'))
  let child
  try {
    const port = await freePort()
    const base = 'http://' + host + ':' + port
    const instance = 'fixture-' + name
    await writeFile(join(dir, 'settings.json'), JSON.stringify({
      instance_id: instance, ws_host: host, ws_port: port, telnet_port: 0,
    }))
    await copyFile(fixture('legacy-topologies.json'), join(dir, 'topologies.json'))
    const bin = resolve(process.env.SPLIT_BIN_DIR || join(process.env.CARGO_TARGET_DIR || 'target', 'debug'),
      name + (process.platform === 'win32' ? '.exe' : ''))
    const args = []
    child = spawn(bin, args, { windowsHide: true, stdio: ['ignore', 'ignore', 'inherit'],
      env: { ...process.env, SERIAL_STUDIO_CONFIG_DIR: dir } })
    await once(child, 'spawn')
    for (let i = 0; ; i++) {
      assert.equal(child.exitCode, null, name + ' exited during startup')
      const home = await fetch(base, { signal: timeout() }).catch(() => null)
      if (home) {
        assert.match(await home.text(), /<script[^>]+src=/)
        break
      }
      if (i >= 100) throw Error(name + ' startup timed out')
      await delay(100)
    }
    console.log('Checking', name)
    const ws = await websocket(base, instance)
    const ports = await fetch(base + '/api/ports', { signal: timeout() })
    assert.ok(Array.isArray(await ports.json()))
    await rackSettings(base, dir, instance, port)
    const http = { topology: await topology(base, dir) }
    return { ws, portsStatus: ports.status, mcp: await mcp(base), ...http }
  } finally {
    if (child?.pid && child.exitCode === null && child.signalCode === null) {
      const exit = once(child, 'exit', { signal: timeout() })
      child.kill()
      await exit
    }
    await rm(dir, { recursive: true, force: true, maxRetries: 3 })
  }
}

const snapshot = { dr: await capture('devicerack') }
if (process.argv.includes('--record')) {
  await writeFile(fixture('contracts.json'), JSON.stringify(snapshot, null, 2) + '\n')
} else {
  const expected = await json(fixture('contracts.json'))
  assert.deepEqual(snapshot, expected)
  console.log('devicerack contracts match')
}
