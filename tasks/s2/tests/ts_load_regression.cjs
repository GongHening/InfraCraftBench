// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
// node tests/ts_load_regression.cjs /path/to/compiled/load.js
const assert = require('node:assert/strict');
const http = require('node:http');
const {spawn} = require('node:child_process');
const {once} = require('node:events');
const {setTimeout: wait} = require('node:timers/promises');

const calls = 64;
const text = '雪'.repeat(1024);
const seen = new Map();
const server = http.createServer((req, res) => {
  const id = req.headers['x-idd-request-id'];
  const n = (seen.get(id) || 0) + 1;
  seen.set(id, n);
  assert.equal(req.headers['idempotency-key'], id);
  req.resume();
  res.writeHead(200, {'Content-Type':'text/event-stream', 'X-IDD-Stream-Id':id, 'X-IDD-Release':'v1'});
  if (n === 1) {
    const line = Buffer.from('id: 0\ndata: {"choices":[{"delta":{"content":"' + text + '"}}]}\n\n');
    const split = line.indexOf('雪') + 1;
    res.write(line.subarray(0, split));
    setImmediate(() => {
      res.write(line.subarray(split));
      if (id === 'call-0') res.end(); // clean EOF before [DONE] must resume at cursor 0
      else finish(res, id);
    });
  } else {
    assert.equal(id, 'call-0');
    assert.equal(n, 2);
    assert.equal(req.headers['last-event-id'], '0');
    finish(res, id);
  }
});

function finish(res, id) {
  res.end('id: 1\ndata: {"choices":[{"delta":{"content":"' + id + '"},"finish_reason":"stop"}]}\n\n' +
    'data: {"usage":{"prompt_tokens":9007199254740993,"completion_tokens":2,"total_tokens":9007199254740995}}\n\n' +
    'data: [DONE]\n\n');
}

async function main() {
  assert.ok(process.argv[2], 'supply the compiled load.js path');
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const child = spawn(process.execPath, [process.argv[2]], {stdio:['pipe', 'pipe', 'inherit']});
  const closed = once(child, 'close');
  const timeout = setTimeout(() => child.kill(), 15000);
  try {
    const send = obj => child.stdin.write(JSON.stringify(obj) + '\n');
    send({cmd:'connect',config:{base_url:'http://127.0.0.1:' + server.address().port, api_key:'test'}});
    for (let i = 0; i < calls; i++) {
      const id = 'call-' + i;
      send({cmd:'submit', id, at_epoch_ms:Date.now(), args:{request_id:id, idempotency_key:id, stream:true}});
    }
    child.stdin.end('{"cmd":"drain"}\n');
    // Let completions fill the stdout pipe before consuming any of them.
    await wait(300);
    let records = '';
    child.stdout.setEncoding('utf8');
    for await (const data of child.stdout) records += data;
    assert.deepEqual(await closed, [0, null]);
    const frames = records.trimEnd().split('\n').map(line => JSON.parse(line));
    assert.deepEqual(frames.shift(), {result:'connected'});
    assert.deepEqual(frames.pop(), {result:'drained'});
    assert.equal(frames.length, calls);
    assert.equal(seen.size, calls);
    for (const {id, sdk_result:r} of frames) {
      assert.equal(r.result, 'ok');
      assert.equal(r.attempts, id === 'call-0' ? 2 : 1);
      assert.equal(r.value.idempotency_key, id);
      assert.equal(r.value.text, text + id);
      assert.deepEqual(r.value.token_events, [text, id]);
      assert.deepEqual(r.value.usage, {prompt_tokens:'9007199254740993', completion_tokens:'2', total_tokens:'9007199254740995'});
      assert.ok(seen.delete(id), 'unknown or duplicated completion');
    }
    assert.equal(seen.size, 0);
    console.log('Verified ' + calls + ' concurrent completions, resume, UTF-8, int64 and drain order.');
  } finally {
    clearTimeout(timeout);
    if (child.exitCode === null) child.kill();
    server.close();
  }
}
main().catch(error => { console.error(error); process.exitCode = 1; });
