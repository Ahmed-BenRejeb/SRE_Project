// Render a lab slide deck in headless Chromium and screenshot each slide (checks: titles, code
// buttons, JS errors). Needs: the lab on LAB (default http://localhost:8801) and
// chromium --headless=new --remote-debugging-port=9333.
//   node tools/lab/test_deck.mjs <deck-id> <n-slides> [outdir]
const [deck, n, outdir = '/tmp'] = [process.argv[2], +process.argv[3], process.argv[4]];
const LAB = process.env.LAB || 'http://localhost:8801';
const page = (await (await fetch('http://localhost:9333/json/list')).json()).find(t => t.type === 'page');
const ws = new WebSocket(page.webSocketDebuggerUrl); let id = 0; const pend = {}; const logs = [];
ws.onmessage = m => { const d = JSON.parse(m.data); if (d.id && pend[d.id]) { pend[d.id](d); delete pend[d.id]; } if (d.method === 'Runtime.exceptionThrown') logs.push(d.params.exceptionDetails.exception?.description); };
await new Promise(r => ws.onopen = r);
const send = (method, params = {}) => new Promise(r => { const i = ++id; pend[i] = r; ws.send(JSON.stringify({id: i, method, params})); });
const ev = async e => (await send('Runtime.evaluate', {expression: e, awaitPromise: true, returnByValue: true})).result?.result?.value;
const sleep = ms => new Promise(r => setTimeout(r, ms)); const fs = await import('fs');
await send('Runtime.enable'); await send('Emulation.setDeviceMetricsOverride', {width: 1500, height: 1000, deviceScaleFactor: 1, mobile: false});
await send('Page.navigate', {url: `${LAB}/?deck=${deck}`}); await sleep(7000);
for (let i = 0; i < n; i++) {
  await ev(`document.getElementById('sl-canvas').scrollIntoView()`); await sleep(6000);
  console.log('slide', i, await ev(`document.getElementById('sl-title').textContent`), '| code:', await ev(`[...document.querySelectorAll('#sl-code button')].map(b=>b.textContent).join(', ')`));
  const r = await ev(`(() => { const b = document.getElementById('sl-canvas').getBoundingClientRect(); return [b.x + scrollX, b.y + scrollY, b.width, b.height]; })()`);
  const s = await send('Page.captureScreenshot', {format: 'png', clip: {x: r[0], y: r[1], width: r[2], height: r[3], scale: 1}, captureBeyondViewport: true});
  fs.writeFileSync(`${outdir}/${deck}-${i}.png`, Buffer.from(s.result.data, 'base64'));
  await ev(`document.getElementById('sl-next').click()`);
}
console.log(logs.length ? 'ERRORS: ' + logs.join(' | ') : 'no errors'); process.exit(0);
