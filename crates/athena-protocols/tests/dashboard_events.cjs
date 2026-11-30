const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

// Run the embedded event handler against the IDs actually present in the page.
function fixture() {
  const html = readFileSync(join(__dirname, '../src/dashboard.html'), 'utf8');
  const element = () => ({
    childNodes: [], dataset: {}, attributes: {}, listeners: {},
    appendChild(child) { this.childNodes.push(child); },
    setAttribute(key, value) { this.attributes[key] = value; },
    addEventListener(key, listener) { this.listeners[key] = listener; },
    classList: { toggle() { this.collapsed = !this.collapsed; return this.collapsed; } },
  });
  const ids = new Map([...html.matchAll(/\bid="([\w-]+)"/g)].map(m => [m[1], element()]));
  const document = { documentElement: element(), getElementById: id => ids.get(id),
    createElement: element, createTextNode: textContent => ({ textContent }) };
  const page = vm.createContext({ document, localStorage: { getItem() {}, setItem() {} } });
  vm.runInContext(html.match(/<script>([\s\S]*?)<\/script>/)[1], page);
  return { ids, page };
}

test('interleaved sessions with the same call ID update only their own cards', () => {
  const { ids, page } = fixture();
  for (const [session_id, name] of [['first', 'read'], ['second', 'edit']]) {
    page.handleEvent({ type: 'stream_delta', session_id, delta: { type: 'tool_call', id: 'call', name, args: {} } });
    page.handleEvent({ type: 'tool_started', session_id, call_id: 'call', tool_name: name });
  }
  const cards = ids.get('stream').childNodes;
  assert.equal(cards.length, 2);
  const [first, second] = cards.map(card => card.childNodes[0]);
  first.listeners.click();
  page.handleEvent({ type: 'tool_completed', session_id: 'second', call_id: 'call', tool_name: 'edit', duration_ms: 8, is_error: true });
  page.handleEvent({ type: 'tool_completed', session_id: 'first', call_id: 'call', tool_name: 'read', duration_ms: 3, is_error: false });
  assert.equal(first.childNodes[0].textContent, '✓ read');
  assert.equal(second.childNodes[0].textContent, '✗ edit');
  assert.equal(first.attributes['aria-expanded'], 'false');
  assert.equal(vm.runInContext('toolCards.size', page), 0);
});

test('usage renders measured cached tokens and clearing the stream forgets pending cards', () => {
  const { ids, page } = fixture();
  page.handleEvent({ type: 'stream_delta', delta: { type: 'usage', input_tokens: 8, cached_input_tokens: 2, cost_usd: 0.25 } });
  assert.equal(ids.get('cached-tok').textContent, 2);
  assert.equal(ids.get('cache-pct').textContent, '25.0%');
  assert.equal(ids.get('cost').textContent, '$0.25000');
  page.handleEvent({ type: 'tool_started', session_id: 's', call_id: '1', tool_name: 'read' });
  page.clearStream();
  assert.equal(vm.runInContext('toolCards.size', page), 0);
});
