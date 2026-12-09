// La prueba del ejemplar de la consola: el problema que da Rust (tests/ui_api.rs, el mismo texto) se decodifica, y la
// unión estrecha params por condición (lo comprueba tsc; esto lo ejecuta node).
//
//     node ts/test.ts                      (Node 24 quita los tipos)
//     tsc --noEmit -p ts                   (comprueba los tipos)

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { CONDITIONS } from './conditions.ts';
import { decode, type Problem } from './problem.ts';

const fromRust = JSON.parse(
  '{"type":"urn:metalake:condition:SEQUENCE_OUT_OF_RANGE",' +
    '"detail":"sequence out of range: table demo.t, seq 999999, stable 4, value 999999",' +
    '"instance":"0123456789abcdef0123456789abcdef","condition":"SEQUENCE_OUT_OF_RANGE",' +
    '"params":{"table":"demo.t","seq":"999999","stable":"4","value":"999999"},' +
    '"sqlstate":"22023","kind":"usage","retry":"never","class":"condition",' +
    '"frames":[{"object":"REF","value":"main","site":"crates/metalake-client/src/follow.rs:121"}],' +
    '"site":"tests/comun/mod.rs:15","causes":[]}',
) as unknown;

/** What the console shows: by condition, with its typed parameters (a narrowing tsc checks). */
function headline(p: Problem): string {
  switch (p.condition) {
    case 'SEQUENCE_OUT_OF_RANGE':
      return `${p.params.table} has no commit past ${p.params.stable}`;
    case 'TABLE_NOT_FOUND':
    case 'TABLE_NOT_FOUND.AT_STATEMENT_START':
      return `no table ${p.params.table} on ${p.params.ref}`;
    default:
      return p.detail;
  }
}

const e = decode(400, fromRust);
assert.ok(e, 'the problem decodes');
assert.equal(e.message, 'sequence out of range: table demo.t, seq 999999, stable 4, value 999999');
assert.equal(e.problem.kind, 'usage');
assert.equal(e.retryable, false);
assert.equal(headline(e.problem), 'demo.t has no commit past 4');
assert.deepEqual(e.problem.frames, [{ object: 'REF', value: 'main', site: 'crates/metalake-client/src/follow.rs:121' }]);

const chained = {
  ...(fromRust as object),
  condition: 'STORAGE_LIST_FAILED',
  params: { cause: 'the bucket said 503' },
  causes: [fromRust],
};
const c = decode(500, chained);
assert.ok(c && c.cause instanceof Error, 'the cause is the problem below');
assert.equal((c.cause as Error).message, e.message);

assert.equal(decode(500, { error: 'engine_unavailable' }), null, 'not a problem: the caller handles it');
assert.equal(decode(500, { ...(fromRust as object), condition: 'NO_SUCH_CONDITION' }), null, 'an unknown condition');

const canon = JSON.parse(readFileSync(new URL('../condiciones.json', import.meta.url), 'utf8')) as {
  catalogo: string[];
  pruebas: string[];
};
assert.deepEqual([...CONDITIONS].sort(), [...canon.catalogo, ...canon.pruebas].sort(), 'the canonical conditions (G9)');

console.log('ok: 10 assertions');
