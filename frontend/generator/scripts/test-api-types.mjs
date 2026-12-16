import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { openapiTypes } from './openapi-types.mjs';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '../../..');
const currentSpec = JSON.parse(readFileSync(resolve(root, 'docs/openapi.json')));
for (const [name, change] of [
  ['webhooks', (s) => { s.webhooks = { event: {} }; }],
  ['$defs', (s) => { s.$defs = { Event: { type: 'string' } }; }],
  ['components.pathItems', (s) => { s.components.pathItems = { Item: {} }; }],
  ['unsupported security scheme', (s) => { s.components.securitySchemes.oauth = { type: 'oauth2', flows: {} }; }],
  ['allOf', (s) => { s.components.schemas.Probe = { allOf: [{ type: 'string' }] }; }],
  ['remote ref', (s) => { s.components.schemas.Probe = { $ref: 'https://example.invalid/schema.json' }; }],
  ['duplicate operationId', (s) => { s.paths['/healthz'].get.operationId = s.paths['/metrics'].get.operationId = 'duplicate'; }],
]) {
  const unsupported = structuredClone(currentSpec);
  change(unsupported);
  await assert.rejects(() => openapiTypes(unsupported), /Unsupported OpenAPI/, name);
}
console.log('Unsupported OpenAPI constructs are rejected against the live contract');
