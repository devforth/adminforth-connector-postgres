import test from 'node:test';
import assert from 'node:assert/strict';
import PostgresConnector from '../dist/index.js';

const connector = new PostgresConnector();
const resource = {
  dataSourceColumns: [
    { name: 'id', _underlineType: 'varchar' },
    { name: 'price', _underlineType: 'int' },
    { name: 'we"ird', _underlineType: 'text' },
  ],
} as any;

test('numbers placeholders in order across nested filters', () => {
  const { sql, values, paramsCount } = connector.whereClauseAndValues(resource, {
    operator: 'and',
    subFilters: [
      { field: 'price', operator: 'gt', value: 5 },
      { field: 'id', operator: 'in', value: ['a', 'b'] },
      { operator: 'or', subFilters: [{ field: 'id', operator: 'eq', value: 'c' }, { field: 'price', operator: 'lt', value: 9 }] },
    ],
  } as any);

  assert.equal(sql, 'WHERE ("price" > $1 AND "id" IN ($2, $3) AND ("id" = $4 OR "price" < $5))');
  assert.deepEqual(values, [5, 'a', 'b', 'c', 9]);
  assert.equal(paramsCount, 6);
});

test('builds a WHERE with a large IN list in linear time', () => {
  const ids = Array.from({ length: 48000 }, (_, i) => `id${i}`);
  const started = Date.now();
  const { sql } = connector.whereClauseAndValues(resource, {
    operator: 'and',
    subFilters: [{ field: 'id', operator: 'in', value: ids }],
  } as any);

  assert.ok(Date.now() - started < 1000);
  assert.ok(sql.endsWith('$47999, $48000))'));
});

test('escapes quotes in identifiers and LIKE wildcards in values', () => {
  const { sql, values } = connector.whereClauseAndValues(resource, {
    operator: 'and',
    subFilters: [{ field: 'we"ird', operator: 'like', value: '50%_' }, { field: 'price', operator: 'ilike', value: '5' }],
  } as any);

  assert.equal(sql, `WHERE ("we""ird" LIKE $1 ESCAPE E'\\\\' AND cast("price" as text) ILIKE $2 ESCAPE E'\\\\')`);
  assert.deepEqual(values, ['%50\\%\\_%', '%5%']);
});
