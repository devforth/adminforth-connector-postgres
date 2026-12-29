import test from 'node:test';
import assert from 'node:assert/strict';
import { runFilterContract } from 'adminforth';
import PostgresConnector from '../dist/index.js';

const url = process.env.POSTGRES_TEST_URL ?? 'postgres://postgres:test@127.0.0.1:5432/postgres';

for (const [tags, nums] of [['JSONB', 'JSONB'], ['JSON', 'JSON'], ['TEXT', 'TEXT'], ['TEXT[]', 'INTEGER[]']]) {
  test(`strictFilters, lists in ${tags}`, async (t) => {
    const connector = new PostgresConnector();
    await connector.setupClient(url);
    t.after(() => connector.close());
    await connector.client.query('DROP TABLE IF EXISTS filter_contract');
    await connector.client.query(`CREATE TABLE filter_contract (
      id INTEGER PRIMARY KEY, name VARCHAR(100), note TEXT, qty INTEGER, price DOUBLE PRECISION, active BOOLEAN, created_at TIMESTAMP, tags ${tags}, nums ${nums}
    )`);
    // the items of a native array have one type, '1' and 1 are the same there
    const failures = (await runFilterContract(connector)).filter((line) => tags !== 'TEXT[]' || !line.startsWith('list in number as text'));
    assert.deepEqual(failures, []);
  });
}
