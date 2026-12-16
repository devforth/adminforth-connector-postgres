import test, { after, before } from 'node:test';
import assert from 'node:assert/strict';
import { AdminForthSortDirections, buildFilterContractResource, filterContractRows, Filters, runFilterContract } from 'adminforth';
import PostgresConnector from '../dist/index.js';

// the connector declares every capability the kit uses, so no case is skipped
const expectedSkipped: string[] = [];

const storages = [
  { name: 'native arrays', tags: 'TEXT[]', nums: 'INTEGER[]', createdAt: 'TIMESTAMP' },
  { name: 'jsonb arrays', tags: 'JSONB', nums: 'JSONB', createdAt: 'TIMESTAMPTZ' },
  { name: 'json arrays', tags: 'JSON', nums: 'JSON', createdAt: 'TIMESTAMP' },
];

let connector: PostgresConnector;

before(async () => {
  const url = process.env.POSTGRES_TEST_URL;
  if (!url) {
    throw new Error('Set POSTGRES_TEST_URL to a database the tests may write to, e.g. postgres://postgres:password@localhost:5432/postgres');
  }
  connector = new PostgresConnector();
  await connector.setupClient(url);
  // CI services may still be starting
  for (const deadline = Date.now() + 60_000; ;) {
    try {
      await connector.client.query('SELECT 1');
      break;
    } catch (error) {
      if (Date.now() > deadline) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
  }
});

after(async () => {
  await connector?.client.query('DROP TABLE IF EXISTS filter_contract');
  await connector?.close();
});

for (const storage of storages) {
  test(storage.name, async (t) => {
    await connector.client.query('DROP TABLE IF EXISTS filter_contract');
    // item and value are not in the resource: an array filter must not read them instead of the array items
    await connector.client.query(`CREATE TABLE filter_contract (
      id INTEGER PRIMARY KEY, name VARCHAR(255), note TEXT, qty INTEGER, price DOUBLE PRECISION,
      active BOOLEAN, created_at ${storage.createdAt}, tags ${storage.tags}, nums ${storage.nums},
      item VARCHAR(255), value VARCHAR(255)
    )`);
    const resource = await buildFilterContractResource(connector);
    for (const record of filterContractRows) {
      const { ok, error } = await connector.createRecord({ resource, record, adminUser: null });
      assert.ok(ok, error);
    }

    await t.test('filter contract', async () => {
      const results = await runFilterContract({ connector, resource });

      assert.deepEqual(results.filter((result) => 'ok' in result && !result.ok), []);
      assert.deepEqual(results.filter((result) => 'skipped' in result).map((result) => result.name), expectedSkipped);
    });

    if (storage.tags.startsWith('JSON')) {
      await t.test('in and nin treat JSON that is not an array as no items', async () => {
        await connector.client.query(`INSERT INTO filter_contract (id, tags, nums) VALUES (201, 'null', 'null'), (202, '{}', '{}'), (203, '"red"', '1')`);
        const ids = async (filter) => {
          const { data, total } = await connector.getData({
            resource, filters: Filters.AND(filter), limit: 100, offset: 0,
            sort: [{ field: 'id', direction: AdminForthSortDirections.asc }], getTotals: true,
          });
          assert.equal(total, data.length);
          return data.map((row) => row.id);
        };
        assert.deepEqual(await ids(Filters.IN('tags', ['red'])), [1, 6]);
        assert.deepEqual(await ids(Filters.NOT_IN('tags', ['red'])), [2, 3, 4, 5, 7, 8, 9, 201, 202, 203]);
        assert.deepEqual(await ids(Filters.IN('nums', [1])), [1, 6]);
        await connector.client.query('DELETE FROM filter_contract WHERE id > 200');
      });
    }

    await t.test('aggregate and min/max', async () => {
      const byActive = await connector.aggregate({
        resource,
        filters: Filters.AND(Filters.GTE('qty', 10)),
        aggregations: {
          rows: { operation: 'count' },
          total: { operation: 'sum', field: 'qty' },
          median: { operation: 'median', field: 'qty' },
          prices: { operation: 'count_distinct', field: 'price' },
        },
        groupBy: { type: 'field', field: 'active' },
      });
      assert.deepEqual(
        byActive.map((row) => ({ group: row.group, rows: Number(row.rows), total: Number(row.total), median: row.median, prices: Number(row.prices) })),
        [{ group: false, rows: 3, total: 37, median: 12, prices: 2 }, { group: null, rows: 1, total: 20, median: 20, prices: 1 }],
      );

      const byYear = await connector.aggregate({
        resource,
        filters: Filters.AND(Filters.GTE('qty', 10)),
        aggregations: { rows: { operation: 'count' } },
        groupBy: { type: 'date_trunc', field: 'created_at', truncation: 'year' },
      });
      assert.deepEqual(byYear.map((row) => ({ group: row.group, rows: Number(row.rows) })), [{ group: '2024-01-01', rows: 3 }, { group: null, rows: 1 }]);

      const qty = resource.dataSourceColumns.find((column) => column.name === 'qty');
      assert.deepEqual(await connector.getMinMaxForColumns({ resource, columns: [qty] }), { qty: { min: 0, max: 20 } });
    });

    await t.test('create, read, update and delete a record', async () => {
      const record = {
        id: 100, name: 'Created', note: 'n', qty: 1, price: 1.5, active: true,
        created_at: '2025-05-05T05:05:05.000Z', tags: ['x', 'y'], nums: [7],
      };
      const created = await connector.createRecord({ resource, record, adminUser: null });
      assert.ok(created.ok, created.error);
      assert.deepEqual(created.createdRecord, record);

      const newValues = { name: 'Updated', active: null, created_at: '2025-06-06T06:06:06.000Z', tags: ['z'], nums: [8, 9] };
      // updateRecord notifies open show pages through the AdminForth instance, which this test does not start
      globalThis.adminforth = { connectors: {}, websocket: { publish: async () => {} } };
      const updated = await connector.updateRecord({ resource, recordId: '100', newValues });
      assert.ok(updated.ok, updated.error);
      assert.deepEqual(await connector.getRecordByPrimaryKey(resource, '100'), { ...record, ...newValues });

      assert.equal(await connector.deleteRecord({ resource, recordId: '100' }), true);
      assert.equal(await connector.getRecordByPrimaryKey(resource, '100'), null);
    });
  });
}
