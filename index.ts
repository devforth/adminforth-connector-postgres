import dayjs from 'dayjs';
import { AdminForthResource, IAdminForthAndOrFilter, IAdminForthDataSourceConnector, AdminForthConfig, IAggregationRule, IGroupByRule, IGroupByDateTrunc, IGroupByField, AdminForthResourceColumn, SqlDialect } from 'adminforth';
import { AdminForthDataTypes, AdminForthSortDirections, AdminForthBaseConnector, compileSqlFilter } from 'adminforth';
import pkg from 'pg';
import { afLogger, dbLogger, checkIfFieldIsInsideResourceColumns } from 'adminforth';

// pg_catalog.format_type() names; serial columns are reported as their integer type
const INTEGER_PG_TYPES = ['integer', 'smallint'];
// columns LIKE/ILIKE can run on without a cast to text
const TEXT_UNDERLINE_TYPES = ['varchar', 'text', 'citext'];

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

const likeOperand = (field: string, column: any) =>
    column._isPgArray || !TEXT_UNDERLINE_TYPES.includes(column._underlineType) ? `cast(${field} as text)` : field;

const dialect: SqlDialect = {
    placeholder: (index) => `$${index + 1}`,
    quoteIdentifier: quote,
    like: (field, pattern, column) => `${likeOperand(field, column)} LIKE ${pattern} ESCAPE E'\\\\'`,
    ilike: (field, pattern, column) => `${likeOperand(field, column)} ILIKE ${pattern} ESCAPE E'\\\\'`,
    // node-pg sends untyped params, so ARRAY[$1] would be text[]; unnest gives each item the element type
    containsAny: (field, items, column) => (column as any)._isPgArray
        ? `EXISTS (SELECT 1 FROM unnest(${field}) AS af_item(v) WHERE af_item.v IN (${items.join(', ')}))`
        // jsonb_array_elements_text fails on JSON null, objects and scalars, so they count as having no items
        : `EXISTS (SELECT 1 FROM jsonb_array_elements_text(CASE WHEN jsonb_typeof(${field}::jsonb) = 'array' THEN ${field}::jsonb ELSE '[]'::jsonb END) AS af_item(v) WHERE af_item.v IN (${items.join(', ')}))`,
};

const { Pool } = pkg;
const { Client, types } = pkg;

// postgres-date (used by pg for OID 1114/1082) parses no-TZ strings with new Date(y,m,d,...)
// which treats them as LOCAL server time. Return raw strings so getFieldValue can parse as UTC.
types.setTypeParser(1114, (val) => val); // TIMESTAMP WITHOUT TIME ZONE
types.setTypeParser(1082, (val) => val); // DATE

type QueryRow = Record<string, any>;


class PostgresConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {

    // connector builds WHERE clause from pkValues, so resources with composite primary key are supported 
    supportsCompositePrimaryKey = true;

    filterCapabilities = { contract: 1 as const, rightField: true, insecureRawSQL: true, arrayMembership: true };

    /**
     * Returns [column, value] pairs identifying single record.
     * pkValues is passed by base connector, fallback keeps method usable when it is called directly.
     */
    pkEntries(resource: AdminForthResource, recordId: any, pkValues?: Record<string, any>): [string, any][] {
        return Object.entries(pkValues ?? this.getPrimaryKeyValues(resource, recordId));
    }

    async setupClient(url: string, options?: { recovery?: boolean }): Promise<void> {
        this.client = new Pool({
            connectionString: url
        });

        const selfHeal = options?.recovery !== false;

        if (selfHeal) {
            this.client.on('error', (err: Error) => {
                afLogger.error(`Postgres pool idle client error (pool self-heals on next query): ${err.message} ${err.stack}`);
            });
            try {
                const client = await this.client.connect();
                client.release();
            } catch (e) {
                afLogger.error(`Failed to connect to Postgres ${e}`);
            }
        } else {
            try {
                await this.client.connect();
                this.client.on('error', async (err: Error) => {
                    afLogger.error(`Postgres error: ${err.message} ${err.stack}`);
                    this.client.end();
                    await new Promise((resolve) => { setTimeout(resolve, 1000) });
                    this.setupClient(url, options);
                });
            } catch (e) {
                afLogger.error(`Failed to connect to Postgres ${e}`);
            }
        }
    }

    SortDirectionsMap = {
        [AdminForthSortDirections.asc]: 'ASC',
        [AdminForthSortDirections.desc]: 'DESC',
    };

    async getAllTables(): Promise<Array<string>> {
        const res = await this.client.query(`
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public' AND table_type = 'BASE TABLE';
        `);
        return res.rows.map((row: { table_name: string }) => row.table_name);
    }
    
    async getAllColumnsInTable(tableName: string): Promise<Array<{ name: string; sampleValue?: any }>> {
        const res = await this.client.query(`
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = $1 AND table_schema = 'public';
        `, [tableName]);
        const sampleRowRes = await this.client.query(`SELECT * FROM ${quote(tableName)} ORDER BY ctid DESC LIMIT 1`);
        const sampleRow = sampleRowRes.rows[0] ?? {};
        return res.rows.map((row: { column_name: string }) => ({ name: row.column_name, sampleValue: sampleRow[row.column_name] }));
      }

    async isDatabaseEmpty(): Promise<boolean> {
        const res = await this.client.query(`
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND table_schema NOT IN ('pg_catalog', 'information_schema')
              AND table_schema NOT LIKE 'pg_toast%'
            LIMIT 1
        `);
        return res.rows.length === 0;
    }

    async checkForeignResourceCascade(resource: AdminForthResource, config: AdminForthConfig, schema = 'public'): Promise<void> {
        const cascadeColumn = resource.columns.find(c => c.foreignResource?.onDelete === 'cascade');
        if (!cascadeColumn) return;

        const parentResource = config.resources.find(r => r.resourceId === cascadeColumn.foreignResource!.resourceId);
        if (!parentResource) return;

        const res = await this.client.query(
            `
            SELECT 1
            FROM pg_constraint
            WHERE contype = 'f'
                AND confrelid = ($2 || '.' || $1)::regclass
                AND conrelid = ($2 || '.' || $3)::regclass
                AND confdeltype = 'c'
            LIMIT 1
                    `,
            [parentResource.table, schema, resource.table ]
        );

        const hasCascadeOnTable = res.rowCount > 0;
        const isUploadPluginInstalled = resource.plugins?.some(p => p.className === "UploadPlugin");

        if (hasCascadeOnTable && isUploadPluginInstalled) {
            afLogger.warn(`Table "${resource.table}" has ON DELETE CASCADE and installed upload plugin, which may conflict with adminForth cascade deletion`);
        }
    }

    async discoverFields(resource: AdminForthResource, config: AdminForthConfig) {
        await this.checkForeignResourceCascade(resource, config);

        const tableName = resource.table;
        const stmt = await this.client.query(`
        SELECT
            a.attname AS name,
            pg_catalog.format_type(a.atttypid, a.atttypmod) AS type,
            a.attnotnull AS notnull,
            COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS dflt_value,
            CASE
                WHEN ct.contype = 'p' THEN 1
                ELSE 0
            END AS pk
        FROM
            pg_catalog.pg_attribute a
        LEFT JOIN pg_catalog.pg_attrdef d ON a.attrelid = d.adrelid AND a.attnum = d.adnum
        LEFT JOIN pg_catalog.pg_constraint ct ON a.attnum = ANY (ct.conkey) AND a.attrelid = ct.conrelid
        LEFT JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
        LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
        WHERE
            c.relname = $1
            AND a.attnum > 0
            AND NOT a.attisdropped
        ORDER BY
            a.attnum;
    `, [tableName]);
        const rows = stmt.rows;
        const fieldTypes: Record<string, any> = {};

        rows.forEach((row: any) => {
            const field: any = {};
            const baseType = row.type.toLowerCase();
            const isPgArray = baseType.endsWith('[]');
            const normalizedBaseType = isPgArray ? baseType.slice(0, -2) : baseType;
            // arrays of integers stay unknown: their values are JS arrays, not numbers
            if (!isPgArray && INTEGER_PG_TYPES.includes(normalizedBaseType)) {
                field.type = AdminForthDataTypes.INTEGER;
                field._underlineType = 'int';

            } else if (!isPgArray && normalizedBaseType == 'bigint') {
                // pg returns bigint as string and JS numbers round values beyond 2^53 (e.g. snowflake ids)
                field.type = AdminForthDataTypes.STRING;
                field._underlineType = 'int';

            } else if (normalizedBaseType.includes('float') || normalizedBaseType.includes('double')) {
                field.type = AdminForthDataTypes.FLOAT;
                field._underlineType = 'float';

            } else if (normalizedBaseType.includes('bool')) {
                field.type = AdminForthDataTypes.BOOLEAN;
                field._underlineType = 'bool';

            } else if (normalizedBaseType == 'uuid') {
                field.type = AdminForthDataTypes.STRING;
                field._underlineType = 'uuid';

            } else if (normalizedBaseType.includes('character varying')) {
                field.type = AdminForthDataTypes.STRING;
                field._underlineType = 'varchar';
                const length = normalizedBaseType.match(/\d+/);
                field.maxLength = length ? parseInt(length[0]) : null;

            } else if (normalizedBaseType == 'text') {
                field.type = AdminForthDataTypes.TEXT;
                field._underlineType = 'text';

            } else if (normalizedBaseType == 'citext') {
                field.type = AdminForthDataTypes.TEXT;
                field._underlineType = 'citext';

            } else if (normalizedBaseType.includes('decimal(') || normalizedBaseType.includes('numeric(')) {
                field.type = AdminForthDataTypes.DECIMAL;
                field._underlineType = 'decimal';
                const [precision, scale] = normalizedBaseType.match(/\d+/g);
                field.precision = parseInt(precision);
                field.scale = parseInt(scale);

            } else if (normalizedBaseType == 'real') {
                field.type = AdminForthDataTypes.FLOAT;
                field._underlineType = 'real';

            } else if (normalizedBaseType == 'date') {
                field.type = AdminForthDataTypes.DATE;
                field._underlineType = 'timestamp';
            } else if (normalizedBaseType.includes('date') || normalizedBaseType.includes('time')) {
                field.type = AdminForthDataTypes.DATETIME;
                field._underlineType = 'timestamp';
            } else if (normalizedBaseType == 'json' || normalizedBaseType == 'jsonb') {
                field.type = AdminForthDataTypes.JSON;
                field._underlineType = 'json';
            } else {
                field.type = 'unknown'
            }
            field._baseTypeDebug = baseType;
            if (isPgArray) {
                field._isPgArray = true;
            }
            field.primaryKey = row.pk == 1;
            field.default = row.dflt_value;
            field.required = row.notnull && !row.dflt_value;
            fieldTypes[row.name] = field
        });
        return fieldTypes;
    }

    getFieldValue(field: any, value: any) {
        if (field.type == AdminForthDataTypes.DATETIME) {
            if (!value) {
                return null;
            }
            if (field._underlineType == 'timestamp') {
                if (typeof value == 'string') {
                    const normalizedValue = value.includes(' ') ? `${value.replace(' ', 'T')}Z` : value;
                    return dayjs(normalizedValue).toISOString();
                }
                return dayjs(value).toISOString();
            } else if (field._underlineType == 'int') {
                return dayjs.unix(+value).toISOString();
            } else if (field._underlineType == 'varchar') {
                return dayjs(value).toISOString();
            } else {
                throw new Error(`AdminForth does not support row type: ${field._underlineType} for timestamps, use VARCHAR (with iso strings) or TIMESTAMP/INT (with unix timestamps). Issue in field: ${field.name} in table: ${field.table}`);
            }
        }

        if (field.type == AdminForthDataTypes.DATE) {
            if (!value) {
                return null;
            }
            return value;
        }

        if (field.type == AdminForthDataTypes.BOOLEAN) {
            return value === null ? null : !!value;
        } 

        if (field.type == AdminForthDataTypes.JSON) {
            if (typeof value == 'string') {
                try {
                    return JSON.parse(value);
                } catch (e: any) {
                    return { 'error': `Failed to parse JSON: ${e.message}` }
                }
            } else if (typeof value == 'object') {
                return value;
            } else {
                afLogger.error(`JSON field value is not string or object, but has type: ${typeof value}`);
                afLogger.error(`Field:, ${field}`);
                return {}
            }
        }

        return value;
    }


    setFieldValue(field: any, value: any) {
        if (field.type == AdminForthDataTypes.DATETIME) {
            if (!value) {
                return null;
            }
            if (field._underlineType == 'timestamp') {
                return dayjs(value).toISOString();
            } else if (field._underlineType == 'int') {
                // checkUnique validates the already converted unix seconds again
                return typeof value == 'number' ? value : dayjs(value).unix();
            } else if (field._underlineType == 'varchar') {
                return dayjs(value).toISOString();
            }
        } else if (field.isArray?.enabled) {
            if (value === null || value === undefined) {
                return null;
            }
            if (field._isPgArray) {
                return value;
            }
            if (field._underlineType == 'json') {
                return JSON.stringify(value);
            }
            return JSON.stringify(value);
        } else if (field.type == AdminForthDataTypes.BOOLEAN) {
            return value === null ? null : (value ? true : false);
        } else if (field.type == AdminForthDataTypes.JSON) {
            if (field._underlineType == 'json') {
                return typeof value === 'string' || value === null ? value : JSON.stringify(value);
            } else {
                return JSON.stringify(value);
            }
        }
        return value;
    }

    whereClauseAndValues(resource: AdminForthResource, filters: IAdminForthAndOrFilter): {
        sql: string,
        paramsCount: number,
        values: any[],
    } {
        const { sql, params } = compileSqlFilter(filters, resource, dialect);
        return {
            sql: `WHERE ${sql}`,
            paramsCount: params.length + 1,
            values: params,
        };
    }


    async getAggregateWithOriginalTypes({ resource, filters, aggregations, groupBy }: {
        resource: AdminForthResource,
        filters: IAdminForthAndOrFilter,
        aggregations: { [alias: string]: IAggregationRule },
        groupBy?: IGroupByRule | IGroupByRule[],
    }): Promise<Array<{ group?: string, [key: string]: any }>> {
        const tableName = resource.table;
        const selectParts: string[] = [];
        const groupExprs: string[] = [];
        const groupByRules = this.normalizeGroupByRules(groupBy);

        for (const [index, groupByRule] of groupByRules.entries()) {
          let groupExpr: string;
          if (groupByRule.type === 'date_trunc') {
            const g = groupByRule as IGroupByDateTrunc;
            const tz = g.timezone ?? 'UTC';
            const col = resource.dataSourceColumns.find(c => c.name === g.field);
            const hasTZ = (col as any)?._baseTypeDebug?.includes('with time zone');
            const innerExpr = hasTZ
                ? `${quote(g.field)} AT TIME ZONE '${tz}'`
                : `${quote(g.field)} AT TIME ZONE 'UTC' AT TIME ZONE '${tz}'`;
            const fieldExpr = `DATE_TRUNC('${g.truncation}', ${innerExpr})`;
            groupExpr = `TO_CHAR(${fieldExpr}, 'YYYY-MM-DD')`;
          } else {
            const g = groupByRule as IGroupByField;
            groupExpr = quote(g.field);
          }
          groupExprs.push(groupExpr);
          selectParts.push(`${groupExpr} AS ${quote(this.getGroupByResultAlias(groupByRule, index, groupByRules.length))}`);
        }

        for (const [alias, rule] of Object.entries(aggregations)) {
            switch (rule.operation) {
                case 'sum': selectParts.push(`SUM(${quote(rule.field!)}) AS ${quote(alias)}`); break;
                case 'count': selectParts.push(`COUNT(*) AS ${quote(alias)}`); break;
                case 'count_distinct': selectParts.push(`COUNT(DISTINCT ${quote(rule.field!)}) AS ${quote(alias)}`); break;
                case 'avg': selectParts.push(`AVG(${quote(rule.field!)}) AS ${quote(alias)}`); break;
                case 'min': selectParts.push(`MIN(${quote(rule.field!)}) AS ${quote(alias)}`); break;
                case 'max': selectParts.push(`MAX(${quote(rule.field!)}) AS ${quote(alias)}`); break;
                case 'median': selectParts.push(`PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ${quote(rule.field!)}) AS ${quote(alias)}`); break;
            }
        }

        const { sql: where, values: filterValues } = this.whereClauseAndValues(resource, filters);
        let query = `SELECT ${selectParts.join(', ')} FROM ${quote(tableName)} ${where}`;

        if (groupExprs.length) {
            query += ` GROUP BY ${groupExprs.join(', ')} ORDER BY ${groupExprs.join(', ')} ASC`;
        }

        dbLogger.trace(`🪲📜 PG AGG Q: ${query}, params: ${JSON.stringify(filterValues)}`);
        const stmt = await this.client.query(query, filterValues);
        return stmt.rows;
    }

    async getDataWithOriginalTypes({ resource, limit, offset, sort, filters, columns }: {
        resource: AdminForthResource;
        limit: number;
        offset: number;
        sort: any[];
        filters: IAdminForthAndOrFilter;
        columns?: Array<{ name: string }>;
    }): Promise<any[]> {
        const selectedColumns = (columns ?? resource.dataSourceColumns).map((col: { name: string }) => quote(col.name)).join(', ');
        const tableName = resource.table;

        const { sql: where, paramsCount, values: filterValues } = this.whereClauseAndValues(resource, filters);

                if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
                    throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
                }

        const limitOffset = `LIMIT $${paramsCount} OFFSET $${paramsCount + 1}`;
        const d = [...filterValues, limit, offset];
        const orderBy = sort.length ? `ORDER BY ${sort.map((s: any) => `${quote(s.field)} ${this.SortDirectionsMap[s.direction as keyof typeof this.SortDirectionsMap]}`).join(', ')}` : '';
        const selectQuery = `SELECT ${selectedColumns} FROM ${quote(tableName)} ${where} ${orderBy} ${limitOffset}`;
        dbLogger.trace(`🪲📜 PG Q: ${selectQuery}, params: ${JSON.stringify(d)}`);
        const stmt = await this.client.query(selectQuery, d);
        const rows = stmt.rows as QueryRow[];
        return rows.map((row: QueryRow) => {
            const newRow: QueryRow = {};
            for (const [key, value] of Object.entries(row)) {
                newRow[key] = value;
            }
            return newRow;
        });
    }

    async getCount({ resource, filters }: { resource: AdminForthResource; filters: IAdminForthAndOrFilter; }): Promise<number> {
        const tableName = resource.table;
        let normalizedFilters = filters;

        // validate and normalize in case this method is called from dataAPI
        if (filters) {
            const filterValidation = this.validateAndNormalizeFilters(filters, resource);
            if (!filterValidation.ok) {
                throw new Error(filterValidation.error);
            }
            normalizedFilters = filterValidation.normalizedFilters as IAdminForthAndOrFilter;
        }
        const { sql: where, values: filterValues } = this.whereClauseAndValues(resource, normalizedFilters);
        const q = `SELECT COUNT(*) FROM ${quote(tableName)} ${where}`;
        dbLogger.trace(`🪲📜 PG Q: ${q}, values: ${JSON.stringify(filterValues)}`);
        const stmt = await this.client.query(q, filterValues);
        return +stmt.rows[0].count;
    }

    async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: { resource: AdminForthResource; columns: Array<{ name: string }> }) {
        const tableName = resource.table;
        const result: Record<string, { min: any; max: any }> = {};
        await Promise.all(columns.map(async (col: { name: string }) => {
            const q = `SELECT MIN(${quote(col.name)}) as min, MAX(${quote(col.name)}) as max FROM ${quote(tableName)}`;
            dbLogger.trace(`🪲📜 PG Q: ${q}`);
            const stmt = await this.client.query(q);
            const { min, max } = stmt.rows[0];
            result[col.name] = {
                min, max,
            };
        }))
        return result;
    } 

    async createRecordOriginalValues({ resource, record }: { resource: AdminForthResource; record: Record<string, any> }): Promise<string> {
        const tableName = resource.table;
        const columns = Object.keys(record);

        const knownColumns = new Set(resource.dataSourceColumns.map((col: AdminForthResourceColumn) => col.name));
        const unknownColumn = columns.find((colName) => !knownColumns.has(colName));
        if (unknownColumn) {
            throw new Error(`Invalid column name: ${unknownColumn}`);
        }

        const placeholders = columns.map((_, i) => `$${i + 1}`).join(', ');
        const values = columns.map((colName) => record[colName]);
        for (let i = 0; i < columns.length; i++) {
            columns[i] = quote(columns[i]);
        }
        const primaryKeys = this.getPrimaryKeys(resource);
        const returning = primaryKeys.map((pk) => quote(pk)).join(', ');
        const q = `INSERT INTO ${quote(tableName)} (${columns.join(', ')}) VALUES (${placeholders}) RETURNING ${returning}`;
        dbLogger.trace(`🪲📜 PG Q: ${q}, values: ${JSON.stringify(values)}`);
        const ret = await this.client.query(q, values);
        // for composite primary key base connector builds record id from all returned key columns itself
        return ret.rows[0][primaryKeys[0]];
    }

    async updateRecordOriginalValues({ resource, recordId, newValues, pkValues }: { resource: AdminForthResource; recordId: any; newValues: Record<string, any>; pkValues?: Record<string, any> }) {
        const pkEntries = this.pkEntries(resource, recordId, pkValues);
        const values = [...Object.values(newValues), ...pkEntries.map(([, value]) => value)];
        const columnsWithPlaceholders = Object.keys(newValues).map((col, i) => `${quote(col)} = $${i + 1}`).join(', ');
        const whereClause = pkEntries
            .map(([col], i) => `${quote(col)} = $${Object.keys(newValues).length + i + 1}`)
            .join(' AND ');
        const q = `UPDATE ${quote(resource.table)} SET ${columnsWithPlaceholders} WHERE ${whereClause}`;
        dbLogger.trace(`🪲📜 PG Q: ${q}, values: ${JSON.stringify(values)}`);
        await this.client.query(q, values);
    }

    async deleteRecord({ resource, recordId, pkValues }: { resource: AdminForthResource; recordId: any; pkValues?: Record<string, any> }): Promise<boolean> {
        const pkEntries = this.pkEntries(resource, recordId, pkValues);
        const whereClause = pkEntries.map(([col], i) => `${quote(col)} = $${i + 1}`).join(' AND ');
        const values = pkEntries.map(([, value]) => value);
        const q = `DELETE FROM ${quote(resource.table)} WHERE ${whereClause}`;
        dbLogger.trace(`🪲📜 PG Q: ${q}, values: ${JSON.stringify(values)}`);
        const res = await this.client.query(q, values);
        return res.rowCount > 0;
    }

    async deleteMany({ resource, recordIds }: { resource: AdminForthResource; recordIds: string[]}): Promise<number> {
        if (!recordIds || recordIds.length === 0) {
            return 0;
        }
        // (pk1 = $1 AND pk2 = $2) OR (pk1 = $3 AND pk2 = $4) ... , which is just "pk IN (...)" for single primary key
        const values: any[] = [];
        const whereClause = recordIds.map((recordId) => {
            const pkEntries = this.pkEntries(resource, recordId);
            const condition = pkEntries.map(([col], i) => `${quote(col)} = $${values.length + i + 1}`).join(' AND ');
            values.push(...pkEntries.map(([, value]) => value));
            return `(${condition})`;
        }).join(' OR ');
        const query = `DELETE FROM ${quote(resource.table)} WHERE ${whereClause}`;
        dbLogger.trace(`🪲📜 PG Q: ${query}, values: ${JSON.stringify(values)}`);
        const res = await this.client.query(query, values);
        return res.rowCount ?? 0;
    }

    async close() {
        await this.client.end();
    }
}

export default PostgresConnector;

