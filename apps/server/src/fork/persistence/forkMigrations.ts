import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import ThreadScanIndexes from "./migrations/ThreadScanIndexes.ts";

// Fork schema changes are recorded by name in their own ledger, never in effect_sql_migrations.
// Upstream owns every numeric id there: a fork id collides with the next upstream migration and
// leaves the database unopenable by upstream builds and by later fork builds that merge upstream.

const FORK_MIGRATIONS_TABLE = "umcode_schema_migrations";

type MigrationRow = { readonly id: number; readonly name: string };

/** Each runs once, after every upstream migration, in its own transaction. Must be idempotent. */
export const forkMigrations = [["ThreadScanIndexes", ThreadScanIndexes]] as const;

/**
 * Rows earlier fork builds wrote into effect_sql_migrations. Their schema stays in place, so
 * startup moves each to the fork ledger, freeing the id for the upstream migration that owns it.
 */
export const retiredForkEngineRows: ReadonlyArray<MigrationRow> = [
  { id: 128, name: "ThreadScanIndexes" },
];

const isRetiredForkEngineRow = (row: MigrationRow) =>
  retiredForkEngineRows.some((retired) => retired.id === row.id && retired.name === row.name);

/** The engine history as startup leaves it once retired fork rows have moved out. */
export function withoutRetiredForkEngineRows<Row extends MigrationRow>(
  history: ReadonlyArray<Row>,
): ReadonlyArray<Row> {
  return history.filter((row) => !isRetiredForkEngineRow(row));
}

const tableExists = Effect.fn("forkMigrations.tableExists")(function* (name: string) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ${name}`;
  return rows.length > 0;
});

const ensureLedger = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS umcode_schema_migrations (
      name TEXT PRIMARY KEY NOT NULL,
      created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
  `;
});

const appliedForkMigrations = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  if (!(yield* tableExists(FORK_MIGRATIONS_TABLE))) return new Set<string>();
  const rows = yield* sql<{ readonly name: string }>`SELECT name FROM umcode_schema_migrations`;
  return new Set(rows.map((row) => row.name));
});

const retiredRowsPresent = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  if (!(yield* tableExists("effect_sql_migrations"))) return [];
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations
  `;
  return rows
    .map((row) => ({ id: row.migration_id, name: row.name }))
    .filter(isRetiredForkEngineRow);
});

/** Read-only: true when startup would move retired rows or run a fork migration. */
export const hasPendingForkMigrations = Effect.fn("hasPendingForkMigrations")(function* () {
  if ((yield* retiredRowsPresent).length > 0) return true;
  const applied = yield* appliedForkMigrations;
  return forkMigrations.some(([name]) => !applied.has(name));
});

/** Moves retired fork rows out of effect_sql_migrations; run before the engine checks history. */
export const reconcileRetiredForkEngineRows = Effect.fn("reconcileRetiredForkEngineRows")(
  function* () {
    const sql = yield* SqlClient.SqlClient;
    return yield* sql.withTransaction(
      Effect.gen(function* () {
        const present = yield* retiredRowsPresent;
        if (present.length === 0) return [];
        yield* ensureLedger;
        for (const row of present) {
          yield* sql`
            DELETE FROM effect_sql_migrations WHERE migration_id = ${row.id} AND name = ${row.name}
          `;
          yield* sql`INSERT OR IGNORE INTO umcode_schema_migrations (name) VALUES (${row.name})`;
        }
        return present.map((row) => row.name);
      }),
    );
  },
);

/** Runs fork migrations the ledger lacks; returns their names. Run after upstream migrations. */
export const runForkMigrations = Effect.fn("runForkMigrations")(function* () {
  const sql = yield* SqlClient.SqlClient;
  const applied = yield* appliedForkMigrations;
  const pending = forkMigrations.filter(([name]) => !applied.has(name));
  if (pending.length === 0) return [];
  yield* ensureLedger;
  const executed: string[] = [];
  for (const [name, migration] of pending) {
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* migration;
        yield* sql`INSERT INTO umcode_schema_migrations (name) VALUES (${name})`;
      }),
    );
    executed.push(name);
  }
  return executed;
});
