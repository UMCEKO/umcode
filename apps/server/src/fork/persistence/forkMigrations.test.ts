import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { runServicePreflight } from "../../cloud/servicePreflight.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "../../cloud/serviceProtocol.ts";
import {
  BUILD_MIGRATION_HEAD,
  databaseMigrationHead,
} from "../../persistence/databaseMigrationHead.ts";
import {
  hasPendingMigrations,
  migrationManifest,
  runMigrations,
} from "../../persistence/Migrations.ts";
import {
  forkMigrations,
  retiredForkEngineRows,
  withoutRetiredForkEngineRows,
} from "./forkMigrations.ts";

const engineHistory = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const forkLedger = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly name: string }>`
    SELECT name FROM umcode_schema_migrations ORDER BY name
  `;
  return rows.map((row) => row.name);
});

const limitWakeIndexExists = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`
    SELECT 1 FROM sqlite_master
    WHERE type = 'index' AND name = 'orchestration_v2_projection_threads_limit_wake_idx'
  `;
  return rows.length > 0;
});

const allForkMigrationNames = forkMigrations.map(([name]) => name).toSorted();

// Upstream T3 Code's migrations after the ids this build knows; an upstream build records these.
const upstreamLaterRows = [
  [128, "RunRestartContinuationIndex"],
  [129, "PendingSettleScripts"],
  [130, "CleanMessageSearchIndex"],
] as const;

describe("fork migrations", () => {
  it("keep upstream's numeric ids free", () => {
    // Every engine id belongs to upstream; fork schema lives in umcode_schema_migrations.
    for (const retired of retiredForkEngineRows) {
      assert.isFalse(
        migrationManifest.some(([id, name]) => id === retired.id && name === retired.name),
        `${retired.id}_${retired.name} is retired and must not return to the engine manifest`,
      );
    }
  });

  it("drop only exact retired rows from a history", () => {
    assert.deepStrictEqual(
      withoutRetiredForkEngineRows([
        { id: 127, name: "ScheduledRunPromptIndex" },
        { id: 128, name: "ThreadScanIndexes" },
      ]),
      [{ id: 127, name: "ScheduledRunPromptIndex" }],
    );
    // Upstream's own migration 128 is not the fork's and stays.
    assert.deepStrictEqual(
      withoutRetiredForkEngineRows([{ id: 128, name: "RunRestartContinuationIndex" }]),
      [{ id: 128, name: "RunRestartContinuationIndex" }],
    );
  });

  it.effect("run on a new database without touching the engine history", () =>
    Effect.gen(function* () {
      yield* runMigrations();

      assert.deepStrictEqual(yield* engineHistory, migrationManifest);
      assert.deepStrictEqual(yield* forkLedger, allForkMigrationNames);
      assert.isTrue(yield* limitWakeIndexExists);
      assert.isFalse(yield* hasPendingMigrations());
      assert.deepStrictEqual(yield* runMigrations(), []);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("move a row an earlier fork build wrote under an upstream id", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // What fork nightlies up to 0.1.13-nightly.20261213 left behind.
      yield* runMigrations({ toMigrationInclusive: 127 });
      yield* sql`
        CREATE INDEX orchestration_v2_projection_threads_limit_wake_idx
        ON orchestration_v2_projection_threads(thread_id)
      `;
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name) VALUES (128, 'ThreadScanIndexes')
      `;
      assert.isTrue(yield* hasPendingMigrations());

      assert.deepStrictEqual(yield* runMigrations(), []);

      // Upstream's next migration 128 now runs instead of being skipped.
      assert.deepStrictEqual(yield* engineHistory, migrationManifest);
      assert.deepStrictEqual(yield* forkLedger, allForkMigrationNames);
      assert.isTrue(yield* limitWakeIndexExists);
      assert.isFalse(yield* hasPendingMigrations());
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("open a database upstream T3 Code migrated further", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 127 });
      for (const [id, name] of upstreamLaterRows) {
        yield* sql`INSERT INTO effect_sql_migrations (migration_id, name) VALUES (${id}, ${name})`;
      }

      assert.deepStrictEqual(yield* runMigrations(), []);

      assert.deepStrictEqual(yield* engineHistory, [...migrationManifest, ...upstreamLaterRows]);
      assert.deepStrictEqual(yield* forkLedger, allForkMigrationNames);
      assert.isTrue(yield* limitWakeIndexExists);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});

it.layer(NodeServices.layer)("fork migrations in service preflight", (it) => {
  it.effect("accept a database an earlier fork build wrote", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const databasePath = path.join(
        yield* fs.makeTempDirectoryScoped({ prefix: "umcode-fork-preflight-" }),
        "state.sqlite",
      );
      const db = new NodeSqlite.DatabaseSync(databasePath);
      try {
        db.exec(`
          CREATE TABLE effect_sql_migrations (
            migration_id INTEGER PRIMARY KEY NOT NULL,
            created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
            name VARCHAR(255) NOT NULL
          )
        `);
        const insert = db.prepare(
          "INSERT INTO effect_sql_migrations (migration_id, name) VALUES (?, ?)",
        );
        for (const [id, name] of migrationManifest) insert.run(id, name);
        insert.run(128, "ThreadScanIndexes");
      } finally {
        db.close();
      }

      assert.deepStrictEqual(
        runServicePreflight({
          databasePath,
          launcherProtocol: SERVICE_LAUNCHER_PROTOCOL,
          version: "9.8.7",
        }),
        { status: "ready", version: "9.8.7", launcherProtocol: SERVICE_LAUNCHER_PROTOCOL },
      );
      assert.strictEqual(databaseMigrationHead(databasePath), BUILD_MIGRATION_HEAD);
    }),
  );
});
