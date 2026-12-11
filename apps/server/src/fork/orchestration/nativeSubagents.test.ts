import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { handleStoredEvent } from "./membership.ts";
import { putRoot } from "./membershipCache.ts";
import { resetNativeSubagentGuard } from "./nativeSubagents.ts";
import { V21_TO_V20_STATEMENTS } from "./planV9.testkit.ts";
import {
  KNOWN_VERSION,
  layerFile,
  NATIVE_SUBAGENT_MIGRATION,
  OrchStore,
  type OutboxInput,
} from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const rootMode = {
  enabledAt: "2026-01-01T00:00:00.000Z",
  maxDepth: 3,
  maxActive: 24,
  scriptsForLeads: true,
  unassignedCanDelegate: false,
  quietAfterMs: 540_000,
};

const nativeTask = (over: Record<string, unknown> = {}) => ({
  id: "native-1",
  threadId: "root",
  runId: "run-1",
  origin: "provider_native",
  driver: "claudeAgent",
  status: "running",
  title: "Explore the repo",
  startedAt: DateTime.makeUnsafe("2026-02-01T00:00:00.000Z"),
  nativeTaskRef: { driver: "claudeAgent", nativeId: "native-task-1", strength: "strong" },
  ...over,
});

const updated = (sequence: number, task: object) =>
  ({
    sequence,
    commandId: null,
    event: {
      type: "subagent.updated",
      threadId: (task as { threadId: string }).threadId,
      occurredAt: DateTime.makeUnsafe("2026-02-02T00:00:00.000Z"),
      payload: task,
    },
  }) as never;

const created = (id: string, parent: string) =>
  ({
    sequence: 1,
    commandId: null,
    event: {
      type: "thread.created",
      occurredAt: DateTime.makeUnsafe("2026-02-01T00:00:00.000Z"),
      payload: {
        id,
        lineage: { parentThreadId: parent, relationshipToParent: "subagent" },
        forkedFrom: { type: "node", nodeId: `task-${id}` },
      },
    },
  }) as never;

const treeWorld = () => {
  const world = new FakeWorld();
  world.add("root");
  world.child("root", "worker", "task-worker");
  world.add("outsider");
  return world;
};

const env = (world: FakeWorld) =>
  Layer.effectDiscard(
    Effect.sync(() => {
      resetNativeSubagentGuard();
      putRoot("root", rootMode);
    }),
  ).pipe(Layer.provideMerge(Layer.mergeAll(layerWithRoots(["root"]), world.layer)));

const stops = (world: FakeWorld) => world.dispatched.filter((c) => c.type === "subagent.stop");

it.effect("cancels a live Claude native subagent once and warns a delegating owner once", () => {
  const world = treeWorld();
  return Effect.gen(function* () {
    for (const sequence of [1, 2, 3]) yield* handleStoredEvent(updated(sequence, nativeTask()));
    expect(stops(world)).toEqual([
      expect.objectContaining({
        commandId: "orch:forbid-native:native-1",
        threadId: "root",
        runId: "run-1",
        subagentId: "native-1",
      }),
    ]);
    expect(world.sent).toHaveLength(1);
    expect(world.sent[0]).toMatchObject({
      threadId: "root",
      commandId: "command:umcode-orch:native-subagent:native-1",
    });
    expect(world.sent[0]!.text).toContain('Native subagent "Explore the repo"');
    expect(world.sent[0]!.text).toContain("is being cancelled");
    expect(world.sent[0]!.text).toContain("t3_orch_delegate");
    expect(world.sent[0]!.text).not.toContain("t3_orch_ask_parent");
  }).pipe(Effect.provide(env(world)));
});

it.effect("tells a worker that cannot delegate to work directly or ask its parent", () => {
  const world = treeWorld();
  return Effect.gen(function* () {
    yield* handleStoredEvent(created("worker", "root"));
    yield* handleStoredEvent(updated(4, nativeTask({ id: "native-w", threadId: "worker" })));
    expect(stops(world)).toHaveLength(1);
    expect(world.sent).toHaveLength(1);
    expect(world.sent[0]!.threadId).toBe("worker");
    expect(world.sent[0]!.text).toContain("does not delegate");
    expect(world.sent[0]!.text).toContain("t3_orch_ask_parent");
    expect(world.sent[0]!.text).not.toContain("t3_orch_delegate");
  }).pipe(Effect.provide(env(world)));
});

it.effect("warns without stopping a provider that cannot stop one native subagent", () => {
  const world = treeWorld();
  return Effect.gen(function* () {
    const codex = nativeTask({
      driver: "codex",
      nativeTaskRef: { driver: "codex", nativeId: "item-1", strength: "strong" },
    });
    yield* handleStoredEvent(updated(1, codex));
    yield* handleStoredEvent(updated(2, codex));
    expect(world.dispatched).toEqual([]);
    expect(world.sent).toHaveLength(1);
    expect(world.sent[0]!.text).toContain("was detected: native subagents are disabled");
    expect(world.sent[0]!.text).not.toContain("cancelled");
  }).pipe(Effect.provide(env(world)));
});

it.effect("ignores threads outside a tree, finished tasks and tasks from before the mode", () => {
  const world = treeWorld();
  return Effect.gen(function* () {
    yield* handleStoredEvent(updated(1, nativeTask({ threadId: "outsider" })));
    yield* handleStoredEvent(updated(2, nativeTask({ status: "completed" })));
    yield* handleStoredEvent(
      updated(3, nativeTask({ startedAt: DateTime.makeUnsafe("2025-12-31T23:59:59.000Z") })),
    );
    yield* handleStoredEvent(updated(4, nativeTask({ origin: "app_owned", childThreadId: null })));
    expect(world.dispatched).toEqual([]);
    expect(world.sent).toEqual([]);
    const store = yield* OrchStore;
    expect(yield* store.getOutbox("command:umcode-orch:native-subagent:native-1")).toBeNull();
  }).pipe(Effect.provide(env(world)));
});

it.effect("waits out a promotion that is stopping the tree's natives", () => {
  const world = treeWorld();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.putMode("root", { enabled: false, source: "owner" }, null);
    const { promotion } = yield* store.putModeWithPromotion(
      "root",
      { enabled: true, source: "owner" },
      null,
    );
    expect(promotion?.state).toBe("stopping");
    yield* handleStoredEvent(updated(1, nativeTask()));
    expect(world.dispatched).toEqual([]);
    expect(world.sent).toEqual([]);
    yield* store.markPromotionAbandoned("root");
    yield* handleStoredEvent(updated(2, nativeTask()));
    expect(stops(world)).toHaveLength(1);
    expect(world.sent).toHaveLength(1);
  }).pipe(Effect.provide(env(world)));
});

it.effect("retries a failed stop on the next update without a second note", () => {
  const world = treeWorld();
  world.dispatchFailures = 1;
  return Effect.gen(function* () {
    yield* handleStoredEvent(updated(1, nativeTask()));
    yield* handleStoredEvent(updated(2, nativeTask()));
    yield* handleStoredEvent(updated(3, nativeTask()));
    expect(stops(world)).toHaveLength(2);
    expect(world.sent).toHaveLength(1);
  }).pipe(Effect.provide(env(world)));
});

const tempFile = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "fork-orch-native-" });
  return path.join(directory, "orchestration.sqlite");
});

const note = (kind: OutboxInput["kind"]): OutboxInput => ({
  commandId: `command:${kind}`,
  messageId: `message:${kind}`,
  threadId: "t",
  kind,
  dedupeKey: `dedupe:${kind}`,
  text: "note",
  createdBy: "agent",
});

it.effect("migrates a v19 file to accept native_subagent notes and keeps its rows", () =>
  Effect.gen(function* () {
    const filename = yield* tempFile;
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.enqueueOutbox(note("quiet"));
    }).pipe(Effect.provide(layerFile(filename)));
    const before = new NodeSqlite.DatabaseSync(filename);
    try {
      for (const statement of V21_TO_V20_STATEMENTS) before.exec(statement);
      for (const statement of NATIVE_SUBAGENT_MIGRATION) {
        before.exec(
          statement
            .replaceAll("fork_orch_outbox_v20", "fork_orch_outbox_v19")
            .replace(",'native_subagent'", ""),
        );
      }
      before.exec("PRAGMA user_version = 19");
      expect(() =>
        before.exec(
          `INSERT INTO fork_orch_outbox (command_id, message_id, thread_id, kind, dedupe_key, text, created_by, state, next_at, created_at, updated_at)
          VALUES ('c', 'm', 't', 'native_subagent', 'd', 'x', 'agent', 'pending', 'n', 'n', 'n')`,
        ),
      ).toThrow();
    } finally {
      before.close();
    }
    yield* Effect.gen(function* () {
      const store = yield* OrchStore;
      expect(yield* store.getOutbox("command:quiet")).toMatchObject({ kind: "quiet" });
      expect(yield* store.enqueueOutbox(note("native_subagent"))).toMatchObject({
        kind: "native_subagent",
        state: "pending",
      });
    }).pipe(Effect.provide(layerFile(filename)));
    const after = new NodeSqlite.DatabaseSync(filename);
    try {
      expect(
        (after.prepare("PRAGMA user_version").get() as { user_version: number }).user_version,
      ).toBe(KNOWN_VERSION);
    } finally {
      after.close();
    }
  }).pipe(Effect.provide(NodeServices.layer), Effect.scoped),
);
