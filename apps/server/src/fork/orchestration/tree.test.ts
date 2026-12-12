import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import { handleStoredEvent } from "./membership.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import type { TodoRow } from "./todoStore.ts";
import { buildTree } from "./tree.ts";
import { noteTreeEvent, resetTreeCacheForTests } from "./treeCache.ts";
import { TREE_NODE_LIMIT } from "./wire.ts";

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

const todoRow = (over: Pick<TodoRow, "threadId" | "id" | "title"> & Partial<TodoRow>): TodoRow => ({
  status: "pending",
  frontState: null,
  why: null,
  unparkCondition: null,
  doneCondition: null,
  ref: null,
  ownerThreadId: null,
  originThreadId: over.threadId,
  checklist: [],
  journal: [],
  sortKey: 0,
  revision: 1,
  createdAt: "2026-01-01T00:00:00.000Z",
  updatedAt: "2026-01-01T00:00:00.000Z",
  closedAt: null,
  closedBy: null,
  closeReason: null,
  lastFrontState: null,
  handedUpFrom: null,
  ...over,
});

it.effect("returns the subtree with role identity, status and token objects only", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  fake.threads.get("root")!.tasks[0]!.status = "completed";
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      roleSlug: "implementer",
      roleSource: "delegate_role",
      source: "delegate",
    });
    yield* store.upsertMember({
      threadId: "leaf",
      rootThreadId: "root",
      parentThreadId: "lead",
      depth: 2,
      kind: "subagent",
      taskId: "task-leaf",
      source: "delegate",
    });
    const all = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(all.nodes.map((node) => [node.threadId, node.depth, node.kind, node.status])).toEqual([
      ["root", 0, "root", "working"],
      ["lead", 1, "subagent", "completed"],
      ["leaf", 2, "subagent", "working"],
    ]);
    const lead = all.nodes[1]!;
    expect(lead.role).toMatchObject({ slug: "implementer", label: "Implementer" });
    expect(lead.role?.glyph).toEqual(expect.any(String));
    expect(lead.role?.tint).toEqual(expect.any(String));
    expect(all.nodes[2]!.role).toBeNull();
    expect(lead.tokens).toEqual({ total: 0, unknown: true });
    expect(Object.keys(lead)).not.toContain("prompt");
    expect(all.active).toBe(2);
    const leads = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "leads" });
    expect(leads.nodes.map((node) => node.threadId)).toEqual(["root", "lead"]);
    const below = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "lead",
      focus: "subtree",
    });
    expect(below.nodes.map((node) => node.threadId)).toEqual(["lead", "leaf"]);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("caps the answer at 200 nodes and says so", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 15;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
    }
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a live grandchild and its parent when completed history fills the cap", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 5;
  for (let index = 0; index < count; index++) {
    fake.child("root", `done${index}`, `task-done${index}`);
    fake.threads.get("root")!.tasks[index]!.status = "completed";
  }
  fake.child("done0", "live", "task-live");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `done${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: `task-done${index}`,
        source: "delegate",
      });
      yield* store.markEnded(`done${index}`, "2026-01-01T00:00:00.000Z");
    }
    yield* store.upsertMember({
      threadId: "live",
      rootThreadId: "root",
      parentThreadId: "done0",
      depth: 2,
      kind: "subagent",
      taskId: "task-live",
      source: "delegate",
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
    expect(ids).toContain("live");
    expect(ids).toContain("done0");
    expect(ids[0]).toBe("root");
    expect(tree.nodes.find((node) => node.threadId === "live")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a completed member with an open flag or question when history is cut", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 5;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
    }
    yield* store.todos.raiseFlag({
      threadId: `m${count - 1}`,
      kind: "silent_exit",
      episode: "e1",
      detail: {},
      raisedAt: "2026-01-01T00:00:00.000Z",
    } as never);
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.nodes.map((node) => node.threadId as string)).toContain(`m${count - 1}`);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps an older live agent when more than the read limit of history is newer", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "zold", "task-zold");
  fake.threads.get("root")!.tasks[0]!.status = "completed";
  fake.child("zold", "zlive", "task-zlive");
  const count = 1_005;
  for (let index = 0; index < count; index++) fake.add(`m${index}`, { parent: "root" });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const seed = (threadId: string, parentThreadId: string, depth: number, taskId?: string) =>
      store.upsertMember({
        threadId,
        rootThreadId: "root",
        parentThreadId,
        depth,
        kind: "subagent",
        ...(taskId === undefined ? {} : { taskId }),
        source: "delegate",
      });
    yield* seed("zold", "root", 1, "task-zold");
    yield* store.markEnded("zold", "2026-01-01T00:00:00.000Z");
    yield* seed("zlive", "zold", 2, "task-zlive");
    for (let index = 0; index < count; index++) {
      yield* seed(`m${index}`, "root", 1);
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
    }
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(ids).toHaveLength(TREE_NODE_LIMIT);
    expect(tree.truncated).toBe(true);
    expect(ids).toEqual(expect.arrayContaining(["root", "zold", "zlive"]));
    expect(tree.nodes.find((node) => node.threadId === "zlive")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a live grandchild when flagged completed children could fill the cap", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const flagged = TREE_NODE_LIMIT - 1;
  for (let index = 0; index < flagged; index++) fake.add(`m${index}`, { parent: "root" });
  fake.child("m0", "live", "task-live");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (let index = 0; index < flagged; index++) {
      yield* store.upsertMember({
        threadId: `m${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        source: "delegate",
      });
      yield* store.markEnded(`m${index}`, "2026-01-01T00:00:00.000Z");
      yield* store.todos.raiseFlag({
        threadId: `m${index}`,
        kind: "silent_exit",
        episode: "e1",
        detail: {},
        raisedAt: "2026-01-01T00:00:00.000Z",
      } as never);
    }
    yield* store.upsertMember({
      threadId: "live",
      rootThreadId: "root",
      parentThreadId: "m0",
      depth: 2,
      kind: "subagent",
      taskId: "task-live",
      source: "delegate",
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const ids = tree.nodes.map((node) => node.threadId as string);
    expect(ids).toHaveLength(TREE_NODE_LIMIT);
    expect(ids).toEqual(expect.arrayContaining(["root", "m0", "live"]));
    expect(tree.nodes.find((node) => node.threadId === "live")?.status).toBe("working");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a finished member in the tree from its stored row", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "done", "task-done");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "done",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-done",
      source: "delegate",
    });
    yield* store.markEnded("done", "2026-01-01T00:00:00.000Z");
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(tree.nodes[1]).toMatchObject({ threadId: "done", endedAt: "2026-01-01T00:00:00.000Z" });
    expect(tree.active).toBe(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("shows an open blocking question as waiting and counts what a parent must answer", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.child("lead", "leaf", "task-leaf");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (const [threadId, parent, depth] of [
      ["lead", "root", 1],
      ["leaf", "lead", 2],
    ] as const) {
      yield* store.upsertMember({
        threadId,
        rootThreadId: "root",
        parentThreadId: parent,
        depth,
        kind: "subagent",
        taskId: `task-${threadId}`,
        source: "delegate",
      });
    }
    const seed = (id: string, blocking: boolean) =>
      store.questions.ask({
        questionId: id,
        rootThreadId: "root",
        askerThreadId: "leaf",
        askerDepth: 2,
        targetThreadId: "lead",
        question: `question ${id}`,
        context: null,
        options: [],
        blocking,
        requestNamespace: "provider:leaf",
        clientRequestId: undefined,
        noteText: "note",
      });
    yield* seed("q-quiet", false);
    const quiet = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(quiet.nodes.find((node) => node.threadId === "leaf")).toMatchObject({
      status: "working",
      openQuestion: { questionId: "q-quiet", blocking: false },
    });
    expect(quiet.nodes.find((node) => node.threadId === "lead")).toMatchObject({
      questionsToAnswer: 1,
      openQuestion: null,
    });
    fake.threads.get("lead")!.tasks[0]!.status = "completed";
    noteTreeEvent({
      type: "subagent.updated",
      threadId: "lead",
      payload: { id: "task-leaf", status: "completed" },
    } as never);
    yield* store.questions.cancelAsked(["leaf"], "test", "all");
    yield* seed("q-block", true);
    yield* store.markEnded("leaf", "2026-01-01T00:00:00.000Z");
    const blocked = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(blocked.nodes.find((node) => node.threadId === "leaf")).toMatchObject({
      status: "waiting",
      openQuestion: { questionId: "q-block", toThreadId: "lead", blocking: true },
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("reports the kind of a pending runtime request and lets it outrank waiting", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "kid", "task-kid");
  fake.pendingRequests.set("kid", "user_input");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "kid",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-kid",
      source: "delegate",
    });
    const input = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(input.nodes[1]).toMatchObject({
      status: "input",
      pendingQuestion: true,
      pendingRequestKind: "user_input",
    });
    fake.pendingRequests.set("kid", "approval");
    noteTreeEvent({ type: "runtime-request.updated", threadId: ThreadId.make("kid") } as never);
    const approval = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
    });
    expect(approval.nodes[1]).toMatchObject({ pendingRequestKind: "approval" });
    fake.pendingRequests.delete("kid");
    noteTreeEvent({ type: "runtime-request.updated", threadId: ThreadId.make("kid") } as never);
    const none = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(none.nodes[1]).toMatchObject({ pendingQuestion: false, pendingRequestKind: null });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("a bloat flag carries its tokens and items and ignores malformed numbers", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "worker", "task-worker");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "worker",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-worker",
      source: "delegate",
    });
    yield* store.todos.raiseFlag({
      threadId: "worker",
      kind: "worker_bloat",
      episode: "b1",
      detail: { tokens: 260_000, items: "many" as never, context: "ctx" },
    });
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    const flags = tree.nodes.find((node) => node.threadId === "worker")?.flags;
    expect(flags).toEqual([
      expect.objectContaining({
        kind: "worker_bloat",
        tokens: 260_000,
        sinceMs: expect.any(Number),
      }),
    ]);
    expect(flags?.[0]).not.toHaveProperty("items");
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "reports each node's own progress independently without rolling child todos into parents",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.child("root", "lead", "task-lead");
    fake.child("lead", "leaf", "task-leaf");
    fake.child("root", "idle", "task-idle");
    fake.records.set("leaf", {
      plans: [
        {
          id: "plan-leaf",
          threadId: "leaf",
          runId: "run-leaf",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "step 1", status: "completed" },
            { text: "step 2", status: "completed" },
          ],
        },
      ],
      runs: [{ id: "run-leaf", ordinal: 1 }],
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const [threadId, parentThreadId, depth, taskId] of [
        ["lead", "root", 1, "task-lead"],
        ["leaf", "lead", 2, "task-leaf"],
        ["idle", "root", 1, "task-idle"],
      ] as const) {
        yield* store.upsertMember({
          threadId,
          rootThreadId: "root",
          parentThreadId,
          depth,
          kind: "subagent",
          taskId,
          source: "delegate",
        });
      }
      yield* store.todos.write(todoRow({ threadId: "root", id: "open-1", title: "Root open" }));
      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "to-lead",
          title: "Delegated to lead",
          status: "in_progress",
          ownerThreadId: "lead",
          sortKey: 1,
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "lead",
          id: "lead-check",
          title: "Lead work",
          status: "in_progress",
          checklist: [
            { id: "c1", text: "first", done: true },
            { id: "c2", text: "second", done: false },
            { id: "c3", text: "third", done: false },
          ],
        }),
      );

      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const byId = new Map(tree.nodes.map((node) => [node.threadId as string, node]));
      expect(byId.get("leaf")?.progress).toEqual({
        done: 2,
        total: 2,
        ownDone: 2,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });
      expect(byId.get("lead")?.progress).toEqual({
        done: 1,
        total: 3,
        ownDone: 1,
        ownTotal: 3,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Root counts both of its own todos (including the one assigned to lead), without rolling up lead/leaf.
      expect(byId.get("root")?.progress).toEqual({
        done: 0,
        total: 2,
        ownDone: 0,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });
      const idleNode = byId.get("idle")!;
      expect("progress" in idleNode).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("counts the assigned todo while the child has nothing of its own", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      source: "delegate",
    });
    yield* store.todos.write(
      todoRow({
        threadId: "root",
        id: "assigned",
        title: "Assigned to lead",
        status: "in_progress",
        ownerThreadId: "lead",
      }),
    );

    const tree = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      progress: true,
    });
    const rootNode = tree.nodes.find((node) => node.threadId === "root")!;
    const leadNode = tree.nodes.find((node) => node.threadId === "lead")!;
    expect(rootNode.progress).toEqual({
      done: 0,
      total: 1,
      ownDone: 0,
      ownTotal: 1,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect("progress" in leadNode).toBe(false);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("caches card facts until the thread's next event", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  let leadTitle = "Original lead";
  let leadReads = 0;
  const origShellOf = fake.shellOf.bind(fake);
  fake.shellOf = (id) => {
    if (id === "lead") leadReads += 1;
    const shell = origShellOf(id) as Record<string, unknown> | null;
    return (shell !== null && id === "lead" ? { ...shell, title: leadTitle } : shell) as never;
  };
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      source: "delegate",
    });

    const first = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(first.nodes.find((node) => node.threadId === "lead")?.title).toBe("Original lead");
    expect(leadReads).toBe(1);

    leadTitle = "Renamed lead";
    const second = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(second.nodes.find((node) => node.threadId === "lead")?.title).toBe("Original lead");
    expect(leadReads).toBe(1);

    noteTreeEvent({
      type: "thread.metadata-updated",
      threadId: ThreadId.make("lead"),
    } as never);
    const third = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(third.nodes.find((node) => node.threadId === "lead")?.title).toBe("Renamed lead");
    expect(leadReads).toBe(2);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("caches subagent statuses until the owner's subagent.updated", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      source: "delegate",
    });
    const subagentReads = () =>
      fake.calls.filter((call) => call === "getThreadRecords:root:subagents").length;
    const statusOf = (tree: {
      readonly nodes: ReadonlyArray<{ threadId: string; status: string }>;
    }) => tree.nodes.find((node) => node.threadId === "lead")?.status;

    expect(
      statusOf(yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" })),
    ).toBe("working");
    expect(subagentReads()).toBe(1);

    fake.threads.get("root")!.tasks[0]!.status = "completed";
    expect(
      statusOf(yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" })),
    ).toBe("working");
    expect(subagentReads()).toBe(1);

    noteTreeEvent({
      type: "subagent.updated",
      threadId: ThreadId.make("root"),
      payload: { id: "task-lead", status: "completed" },
    } as never);
    expect(
      statusOf(yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" })),
    ).toBe("completed");
    expect(subagentReads()).toBe(2);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("drops a deleted child and its progress on the next build", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "child", "task-child");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "child",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-child",
      source: "delegate",
    });
    yield* store.todos.write(
      todoRow({
        threadId: "child",
        id: "child-work",
        title: "Child work",
        status: "in_progress",
        checklist: [
          { id: "c1", text: "a", done: true },
          { id: "c2", text: "b", done: true },
          { id: "c3", text: "c", done: false },
        ],
      }),
    );

    const before = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      progress: true,
    });
    expect(before.nodes.find((node) => node.threadId === "child")?.progress).toEqual({
      done: 2,
      total: 3,
      ownDone: 2,
      ownTotal: 3,
      childrenDone: 0,
      childrenTotal: 0,
    });
    expect("progress" in before.nodes.find((node) => node.threadId === "root")!).toBe(false);

    yield* handleStoredEvent({
      sequence: 1,
      commandId: null,
      event: {
        type: "thread.deleted",
        threadId: ThreadId.make("child"),
        occurredAt: yield* DateTime.now,
        payload: {},
      },
    } as never);

    const after = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      progress: true,
    });
    expect(after.nodes.find((node) => node.threadId === "child")).toBeUndefined();
    const rootNode = after.nodes.find((node) => node.threadId === "root")!;
    expect("progress" in rootNode).toBe(false);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("the MCP tree reads no progress", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "lead", "task-lead");
  fake.records.set("lead", {
    plans: [
      {
        id: "plan-lead",
        threadId: "lead",
        runId: "run-lead",
        kind: "todo_list",
        status: "active",
        steps: [{ text: "step 1", status: "completed" }],
      },
    ],
    runs: [{ id: "run-lead", ordinal: 1 }],
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "lead",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-lead",
      source: "delegate",
    });
    yield* store.todos.write(todoRow({ threadId: "root", id: "root-work", title: "Root work" }));

    fake.calls.length = 0;
    const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
    expect(fake.calls.some((call) => call.includes(":plans"))).toBe(false);
    for (const node of tree.nodes) {
      expect("progress" in node).toBe(false);
    }
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "excludes ancient completed/stopped direct children and ancient root todos from root progress while keeping live, recent, and lead subtrees",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.child("root", "ancient-done", "task-ancient-done");
    fake.child("root", "ancient-stopped", "task-ancient-stopped");
    fake.child("root", "recent-done", "task-recent-done");
    fake.child("root", "live-lead", "task-live-lead");
    fake.child("live-lead", "old-worker", "task-old-worker");
    fake.threads.get("root")!.tasks[0]!.status = "completed";
    fake.threads.get("root")!.tasks[1]!.status = "interrupted";
    fake.threads.get("root")!.tasks[2]!.status = "completed";
    fake.threads.get("live-lead")!.tasks[0]!.status = "completed";

    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const startMs = Date.parse("2026-12-05T10:00:00.000Z");
      yield* TestClock.setTime(startMs);

      for (const [threadId, parentThreadId, depth, taskId] of [
        ["ancient-done", "root", 1, "task-ancient-done"],
        ["ancient-stopped", "root", 1, "task-ancient-stopped"],
        ["live-lead", "root", 1, "task-live-lead"],
        ["old-worker", "live-lead", 2, "task-old-worker"],
      ] as const) {
        yield* store.upsertMember({
          threadId,
          rootThreadId: "root",
          parentThreadId,
          depth,
          kind: "subagent",
          taskId,
          source: "delegate",
        });
      }
      // ancient-done has an old endedAt; ancient-stopped is a legacy row with endedAt: null and old createdAt.
      yield* store.markEnded("ancient-done", "2026-12-05T10:05:00.000Z");
      yield* store.markEnded("old-worker", "2026-12-05T10:05:00.000Z");

      // Advance clock by 2 hours so those children and ancient root todos are outside the 1m window.
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
      yield* store.upsertMember({
        threadId: "recent-done",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-recent-done",
        source: "delegate",
      });
      yield* store.markEnded("recent-done", "2026-12-05T11:59:30.000Z");

      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "root-ancient",
          title: "Ancient root todo",
          status: "done",
          closedAt: "2026-12-05T10:05:00.000Z",
          closedBy: "agent",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "root-recent",
          title: "Recent root todo",
          status: "done",
          closedAt: "2026-12-05T11:59:40.000Z",
          closedBy: "agent",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "root-open",
          title: "Open root todo",
          status: "in_progress",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "ancient-done",
          id: "ad-1",
          title: "Ancient done work",
          status: "done",
          closedAt: "2026-12-05T10:05:00.000Z",
          closedBy: "agent",
          checklist: [
            { id: "c1", text: "1", done: true },
            { id: "c2", text: "2", done: true },
            { id: "c3", text: "3", done: true },
          ],
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "ancient-stopped",
          id: "as-1",
          title: "Ancient stopped work",
          status: "in_progress",
          checklist: [
            { id: "c1", text: "1", done: true },
            { id: "c2", text: "2", done: false },
          ],
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "recent-done",
          id: "rd-1",
          title: "Recent done work",
          status: "done",
          closedAt: "2026-12-05T11:59:30.000Z",
          closedBy: "agent",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "live-lead",
          id: "ll-1",
          title: "Lead work",
          status: "in_progress",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "old-worker",
          id: "ow-1",
          title: "Lead's completed worker",
          status: "done",
          closedAt: "2026-12-05T10:05:00.000Z",
          closedBy: "agent",
        }),
      );

      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const byId = new Map(tree.nodes.map((node) => [node.threadId as string, node]));

      // Ancient direct children still keep their own progress when rendered in All view.
      expect(byId.get("ancient-done")?.progress).toEqual({
        done: 3,
        total: 3,
        ownDone: 3,
        ownTotal: 3,
        childrenDone: 0,
        childrenTotal: 0,
      });
      expect(byId.get("ancient-stopped")?.progress).toEqual({
        done: 1,
        total: 2,
        ownDone: 1,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Non-root Lead and its worker each keep only their own progress (no child rollup).
      expect(byId.get("live-lead")?.progress).toEqual({
        done: 0,
        total: 1,
        ownDone: 0,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });
      expect(byId.get("old-worker")?.progress).toEqual({
        done: 1,
        total: 1,
        ownDone: 1,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Root sums only its own open + recent todo (1/2); no child progress feeds into root.
      expect(byId.get("root")?.progress).toEqual({
        done: 1,
        total: 2,
        ownDone: 1,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("skips native progress reads for ancient ended direct children outside picked", () => {
  const fake = new FakeWorld();
  fake.add("root");
  const count = TREE_NODE_LIMIT + 5;
  for (let index = 0; index < count; index++) {
    fake.child("root", `old${index}`, `task-old${index}`);
    fake.threads.get("root")!.tasks[index]!.status = "completed";
  }
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* TestClock.setTime(Date.parse("2026-12-05T10:00:00.000Z"));
    for (let index = 0; index < count; index++) {
      yield* store.upsertMember({
        threadId: `old${index}`,
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: `task-old${index}`,
        source: "delegate",
      });
      yield* store.markEnded(`old${index}`, "2026-12-05T10:05:00.000Z");
    }
    yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
    fake.calls.length = 0;

    const tree = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      progress: true,
    });
    const pickedIds = new Set(tree.nodes.map((node) => node.threadId as string));
    const planReads = fake.calls
      .filter((call) => call.includes(":plans"))
      .map((call) => call.split(":")[1]!);
    expect(planReads.length).toBeGreaterThan(0);
    expect(planReads.every((id) => pickedIds.has(id))).toBe(true);
    expect(planReads.length).toBeLessThanOrEqual(TREE_NODE_LIMIT);
  }).pipe(Effect.provide(env(fake)));
});

it.effect(
  "does not fall back to a stale root native todo list when the last recent root todo expires",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.records.set("root", {
      plans: [
        {
          id: "plan-root-old",
          threadId: "root",
          runId: "run-root-old",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "old 1", status: "completed" },
            { text: "old 2", status: "completed" },
          ],
        },
      ],
      runs: [{ id: "run-root-old", ordinal: 1 }],
    });
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "last-recent",
          title: "Just finished",
          status: "done",
          closedAt: "2026-12-05T11:59:30.000Z",
          closedBy: "agent",
        }),
      );

      const beforeExpiry = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      expect(beforeExpiry.nodes.find((n) => n.threadId === "root")?.progress).toEqual({
        done: 1,
        total: 1,
        ownDone: 1,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });

      // Advance past 60s from closedAt so the last recent root todo expires.
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:31.000Z"));
      fake.calls.length = 0;
      const afterExpiry = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const rootNode = afterExpiry.nodes.find((n) => n.threadId === "root")!;
      expect("progress" in rootNode).toBe(false);
      expect(fake.calls.some((call) => call.startsWith("getThreadRecords:root:plans"))).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "bounds future timestamps and honors exact 60s cutoff for root todos and direct children",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.child("root", "at-cutoff", "task-at-cutoff");
    fake.child("root", "past-cutoff", "task-past-cutoff");
    fake.child("root", "future-ended", "task-future-ended");
    for (const task of fake.threads.get("root")!.tasks) task.status = "completed";

    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
      for (const id of ["at-cutoff", "past-cutoff", "future-ended"] as const) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId: `task-${id}`,
          source: "delegate",
        });
        yield* store.todos.write(
          todoRow({
            threadId: id,
            id: `${id}-t`,
            title: id,
            status: "done",
            closedAt: "2026-12-05T11:59:00.000Z",
            closedBy: "agent",
          }),
        );
      }
      yield* store.markEnded("at-cutoff", "2026-12-05T11:59:00.000Z");
      yield* store.markEnded("past-cutoff", "2026-12-05T11:58:59.999Z");
      yield* store.markEnded("future-ended", "2026-12-05T12:10:00.000Z");

      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "root-cutoff",
          title: "Exact cutoff",
          status: "done",
          closedAt: "2026-12-05T11:59:00.000Z",
          closedBy: "agent",
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "root",
          id: "root-future",
          title: "Future closed",
          status: "done",
          closedAt: "2026-12-05T12:10:00.000Z",
          closedBy: "agent",
        }),
      );

      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      // Root counts only its own exact-cutoff todo (1/1); +10m future timestamps and child todos are excluded.
      expect(tree.nodes.find((n) => n.threadId === "root")?.progress).toEqual({
        done: 1,
        total: 1,
        ownDone: 1,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });
      expect(tree.nodes.find((n) => n.threadId === "at-cutoff")?.progress).toEqual({
        done: 1,
        total: 1,
        ownDone: 1,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "evaluates rollup eligibility independently of the 200-node display cut for unpicked legacy terminal and activeBackground descendants",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    // Fill >200 live direct children so additional descendants fall outside picked.
    const fillerCount = TREE_NODE_LIMIT + 2;
    for (let i = 0; i < fillerCount; i++) {
      fake.child("root", `live${i}`, `task-live${i}`);
    }
    fake.child("root", "legacy-branch", "task-legacy-branch");
    fake.child("legacy-branch", "legacy-unpicked", "task-legacy-unpicked");
    fake.child("root", "bg-branch", "task-bg-branch");
    fake.child("bg-branch", "bg-unpicked", "task-bg-unpicked");

    fake.threads.get("root")!.tasks[fillerCount]!.status = "completed";
    fake.threads.get("legacy-branch")!.tasks[0]!.status = "interrupted";
    fake.threads.get("root")!.tasks[fillerCount + 1]!.status = "completed";
    fake.threads.get("bg-branch")!.tasks[0]!.status = "completed";

    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "bg-unpicked"
          ? { ...shell, pendingBackgroundTasks: [{ id: "bg-1" }] }
          : shell
      ) as never;
    };

    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* TestClock.setTime(Date.parse("2026-12-05T10:00:00.000Z"));

      for (let i = 0; i < fillerCount; i++) {
        yield* store.upsertMember({
          threadId: `live${i}`,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId: `task-live${i}`,
          source: "delegate",
        });
      }
      // legacy-branch ended long ago; legacy-unpicked has endedAt: null + interrupted status + old createdAt.
      yield* store.upsertMember({
        threadId: "legacy-branch",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-legacy-branch",
        source: "delegate",
      });
      yield* store.markEnded("legacy-branch", "2026-12-05T10:05:00.000Z");
      yield* store.upsertMember({
        threadId: "legacy-unpicked",
        rootThreadId: "root",
        parentThreadId: "legacy-branch",
        depth: 2,
        kind: "subagent",
        taskId: "task-legacy-unpicked",
        source: "delegate",
      });

      // bg-branch and bg-unpicked both ended long ago, but bg-unpicked still has activeBackground > 0.
      yield* store.upsertMember({
        threadId: "bg-branch",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "task-bg-branch",
        source: "delegate",
      });
      yield* store.markEnded("bg-branch", "2026-12-05T10:05:00.000Z");
      yield* store.upsertMember({
        threadId: "bg-unpicked",
        rootThreadId: "root",
        parentThreadId: "bg-branch",
        depth: 2,
        kind: "subagent",
        taskId: "task-bg-unpicked",
        source: "delegate",
      });
      yield* store.markEnded("bg-unpicked", "2026-12-05T10:05:00.000Z");

      yield* store.todos.write(
        todoRow({
          threadId: "legacy-branch",
          id: "lb-1",
          title: "Old legacy branch work",
          status: "done",
          closedAt: "2026-12-05T10:05:00.000Z",
          closedBy: "agent",
          checklist: [
            { id: "c1", text: "1", done: true },
            { id: "c2", text: "2", done: true },
            { id: "c3", text: "3", done: true },
          ],
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "bg-unpicked",
          id: "bg-1",
          title: "Background job progress",
          status: "in_progress",
          checklist: [
            { id: "c1", text: "1", done: true },
            { id: "c2", text: "2", done: false },
          ],
        }),
      );

      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const pickedIds = new Set(tree.nodes.map((n) => n.threadId as string));
      expect(tree.truncated).toBe(true);
      expect(pickedIds.has("legacy-unpicked")).toBe(false);
      expect(pickedIds.has("bg-unpicked")).toBe(false);

      // Root has no own todos, and unpicked children do not feed into root progress.
      expect("progress" in tree.nodes.find((n) => n.threadId === "root")!).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "prefers a live or newer native todo list over an untouched 0/N self t3_todos checklist on non-root nodes",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.child("root", "live-worker", "task-live-worker");
    fake.child("root", "finished-worker", "task-finished-worker");
    fake.child("root", "resumed-worker", "task-resumed-worker");
    fake.child("root", "active-todo-worker", "task-active-todo-worker");
    fake.child("root", "delegating-lead", "task-delegating-lead");

    fake.records.set("live-worker", {
      plans: [
        {
          id: "plan-live",
          threadId: "live-worker",
          runId: "run-live",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "1", status: "completed" },
            { text: "2", status: "completed" },
            { text: "3", status: "completed" },
            { text: "4", status: "completed" },
            { text: "5", status: "running" },
          ],
        },
      ],
      runs: [{ id: "run-live", ordinal: 1, status: "running", completedAt: null }],
    });
    fake.records.set("finished-worker", {
      plans: [
        {
          id: "plan-finished",
          threadId: "finished-worker",
          runId: "run-finished",
          kind: "todo_list",
          status: "completed",
          steps: [
            { text: "1", status: "completed" },
            { text: "2", status: "completed" },
            { text: "3", status: "completed" },
          ],
        },
      ],
      runs: [
        {
          id: "run-finished",
          ordinal: 1,
          status: "completed",
          completedAt: DateTime.makeUnsafe("2026-12-05T10:15:00.000Z"),
        },
      ],
    });
    fake.records.set("resumed-worker", {
      plans: [
        {
          id: "plan-old",
          threadId: "resumed-worker",
          runId: "run-old",
          kind: "todo_list",
          status: "completed",
          steps: [
            { text: "old 1", status: "completed" },
            { text: "old 2", status: "completed" },
          ],
        },
      ],
      runs: [
        {
          id: "run-old",
          ordinal: 1,
          status: "completed",
          completedAt: DateTime.makeUnsafe("2026-12-05T10:00:00.000Z"),
        },
      ],
    });
    fake.records.set("active-todo-worker", {
      plans: [
        {
          id: "plan-ignored",
          threadId: "active-todo-worker",
          runId: "run-ignored",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "1", status: "completed" },
            { text: "2", status: "completed" },
            { text: "3", status: "completed" },
            { text: "4", status: "completed" },
          ],
        },
      ],
      runs: [{ id: "run-ignored", ordinal: 1, status: "running", completedAt: null }],
    });
    fake.records.set("delegating-lead", {
      plans: [
        {
          id: "plan-lead-ignored",
          threadId: "delegating-lead",
          runId: "run-lead-ignored",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "1", status: "completed" },
            { text: "2", status: "completed" },
          ],
        },
      ],
      runs: [{ id: "run-lead-ignored", ordinal: 1, status: "running", completedAt: null }],
    });

    return Effect.gen(function* () {
      const store = yield* OrchStore;
      resetTreeCacheForTests();
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));

      for (const id of [
        "live-worker",
        "finished-worker",
        "resumed-worker",
        "active-todo-worker",
        "delegating-lead",
      ] as const) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId: `task-${id}`,
          source: "delegate",
        });
      }

      const fivePending = [
        { id: "c1", text: "1", done: false },
        { id: "c2", text: "2", done: false },
        { id: "c3", text: "3", done: false },
        { id: "c4", text: "4", done: false },
        { id: "c5", text: "5", done: false },
      ];
      yield* store.todos.write(
        todoRow({
          threadId: "live-worker",
          id: "w-live",
          title: "Untouched self checklist",
          updatedAt: "2026-12-05T11:55:00.000Z",
          checklist: fivePending,
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "finished-worker",
          id: "w-finished",
          title: "Untouched self checklist from before run finished",
          updatedAt: "2026-12-05T10:05:00.000Z",
          checklist: fivePending,
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "resumed-worker",
          id: "w-resumed",
          title: "Fresh checklist created after old run completed",
          updatedAt: "2026-12-05T11:59:00.000Z",
          checklist: fivePending,
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "active-todo-worker",
          id: "w-active",
          title: "Active t3_todos checklist",
          status: "in_progress",
          updatedAt: "2026-12-05T11:55:00.000Z",
          checklist: [
            { id: "c1", text: "1", done: true },
            { id: "c2", text: "2", done: false },
            { id: "c3", text: "3", done: false },
          ],
        }),
      );
      yield* store.todos.write(
        todoRow({
          threadId: "delegating-lead",
          id: "l-delegated",
          title: "Delegated lane",
          status: "in_progress",
          ownerThreadId: "live-worker",
          updatedAt: "2026-12-05T11:55:00.000Z",
        }),
      );

      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const byId = new Map(tree.nodes.map((node) => [node.threadId as string, node]));

      // Live run overrides untouched 0/5 self checklist -> 4/5.
      expect(byId.get("live-worker")?.progress).toEqual({
        done: 4,
        total: 5,
        ownDone: 4,
        ownTotal: 5,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Run that completed after the untouched self checklist keeps 3/3 even 2h later.
      expect(byId.get("finished-worker")?.progress).toEqual({
        done: 3,
        total: 3,
        ownDone: 3,
        ownTotal: 3,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Old run completed before fresh 0/5 self checklist does NOT resurrect -> keeps 0/5.
      expect(byId.get("resumed-worker")?.progress).toEqual({
        done: 0,
        total: 5,
        ownDone: 0,
        ownTotal: 5,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // t3_todos with progress (1/3) stays authoritative over native.
      expect(byId.get("active-todo-worker")?.progress).toEqual({
        done: 1,
        total: 3,
        ownDone: 1,
        ownTotal: 3,
        childrenDone: 0,
        childrenTotal: 0,
      });
      // Delegated 0/1 t3_todos on a lead stays authoritative over native.
      expect(byId.get("delegating-lead")?.progress).toEqual({
        done: 0,
        total: 1,
        ownDone: 0,
        ownTotal: 1,
        childrenDone: 0,
        childrenTotal: 0,
      });
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "does not resurrect an old completed native todo list when a native-only root starts a new active run",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.records.set("root", {
      plans: [
        {
          id: "plan-old-run",
          threadId: "root",
          runId: "run-1",
          kind: "todo_list",
          status: "completed",
          steps: [
            { text: "old 1", status: "completed" },
            { text: "old 2", status: "completed" },
          ],
        },
      ],
      runs: [
        {
          id: "run-1",
          ordinal: 1,
          status: "completed",
          completedAt: DateTime.makeUnsafe("2026-12-05T10:00:00.000Z"),
        },
        {
          id: "run-2",
          ordinal: 2,
          status: "running",
          completedAt: null,
        },
      ],
    });
    return Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));
      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const rootNode = tree.nodes.find((n) => n.threadId === "root")!;
      expect(rootNode.status).toBe("working");
      expect("progress" in rootNode).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "scopes native-only root progress to the list's owning run lifecycle and 60s expiry even with warm cache",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    let rootShellStatus: "running" | "idle" = "running";
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "root" && rootShellStatus === "idle"
          ? { ...shell, status: "idle", activityRunStatus: null }
          : shell
      ) as never;
    };
    fake.records.set("root", {
      plans: [
        {
          id: "plan-active-run",
          threadId: "root",
          runId: "run-1",
          kind: "todo_list",
          status: "active",
          steps: [
            { text: "step 1", status: "completed" },
            { text: "step 2", status: "pending" },
          ],
        },
      ],
      runs: [
        {
          id: "run-1",
          ordinal: 1,
          status: "running",
          completedAt: null,
        },
      ],
    });
    return Effect.gen(function* () {
      resetTreeCacheForTests();
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:00.000Z"));

      const whileRunning = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      expect(whileRunning.nodes.find((n) => n.threadId === "root")?.progress).toEqual({
        done: 1,
        total: 2,
        ownDone: 1,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });

      // Owning run finishes at 11:59:30 and root returns to idle.
      rootShellStatus = "idle";
      fake.records.set("root", {
        plans: [
          {
            id: "plan-active-run",
            threadId: "root",
            runId: "run-1",
            kind: "todo_list",
            status: "completed",
            steps: [
              { text: "step 1", status: "completed" },
              { text: "step 2", status: "completed" },
            ],
          },
        ],
        runs: [
          {
            id: "run-1",
            ordinal: 1,
            status: "completed",
            completedAt: DateTime.makeUnsafe("2026-12-05T11:59:30.000Z"),
          },
        ],
      });
      noteTreeEvent({
        threadId: ThreadId.make("root"),
        type: "run.updated",
        payload: {},
      } as never);

      const withinGrace = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      expect(withinGrace.nodes.find((n) => n.threadId === "root")?.progress).toEqual({
        done: 2,
        total: 2,
        ownDone: 2,
        ownTotal: 2,
        childrenDone: 0,
        childrenTotal: 0,
      });

      // Past 60s from owning run completedAt, progress expires without a cache flush.
      yield* TestClock.setTime(Date.parse("2026-12-05T12:00:31.000Z"));
      fake.calls.length = 0;
      const afterExpiry = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
        progress: true,
      });
      const rootNode = afterExpiry.nodes.find((n) => n.threadId === "root")!;
      expect("progress" in rootNode).toBe(false);
      expect(fake.calls.some((call) => call.startsWith("getThreadRecords:root:plans"))).toBe(false);
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect("omits ended members when includeEnded is false and keeps them when true", () => {
  const fake = new FakeWorld();
  fake.add("root");
  fake.child("root", "live", "task-live");
  fake.child("root", "done", "task-done");
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    yield* store.upsertMember({
      threadId: "live",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-live",
      source: "delegate",
    });
    yield* store.upsertMember({
      threadId: "done",
      rootThreadId: "root",
      parentThreadId: "root",
      depth: 1,
      kind: "subagent",
      taskId: "task-done",
      source: "delegate",
    });
    yield* store.markEnded("done", "2026-01-01T00:00:00.000Z");

    const liveOnly = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      includeEnded: false,
    });
    expect(liveOnly.nodes.map((node) => node.threadId)).toEqual(["root", "live"]);

    const withEnded = yield* buildTree({
      rootThreadId: "root",
      scopeThreadId: "root",
      focus: "all",
      includeEnded: true,
    });
    expect(withEnded.nodes.map((node) => node.threadId)).toEqual(["root", "live", "done"]);
  }).pipe(Effect.provide(env(fake)));
});
