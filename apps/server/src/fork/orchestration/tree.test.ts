import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as Stream from "effect/Stream";

import * as McpToolAccess from "../../mcp/McpToolAccess.ts";
import { handlersLayer, OrchToolkit } from "./mcp.ts";
import { handleStoredEvent } from "./membership.ts";
import { member, Phase3World, scopeFor } from "./phase3.testkit.ts";
import { OrchStore } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";
import type { TodoRow } from "./todoStore.ts";
import { activeWithAncestors, buildTree, compactTreeLine, orderDepthFirst } from "./tree.ts";
import { noteTreeEvent, resetTreeCacheForTests } from "./treeCache.ts";
import { TREE_NODE_LIMIT, type TreeNode } from "./wire.ts";

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

const idleRunWorld = () => {
  const fake = new FakeWorld();
  const origShellOf = fake.shellOf.bind(fake);
  fake.shellOf = (id) => {
    const shell = origShellOf(id) as Record<string, unknown> | null;
    return (shell === null ? null : { ...shell, activeRunId: null }) as never;
  };
  return fake;
};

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
  const fake = idleRunWorld();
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
  const fake = idleRunWorld();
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
        askerTaskId: null,
        askerRunId: null,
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
      occurredAt: DateTime.makeUnsafe(0),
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
        sinceAt: expect.any(Number),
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
  const fake = idleRunWorld();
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
      occurredAt: DateTime.makeUnsafe(0),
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

it.effect(
  "reports working or input for a child with an active run even when its recorded task is completed",
  () => {
    const fake = new FakeWorld();
    fake.add("root");
    fake.child("root", "kid", "task-kid");
    fake.threads.get("root")!.tasks[0]!.status = "completed";
    let kidActiveRunId: string | null = "run-2";
    let kidStatus = "running";
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "kid"
          ? { ...shell, activeRunId: kidActiveRunId, status: kidStatus }
          : shell
      ) as never;
    };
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
      yield* store.markEnded("kid", "2026-01-01T00:00:00.000Z");

      const running = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(running.nodes.find((n) => n.threadId === "kid")?.status).toBe("working");

      fake.pendingRequests.set("kid", "approval");
      noteTreeEvent({
        threadId: ThreadId.make("kid"),
        type: "run.updated",
        payload: {},
      } as never);
      const needsInput = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(needsInput.nodes.find((n) => n.threadId === "kid")?.status).toBe("input");

      fake.pendingRequests.delete("kid");
      kidActiveRunId = null;
      kidStatus = "idle";
      noteTreeEvent({
        threadId: ThreadId.make("kid"),
        type: "run.updated",
        payload: {},
      } as never);
      const settled = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(settled.nodes.find((n) => n.threadId === "kid")?.status).toBe("completed");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "keeps an older ended child with a live follow-up run across >1,000 SQL and 200-node truncation",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "old-working", "task-old-working");
    fake.child("root", "old-waiting", "task-old-waiting");
    for (const task of fake.threads.get("root")!.tasks) task.status = "completed";
    const total = 1_050;
    for (let index = 0; index < total; index++) {
      fake.child("root", `m${index}`, `task-m${index}`);
      fake.threads.get("root")!.tasks.at(-1)!.status = "completed";
    }
    fake.liveRunThreads.add("old-working");
    fake.liveRunThreads.add("old-waiting");
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      if (shell === null) return null as never;
      if (id === "old-working") {
        return {
          ...shell,
          activeRunId: "run-2",
          status: "running",
          activityRunStatus: "running",
        } as never;
      }
      if (id === "old-waiting") {
        return {
          ...shell,
          activeRunId: null,
          status: "idle",
          activityRunStatus: "waiting",
        } as never;
      }
      return shell as never;
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const id of ["old-working", "old-waiting"]) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId: `task-${id}`,
          source: "delegate",
        });
        yield* store.markEnded(id, "2026-01-01T00:00:00.000Z");
      }
      yield* TestClock.adjust("1 second");
      for (let index = 0; index < total; index++) {
        yield* store.upsertMember({
          threadId: `m${index}`,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId: `task-m${index}`,
          source: "delegate",
        });
        yield* store.markEnded(`m${index}`, "2026-01-01T00:01:00.000Z");
      }
      const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
      expect(tree.truncated).toBe(true);
      expect(tree.nodes).toHaveLength(TREE_NODE_LIMIT);
      expect(tree.nodes.find((n) => n.threadId === "old-working")?.status).toBe("working");
      expect(tree.nodes.find((n) => n.threadId === "old-waiting")?.status).toBe("waiting");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "reports waiting and input for an ended child with activityRunStatus waiting and activeRunId null",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "kid", "task-kid");
    fake.threads.get("root")!.tasks[0]!.status = "completed";
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "kid"
          ? { ...shell, activeRunId: null, status: "idle", activityRunStatus: "waiting" }
          : shell
      ) as never;
    };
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
      yield* store.markEnded("kid", "2026-01-01T00:00:00.000Z");

      const waiting = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(waiting.nodes.find((n) => n.threadId === "kid")?.status).toBe("waiting");

      fake.pendingRequests.set("kid", "user_input");
      noteTreeEvent({
        threadId: ThreadId.make("kid"),
        type: "runtime-request.updated",
        payload: {},
      } as never);
      const needsInput = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(needsInput.nodes.find((n) => n.threadId === "kid")?.status).toBe("input");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "distinguishes a lingering cancelling run from a newer follow-up run on cancelled and interrupted tasks",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "c-cancel", "task-cancel");
    fake.child("root", "c-int", "task-int");
    fake.threads.get("root")!.tasks[0]!.status = "cancelled";
    fake.threads.get("root")!.tasks[1]!.status = "interrupted";
    let startedAt = DateTime.makeUnsafe("2026-01-01T00:04:00.000Z");
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && (id === "c-cancel" || id === "c-int")
          ? {
              ...shell,
              activeRunId: "run-1",
              status: "running",
              activityRunStatus: "running",
              activityRunStartedAt: startedAt,
            }
          : shell
      ) as never;
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const [id, taskId] of [
        ["c-cancel", "task-cancel"],
        ["c-int", "task-int"],
      ] as const) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId,
          source: "delegate",
        });
        yield* store.markEnded(id, "2026-01-01T00:05:00.000Z");
      }
      fake.pendingRequests.set("c-cancel", "approval");

      const lingering = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(lingering.nodes.find((n) => n.threadId === "c-cancel")?.status).toBe("cancelled");
      expect(lingering.nodes.find((n) => n.threadId === "c-int")?.status).toBe("interrupted");

      startedAt = DateTime.makeUnsafe("2026-01-01T00:06:00.000Z");
      for (const id of ["c-cancel", "c-int"]) {
        noteTreeEvent({ threadId: ThreadId.make(id), type: "run.updated", payload: {} } as never);
      }
      const resumed = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(resumed.nodes.find((n) => n.threadId === "c-cancel")?.status).toBe("input");
      expect(resumed.nodes.find((n) => n.threadId === "c-int")?.status).toBe("working");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "keeps cancelled and interrupted task status before follower writes endedAt even with lingering activeRunId or request",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "c-cancel", "task-cancel");
    fake.child("root", "c-int", "task-int");
    fake.threads.get("root")!.tasks[0]!.status = "cancelled";
    fake.threads.get("root")!.tasks[1]!.status = "interrupted";
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && (id === "c-cancel" || id === "c-int")
          ? {
              ...shell,
              activeRunId: "run-1",
              status: "running",
              activityRunStatus: "running",
              activityRunStartedAt: DateTime.makeUnsafe("2026-01-01T00:04:00.000Z"),
            }
          : shell
      ) as never;
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const [id, taskId] of [
        ["c-cancel", "task-cancel"],
        ["c-int", "task-int"],
      ] as const) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId,
          source: "delegate",
        });
      }
      fake.pendingRequests.set("c-cancel", "approval");

      const tree = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(tree.nodes.find((n) => n.threadId === "c-cancel")?.status).toBe("cancelled");
      expect(tree.nodes.find((n) => n.threadId === "c-int")?.status).toBe("interrupted");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "resolves working or input while keeping openQuestion when a blocking question coexists with a live follow-up",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "kid", "task-kid");
    fake.threads.get("root")!.tasks[0]!.status = "completed";
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "kid"
          ? { ...shell, activeRunId: "run-2", status: "running", activityRunStatus: "running" }
          : shell
      ) as never;
    };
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
      yield* store.markEnded("kid", "2026-01-01T00:00:00.000Z");
      yield* store.questions.ask({
        questionId: "q-block",
        rootThreadId: "root",
        askerThreadId: "kid",
        askerTaskId: null,
        askerRunId: null,
        askerDepth: 1,
        targetThreadId: "root",
        question: "Need decision",
        context: null,
        options: [],
        blocking: true,
        requestNamespace: "provider:kid",
        clientRequestId: undefined,
        noteText: "note",
      });

      const working = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(working.nodes.find((n) => n.threadId === "kid")).toMatchObject({
        status: "working",
        openQuestion: { questionId: "q-block", toThreadId: "root", blocking: true },
      });

      fake.pendingRequests.set("kid", "approval");
      noteTreeEvent({
        threadId: ThreadId.make("kid"),
        type: "runtime-request.updated",
        payload: {},
      } as never);
      const needsInput = yield* buildTree({
        rootThreadId: "root",
        scopeThreadId: "root",
        focus: "all",
      });
      expect(needsInput.nodes.find((n) => n.threadId === "kid")).toMatchObject({
        status: "input",
        openQuestion: { questionId: "q-block", toThreadId: "root", blocking: true },
      });
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "renders a healed zombie as completed while fresh, resumed and disposed-delivery tasks stay working",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "healed", "zombie");
    fake.child("root", "fresh", "task-fresh");
    fake.child("root", "resumed", "task-resumed");
    fake.child("root", "disposed", "task-disposed");
    const tasks = fake.threads.get("root")!.tasks;
    tasks.push({ id: "t3", childThreadId: "healed", status: "completed" });
    tasks.find((task) => task.id === "task-resumed")!.status = "completed";
    tasks.find((task) => task.id === "task-disposed")!.disposed = true;
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "resumed"
          ? {
              ...shell,
              activeRunId: "run-2",
              status: "running",
              activityRunStatus: "running",
              activityRunStartedAt: DateTime.makeUnsafe("2026-01-01T00:06:00.000Z"),
            }
          : shell
      ) as never;
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      for (const [id, taskId] of [
        ["healed", "zombie"],
        ["fresh", "task-fresh"],
        ["resumed", "task-resumed"],
        ["disposed", "task-disposed"],
      ] as const) {
        yield* store.upsertMember({
          threadId: id,
          rootThreadId: "root",
          parentThreadId: "root",
          depth: 1,
          kind: "subagent",
          taskId,
          source: "follower",
        });
      }
      yield* store.markEnded("resumed", "2026-01-01T00:05:00.000Z");
      const statusesOf = (tree: {
        readonly nodes: ReadonlyArray<{ readonly threadId: string; readonly status: string }>;
      }) => new Map(tree.nodes.map((node) => [node.threadId, node.status] as const));
      const before = statusesOf(
        yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" }),
      );
      expect(before.get("healed")).toBe("working");

      tasks.find((task) => task.id === "zombie")!.status = "interrupted";
      yield* handleStoredEvent({
        sequence: 20,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          payload: {
            id: "zombie",
            threadId: "root",
            childThreadId: "healed",
            origin: "app_owned",
            status: "interrupted",
          },
        },
      } as never);
      expect(yield* store.getMember("healed")).toMatchObject({ taskId: "t3" });

      const after = statusesOf(
        yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" }),
      );
      expect(after.get("healed")).toBe("completed");
      expect(after.get("fresh")).toBe("working");
      expect(after.get("resumed")).toBe("working");
      expect(after.get("disposed")).toBe("working");
    }).pipe(Effect.provide(env(fake)));
  },
);

it.effect(
  "terminal handoff to an interrupted sibling keeps a direct run resumed after its completedAt working",
  () => {
    const fake = idleRunWorld();
    fake.add("root");
    fake.child("root", "healed", "zombie");
    const tasks = fake.threads.get("root")!.tasks;
    tasks.push({
      id: "t3",
      childThreadId: "healed",
      status: "interrupted",
      completedAt: "2026-01-01T00:05:00.000Z",
    });
    const origShellOf = fake.shellOf.bind(fake);
    fake.shellOf = (id) => {
      const shell = origShellOf(id) as Record<string, unknown> | null;
      return (
        shell !== null && id === "healed"
          ? {
              ...shell,
              activeRunId: "run-resumed",
              status: "running",
              activityRunStatus: "running",
              activityRunStartedAt: DateTime.makeUnsafe("2026-01-01T00:06:00.000Z"),
            }
          : shell
      ) as never;
    };
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      yield* store.upsertMember({
        threadId: "healed",
        rootThreadId: "root",
        parentThreadId: "root",
        depth: 1,
        kind: "subagent",
        taskId: "zombie",
        source: "follower",
      });
      tasks[0]!.status = "completed";
      yield* handleStoredEvent({
        sequence: 20,
        commandId: null,
        event: {
          type: "subagent.updated",
          threadId: "root",
          occurredAt: DateTime.makeUnsafe("2026-01-01T00:07:00.000Z"),
          payload: {
            id: "zombie",
            threadId: "root",
            childThreadId: "healed",
            origin: "app_owned",
            status: "completed",
          },
        },
      } as never);
      expect(yield* store.getMember("healed")).toMatchObject({
        taskId: "t3",
        endedAt: "2026-01-01T00:05:00.000Z",
      });
      const tree = yield* buildTree({ rootThreadId: "root", scopeThreadId: "root", focus: "all" });
      expect(tree.nodes.find((node) => node.threadId === "healed")?.status).toBe("working");
    }).pipe(Effect.provide(env(fake)));
  },
);

const treeNode = (over: Partial<TreeNode> & Pick<TreeNode, "threadId">): TreeNode => ({
  taskId: null,
  parentThreadId: null,
  depth: 0,
  kind: "subagent",
  title: over.threadId,
  link: `<t3-thread://${over.threadId}>`,
  status: "completed",
  providerInstanceId: "codex",
  model: null,
  effort: null,
  tokens: { total: 0, unknown: false },
  role: null,
  failedOver: false,
  todo: null,
  flags: [],
  activeBackground: 0,
  pendingQuestion: false,
  pendingRequestKind: null,
  openQuestion: null,
  questionsToAnswer: 0,
  startedAt: null,
  endedAt: null,
  ...over,
});

const ids = (nodes: ReadonlyArray<TreeNode>) => nodes.map((node) => node.threadId as string);

it("keeps active nodes, their ancestors and the scope node in tree order", () => {
  const nodes = [
    treeNode({ threadId: "root" as never, status: "idle" }),
    treeNode({ threadId: "a" as never, parentThreadId: "root" as never, depth: 1 }),
    treeNode({ threadId: "a1" as never, parentThreadId: "a" as never, depth: 2 }),
    treeNode({
      threadId: "a2" as never,
      parentThreadId: "a" as never,
      depth: 2,
      status: "input",
    }),
    treeNode({ threadId: "b" as never, parentThreadId: "root" as never, depth: 1 }),
    treeNode({
      threadId: "b1" as never,
      parentThreadId: "b" as never,
      depth: 2,
      activeBackground: 2,
    }),
    treeNode({ threadId: "c" as never, parentThreadId: "root" as never, depth: 1 }),
    treeNode({ threadId: "c1" as never, parentThreadId: "c" as never, depth: 2, status: "failed" }),
    treeNode({ threadId: "d" as never, parentThreadId: "root" as never, depth: 1, status: "idle" }),
  ];
  expect(ids(activeWithAncestors(nodes, "root"))).toEqual(["root", "a", "a2", "b", "b1"]);
  for (const status of ["starting", "working", "waiting", "input"] as const) {
    const live = [
      treeNode({ threadId: "root" as never }),
      treeNode({ threadId: "x" as never, parentThreadId: "root" as never, depth: 1, status }),
      treeNode({ threadId: "y" as never, parentThreadId: "root" as never, depth: 1 }),
    ];
    expect(ids(activeWithAncestors(live, "root"))).toEqual(["root", "x"]);
  }
  expect(ids(activeWithAncestors(nodes.slice(1), "c"))).toEqual(["a", "a2", "b", "b1", "c"]);
});

it("keeps only the scope node when nothing is active", () => {
  const nodes = [
    treeNode({ threadId: "s" as never, depth: 1 }),
    treeNode({ threadId: "k" as never, parentThreadId: "s" as never, depth: 2 }),
  ];
  expect(ids(activeWithAncestors(nodes, "s"))).toEqual(["s"]);
});

it("formats compact lines with indent, role, tokens and markers", () => {
  const base = treeNode({
    threadId: "n" as never,
    depth: 3,
    status: "working",
    title: "Fix it",
    link: "<t3-thread://n>",
    role: { slug: "implementer", label: "Implementer", glyph: "code", tint: "blue" } as never,
    tokens: { total: 12_345, unknown: false },
  });
  expect(compactTreeLine(base, 1)).toBe(
    "    [working] Fix it (implementer · 12.3k tok) <t3-thread://n>",
  );
  expect(compactTreeLine(base, 3)).toBe(
    "[working] Fix it (implementer · 12.3k tok) <t3-thread://n>",
  );
  expect(compactTreeLine(base, 9).startsWith("[working]")).toBe(true);
  expect(
    compactTreeLine({ ...base, role: null, tokens: { total: 450, unknown: false } }, 3),
  ).toContain("(agent · 450 tok)");
  expect(compactTreeLine({ ...base, tokens: { total: 1_250_000, unknown: false } }, 3)).toContain(
    "1.3M tok",
  );
  expect(compactTreeLine({ ...base, tokens: { total: 0, unknown: true } }, 3)).toContain(
    "(implementer · ?)",
  );
  expect(compactTreeLine({ ...base, activeBackground: 2, pendingQuestion: true }, 3)).toBe(
    "[working] Fix it (implementer · 12.3k tok · bg 2 · asks) <t3-thread://n>",
  );
});

it("caps long titles at 80 characters and flattens whitespace", () => {
  const line = compactTreeLine(
    treeNode({ threadId: "n" as never, title: `${"x".repeat(100)}\nnext\tline` }),
    0,
  );
  const title = line.slice("[completed] ".length, line.indexOf(" (agent"));
  expect([...title]).toHaveLength(80);
  expect(title.endsWith("…")).toBe(true);
  expect(compactTreeLine(treeNode({ threadId: "n" as never, title: "a\n b\t\tc" }), 0)).toContain(
    "[completed] a b c (",
  );
});

const dfNode = (threadId: string, parentThreadId: string | null, depth: number) =>
  treeNode({ threadId: threadId as never, parentThreadId: parentThreadId as never, depth });

const dfIds = (entries: ReadonlyArray<{ readonly node: TreeNode; readonly depth: number }>) =>
  entries.map((entry) => entry.node.threadId);

it("orders breadth-first siblings depth-first so each child follows its parent", () => {
  const bfs = [
    dfNode("root", null, 0),
    dfNode("a", "root", 1),
    dfNode("b", "root", 1),
    dfNode("a1", "a", 2),
    dfNode("b1", "b", 2),
  ];
  expect(dfIds(orderDepthFirst(bfs))).toEqual(["root", "a", "a1", "b", "b1"]);
  expect(orderDepthFirst(bfs).map((entry) => entry.depth)).toEqual([0, 1, 2, 1, 2]);
});

it("orders multi-level nesting in preorder and keeps sibling order", () => {
  const bfs = [
    dfNode("root", null, 0),
    dfNode("a", "root", 1),
    dfNode("b", "root", 1),
    dfNode("a1", "a", 2),
    dfNode("a2", "a", 2),
    dfNode("b1", "b", 2),
    dfNode("a1x", "a1", 3),
    dfNode("a2x", "a2", 3),
    dfNode("a1y", "a1", 3),
  ];
  expect(dfIds(orderDepthFirst(bfs))).toEqual([
    "root",
    "a",
    "a1",
    "a1x",
    "a1y",
    "a2",
    "a2x",
    "b",
    "b1",
  ]);
});

it("treats nodes whose parent is outside the list as displayed roots at depth 0", () => {
  const scoped = [
    dfNode("root", null, 0),
    dfNode("b", "root", 1),
    dfNode("orphan", "missing-parent", 2),
    dfNode("orphan-child", "orphan", 3),
  ];
  const ordered = orderDepthFirst(scoped);
  expect(dfIds(ordered)).toEqual(["root", "b", "orphan", "orphan-child"]);
  expect(ordered.map((entry) => entry.depth)).toEqual([0, 1, 0, 1]);
  expect(orderDepthFirst([])).toEqual([]);
});

it("never loops or drops nodes on cycles and duplicates", () => {
  const cyclic = [dfNode("x", "y", 1), dfNode("y", "x", 1), dfNode("z", "z", 1)];
  expect(dfIds(orderDepthFirst(cyclic)).toSorted()).toEqual(["x", "y", "z"]);
  const dup = [dfNode("r", null, 0), dfNode("r", null, 0), dfNode("c", "r", 1)];
  expect(dfIds(orderDepthFirst(dup))).toEqual(["r", "c"]);
});

const ROOT = "thread:tree-root";
const LIVE = "thread:tree-live";
const LIVE_LEAF = "thread:tree-live-leaf";
const DONE_LEAF = "thread:tree-done-leaf";
const DONE = "thread:tree-done";
const DEAD = "thread:tree-dead";
const DEAD_LEAF = "thread:tree-dead-leaf";

const treeWorld = () =>
  new Phase3World()
    .working(ROOT)
    .working(LIVE)
    .working(LIVE_LEAF)
    .idle(DONE_LEAF)
    .idle(DONE)
    .idle(DEAD)
    .idle(DEAD_LEAF)
    .task(ROOT, { id: "task-live", childThreadId: LIVE, status: "running" })
    .task(ROOT, { id: "task-done", childThreadId: DONE, status: "completed" })
    .task(ROOT, { id: "task-dead", childThreadId: DEAD, status: "completed" })
    .task(LIVE, { id: "task-live-leaf", childThreadId: LIVE_LEAF, status: "running" })
    .task(LIVE, { id: "task-done-leaf", childThreadId: DONE_LEAF, status: "completed" })
    .task(DEAD, { id: "task-dead-leaf", childThreadId: DEAD_LEAF, status: "completed" });

const callTree = (params: Record<string, unknown>, world: Phase3World = treeWorld()) =>
  Effect.gen(function* () {
    yield* member(LIVE, ROOT, ROOT, { taskId: "task-live" });
    yield* member(LIVE_LEAF, LIVE, ROOT, { taskId: "task-live-leaf" });
    yield* member(DONE_LEAF, LIVE, ROOT, { taskId: "task-done-leaf" });
    yield* member(DONE, ROOT, ROOT, { taskId: "task-done" });
    yield* member(DEAD, ROOT, ROOT, { taskId: "task-dead" });
    yield* member(DEAD_LEAF, DEAD, ROOT, { taskId: "task-dead-leaf" });
    const toolkit = yield* OrchToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_tree", params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    return parts.at(-1)!.result as Record<string, any>;
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
        Layer.provideMerge(Layer.mergeAll(scopeFor(ROOT), world.layer, layerWithRoots([ROOT]))),
      ),
    ),
  );

it.effect("returns full nodes and no lines by default", () =>
  Effect.gen(function* () {
    const result = yield* callTree({});
    expect(result.lines).toBeUndefined();
    expect(result.nodes.map((node: TreeNode) => node.depth)).toEqual([0, 1, 1, 1, 2, 2, 2]);
    expect(result.nodes.map((node: TreeNode) => node.threadId).toSorted()).toEqual(
      [ROOT, LIVE, DONE, DEAD, LIVE_LEAF, DONE_LEAF, DEAD_LEAF].toSorted(),
    );
    expect(result.nodes[0]).toHaveProperty("tokens");
    expect(result.nodes[0]).toHaveProperty("flags");
    const explicit = yield* callTree({ compact: false, activeOnly: false });
    expect(explicit).toEqual(result);
  }),
);

it.effect("activeOnly keeps live nodes with their ancestors and drops finished subtrees", () =>
  Effect.gen(function* () {
    const result = yield* callTree({ activeOnly: true });
    expect(result.lines).toBeUndefined();
    expect(result.nodes.map((node: TreeNode) => [node.threadId, node.status])).toEqual([
      [ROOT, "working"],
      [LIVE, "working"],
      [LIVE_LEAF, "working"],
    ]);
  }),
);

it.effect("compact returns indented lines and omits nodes", () =>
  Effect.gen(function* () {
    const full = yield* callTree({});
    const result = yield* callTree({ compact: true });
    expect(result.nodes).toBeUndefined();
    expect(result.lines).toEqual(
      orderDepthFirst<TreeNode>(full.nodes).map(({ node, depth }) =>
        compactTreeLine(node, 0, depth),
      ),
    );
    expect(result.lines).toHaveLength(full.nodes.length);
    expect(result.lines.map((line: string) => line.match(/^ */)![0].length).toSorted()).toEqual([
      0, 2, 2, 2, 4, 4, 4,
    ]);
    expect(result.lines[0]).toMatch(/^\[working\] /);
    expect(result.lines.every((line: string) => line.includes("(agent · "))).toBe(true);
  }),
);

it.effect("compact with activeOnly returns only the live path", () =>
  Effect.gen(function* () {
    const result = yield* callTree({ compact: true, activeOnly: true });
    expect(result.nodes).toBeUndefined();
    expect(result.lines).toHaveLength(3);
    expect(result.lines.map((line: string) => line.match(/^ */)![0].length)).toEqual([0, 2, 4]);
  }),
);

it.effect("compact with activeOnly collapses to the scope line when nothing below is active", () =>
  Effect.gen(function* () {
    const world = treeWorld().idle(ROOT).idle(LIVE).idle(LIVE_LEAF);
    const result = yield* callTree({ compact: true, activeOnly: true, threadId: DEAD }, world);
    expect(result.nodes).toBeUndefined();
    expect(result.lines).toHaveLength(1);
    expect(result.lines[0]).toMatch(/^\[\w+\] /);
  }),
);

const BR_ROOT = "thread:br-root";
const BR_A = "thread:br-a";
const BR_A1 = "thread:br-a1";
const BR_B = "thread:br-b";
const BR_B1 = "thread:br-b1";

const branchedWorld = () =>
  new Phase3World()
    .working(BR_ROOT)
    .working(BR_A)
    .working(BR_A1)
    .idle(BR_B)
    .working(BR_B1)
    .task(BR_ROOT, { id: "task-br-a", childThreadId: BR_A, status: "running" })
    .task(BR_ROOT, { id: "task-br-b", childThreadId: BR_B, status: "completed" })
    .task(BR_A, { id: "task-br-a1", childThreadId: BR_A1, status: "running" })
    .task(BR_B, { id: "task-br-b1", childThreadId: BR_B1, status: "running" });

const callBranchedTree = (params: Record<string, unknown>) =>
  Effect.gen(function* () {
    yield* member(BR_A, BR_ROOT, BR_ROOT, { taskId: "task-br-a" });
    yield* member(BR_B, BR_ROOT, BR_ROOT, { taskId: "task-br-b" });
    yield* member(BR_A1, BR_A, BR_ROOT, { taskId: "task-br-a1" });
    yield* member(BR_B1, BR_B, BR_ROOT, { taskId: "task-br-b1" });
    const toolkit = yield* OrchToolkit;
    const parts = yield* toolkit
      .handle("t3_orch_tree", params as never)
      .pipe(Stream.unwrap, Stream.runCollect);
    return parts.at(-1)!.result as Record<string, any>;
  }).pipe(
    Effect.provide(
      McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
        Layer.provideMerge(
          Layer.mergeAll(scopeFor(BR_ROOT), branchedWorld().layer, layerWithRoots([BR_ROOT])),
        ),
      ),
    ),
  );

const linesFor = (nodes: ReadonlyArray<TreeNode>, order: ReadonlyArray<string>) =>
  order.map((id) =>
    compactTreeLine(
      nodes.find((node) => node.threadId === id)!,
      0,
    ),
  );

it.effect("compact lists each populated branch depth-first with children under their parent", () =>
  Effect.gen(function* () {
    const full = yield* callBranchedTree({});
    const result = yield* callBranchedTree({ compact: true });
    expect(result.nodes).toBeUndefined();
    expect(result.lines).toEqual(linesFor(full.nodes, [BR_ROOT, BR_A, BR_A1, BR_B, BR_B1]));
    expect(result.lines.map((line: string) => line.match(/^ */)![0].length)).toEqual([
      0, 2, 4, 2, 4,
    ]);
  }),
);

it.effect("compact with activeOnly keeps depth-first parentage", () =>
  Effect.gen(function* () {
    const full = yield* callBranchedTree({});
    const result = yield* callBranchedTree({ compact: true, activeOnly: true });
    expect(result.lines).toEqual(linesFor(full.nodes, [BR_ROOT, BR_A, BR_A1, BR_B, BR_B1]));
    expect(result.lines.map((line: string) => line.match(/^ */)![0].length)).toEqual([
      0, 2, 4, 2, 4,
    ]);
  }),
);

it.effect(
  "compact with activeOnly renders a child of an unreadable parent at depth 0 instead of under an unrelated sibling",
  () =>
    Effect.gen(function* () {
      const ORPHAN_GRAND = "thread:br-a2";
      yield* member(BR_A, BR_ROOT, BR_ROOT, { taskId: "task-br-a" });
      yield* member(BR_B, BR_ROOT, BR_ROOT, { taskId: "task-br-b" });
      yield* member(BR_A1, BR_A, BR_ROOT, { taskId: "task-br-a1" });
      yield* member(ORPHAN_GRAND, BR_A1, BR_ROOT, { taskId: "task-br-a2" });
      const toolkit = yield* OrchToolkit;
      const parts = yield* toolkit
        .handle("t3_orch_tree", { compact: true, activeOnly: true } as never)
        .pipe(Stream.unwrap, Stream.runCollect);
      const result = parts.at(-1)!.result as { lines: ReadonlyArray<string> };
      expect(result.lines.map((line) => line.match(/^ */)![0].length)).toEqual([0, 2, 0, 2]);
      expect(result.lines[0]).toContain(BR_ROOT);
      expect(result.lines[1]).toContain(BR_B);
      expect(result.lines[2]).toContain(BR_A1);
      expect(result.lines[3]).toContain(ORPHAN_GRAND);
    }).pipe(
      Effect.provide(
        McpToolAccess.HandlersLayer.layer(handlersLayer).pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              scopeFor(BR_ROOT),
              new Phase3World()
                .working(BR_ROOT)
                .working(BR_A1)
                .working("thread:br-a2")
                .working(BR_B)
                .task(BR_ROOT, { id: "task-br-a", childThreadId: BR_A, status: "running" })
                .task(BR_ROOT, { id: "task-br-b", childThreadId: BR_B, status: "running" })
                .task(BR_A, { id: "task-br-a1", childThreadId: BR_A1, status: "running" })
                .task(BR_A1, { id: "task-br-a2", childThreadId: "thread:br-a2", status: "running" })
                .layer,
              layerWithRoots([BR_ROOT]),
            ),
          ),
        ),
      ),
    ),
);
