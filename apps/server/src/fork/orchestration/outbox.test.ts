import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import { AuthOrchestrationOperateScope, AuthOrchestrationReadScope } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import { HttpBody, HttpClient, HttpRouter } from "effect/http";
import * as TestClock from "effect/testing/TestClock";

import * as EnvironmentAuth from "../../auth/EnvironmentAuth.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import {
  backoffMs,
  DELIVERY,
  deliver,
  drain,
  enqueueAncestorCancel,
  pruneAChat,
} from "./outbox.ts";
import { addPlanDecision, initPlan, resetPlanRuntimeForTests } from "./plan.ts";
import { planRoutes } from "./planHttp.ts";
import { OrchStore, type OutboxKind } from "./store.ts";
import { FakeWorld, layerWithRoots } from "./testkit.ts";

const env = (fake: FakeWorld) => Layer.mergeAll(layerWithRoots(["root"]), fake.layer);

const queued = (threadId: string, taskId = "task-1") =>
  enqueueAncestorCancel({
    ownerThreadId: threadId,
    taskId,
    title: null,
    callerLink: "caller",
    reason: "because",
  });

it("backs off from 5 seconds up to 5 minutes", () => {
  expect([0, 1, 2, 3, 4, 5, 6, 10].map(backoffMs)).toEqual([
    5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
  ]);
});

it.effect("sends once under stable ids and not again", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  return Effect.gen(function* () {
    const row = yield* queued("owner");
    yield* deliver(row);
    yield* drain();
    expect(fake.sent).toHaveLength(1);
    expect(fake.sent[0]).toMatchObject({
      threadId: "owner",
      commandId: "command:umcode-orch:ancestor-cancel:task-1",
    });
    expect(fake.sent[0]!.text).toContain("Do not wait for it.");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("keeps a failed note pending with a backoff, then sends it", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  fake.sendFailures = 1;
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* queued("owner");
    const failed = yield* store.getOutbox(row.commandId);
    expect(failed).toMatchObject({
      state: "pending",
      lastError: "Could not send the note to the thread.",
    });
    expect(failed?.attempts).toBe(1);
    expect(Date.parse(failed!.nextAt)).toBeGreaterThan((yield* DateTime.now).epochMilliseconds);
    expect(fake.sent).toHaveLength(0);
    expect(yield* drain()).toBe(0);
    const later = DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 10 }));
    const due = yield* store.pendingOutbox(later, 10);
    expect(due).toHaveLength(1);
    yield* deliver(due[0]!);
    expect(fake.sent).toHaveLength(1);
    expect((yield* store.getOutbox(row.commandId))?.state).toBe("sent");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("abandons a note for a deleted or missing thread", () => {
  const fake = new FakeWorld();
  fake.add("gone", { deleted: true });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const deleted = yield* queued("gone", "task-a");
    const missing = yield* queued("nobody", "task-b");
    expect((yield* store.getOutbox(deleted.commandId))?.state).toBe("abandoned");
    expect((yield* store.getOutbox(missing.commandId))?.state).toBe("abandoned");
    expect(fake.sent).toHaveLength(0);
  }).pipe(Effect.provide(env(fake)));
});

it.effect("dedupes the same cancel into one stored note", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  return Effect.gen(function* () {
    const first = yield* queued("owner");
    const second = yield* queued("owner");
    expect(second.commandId).toBe(first.commandId);
    expect(fake.sent).toHaveLength(1);
  }).pipe(Effect.provide(env(fake)));
});

const bindRoot = (listenerEnabled = true, expectedRevision = 0) =>
  Effect.flatMap(OrchStore, (store) =>
    store.putAChatBinding({
      rootThreadId: "root",
      identity: "@umcode/main",
      listenerEnabled,
      storageHosts: [],
      boundBySession: "session-1",
      expectedRevision,
    }),
  );

const achatRow = (key: string, bindingRevision: number) =>
  Effect.flatMap(OrchStore, (store) =>
    store.enqueueOutbox({
      commandId: `cmd-${key}`,
      messageId: `msg-${key}`,
      threadId: "root",
      kind: "achat",
      dedupeKey: `achat:@umcode/main:${key}`,
      text: `[a-chat] ${key}`,
      createdBy: "agent",
      bindingRevision,
    }),
  );

const achatWorld = () => {
  const fake = new FakeWorld();
  fake.add("root");
  return fake;
};

it.effect("delivers an a-chat note while binding, revision, listener and mode all match", () => {
  const fake = achatWorld();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const bound = yield* bindRoot();
    const row = yield* achatRow("a", bound.revision);
    yield* deliver(row);
    expect(fake.sent.map((sent) => sent.commandId)).toEqual(["cmd-a"]);
    expect((yield* store.getOutbox("cmd-a"))?.state).toBe("sent");
  }).pipe(Effect.provide(env(fake)));
});

it.effect.each([
  ["the revision changed", (bound: number) => achatRow("x", bound - 1).pipe(Effect.as(null))],
  ["the listener is off", (bound: number) => bindRoot(false, bound).pipe(Effect.as(bound + 1))],
  [
    "the root is switched off",
    (bound: number) =>
      Effect.flatMap(OrchStore, (store) =>
        store.putMode("root", { enabled: false, source: "owner" }, null),
      ).pipe(Effect.as(bound + 1)),
  ],
  [
    "the root is unbound",
    (bound: number) =>
      Effect.flatMap(OrchStore, (store) => store.deleteAChatBinding("root", bound)).pipe(
        Effect.as(bound + 1),
      ),
  ],
] as const)("abandons an a-chat note unsent when %s", ([, change]) => {
  const fake = achatWorld();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const bound = yield* bindRoot();
    const revision = yield* change(bound.revision);
    const row =
      revision === null ? (yield* store.getOutbox("cmd-x"))! : yield* achatRow("x", revision);
    yield* deliver(row);
    expect(fake.sent).toEqual([]);
    expect(yield* store.getOutbox("cmd-x")).toMatchObject({
      state: "abandoned",
      lastError: "binding changed",
    });
  }).pipe(Effect.provide(env(fake)));
});

it.effect("re-checks the binding only once it holds the root's thread lock", () => {
  const fake = achatWorld();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const bound = yield* bindRoot();
    const row = yield* achatRow("a", bound.revision);
    const held = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const holder = yield* store
      .withThreadLock(
        "root",
        Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(release))),
      )
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(held);
    const delivery = yield* deliver(row).pipe(Effect.forkChild({ startImmediately: true }));
    yield* Effect.yieldNow;
    expect(fake.sent).toEqual([]);
    yield* store.deleteRoot("root", DateTime.formatIso(yield* DateTime.now));
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(holder);
    yield* Fiber.join(delivery);
    expect(fake.sent).toEqual([]);
    expect((yield* store.getOutbox("cmd-a"))?.state).toBe("abandoned");
  }).pipe(Effect.provide(env(fake)));
});

it.effect("delivers a mode_enabled note to its root as a queued message", () => {
  const fake = new FakeWorld();
  fake.add("owner");
  const modes: Array<string | undefined> = [];
  const capture = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) => Effect.succeed(fake.shellOf(id)),
    sendToThread: (input) => {
      modes.push(input.mode);
      return Effect.succeed({ delivery: "started" } as never);
    },
  });
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const row = yield* store.enqueueOutbox({
      commandId: "command:umcode-orch:mode-enabled:owner:1",
      messageId: "message:umcode-orch:mode-enabled:owner:1",
      threadId: "owner",
      kind: "mode_enabled",
      dedupeKey: "mode_enabled:owner:1",
      text: "stopped",
      createdBy: "agent",
    });
    expect(yield* deliver(row)).toMatchObject({ state: "sent", delivery: "started" });
    expect(modes).toEqual(["queue"]);
  }).pipe(Effect.provide(Layer.mergeAll(layerWithRoots(["root"]), capture)));
});

it.effect("prunes seen a-chat ids after 7 days and sent ids after 14", () => {
  const fake = achatWorld();
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const bound = yield* bindRoot();
    yield* store.commitAChatPage({
      rootThreadId: "root",
      expectedBindingRevision: bound.revision,
      identity: "@umcode/main",
      api: "https://chat.example.test",
      nextCursor: "c-1",
      batchId: "b-1",
      messageIds: ["m1"],
      outbox: null,
    });
    yield* store.recordAChatSent("@umcode/main", "sent-1", "root");
    yield* TestClock.adjust("8 days");
    expect(yield* pruneAChat()).toEqual({ seen: 1, sent: 0 });
    yield* TestClock.adjust("7 days");
    expect(yield* pruneAChat()).toEqual({ seen: 0, sent: 1 });
  }).pipe(Effect.provide(env(fake)));
});

const ownerAuthLayer = Layer.mock(EnvironmentAuth.EnvironmentAuth)({
  authenticateHttpRequest: () =>
    Effect.succeed({
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
      sessionId: "session:outbox-owner",
      proofKeyThumbprint: undefined,
    } as never),
});

const postJson = (client: HttpClient.HttpClient, url: string, body: unknown) =>
  client.post(url, { body: HttpBody.text(JSON.stringify(body), "application/json") }).pipe(
    Effect.flatMap((response) =>
      Effect.map(response.json, (payload) => ({
        status: response.status,
        body: payload as any,
      })),
    ),
  );

it.live(
  "serializes plan_decision send with reopen on the root thread lock, including for creator rows",
  () => {
    resetPlanRuntimeForTests();
    const fake = achatWorld();
    fake.add("creator", { parent: "root" });
    return Effect.scoped(
      Effect.gen(function* () {
        const storeContext = yield* Layer.build(layerWithRoots(["root"]));
        const threads = fake.layer;
        yield* HttpRouter.serve(planRoutes({ deliverMode: "skip" }), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(threads, ownerAuthLayer, Layer.succeedContext(storeContext)),
          ),
          Layer.build,
        );
        const client = yield* HttpClient.HttpClient;
        return yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          yield* store.upsertMember({
            threadId: "creator",
            rootThreadId: "root",
            parentThreadId: "root",
            depth: 1,
            kind: "subagent",
            taskId: "task-creator",
            source: "follower",
          });
          const view = yield* initPlan({
            rootThreadId: "root",
            callerId: "root",
            title: "Outbox Plan",
            nodes: [{ nodeId: "a", title: "A", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const dec = yield* addPlanDecision({
            rootThreadId: "root",
            callerId: "creator",
            canGate: false,
            planId,
            question: "Ship?",
          });
          const resolvedRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/root/plans/${planId}/decisions/${dec.decision.decisionId}/resolve`,
            {
              expectedRevision: dec.decision.revision,
              answer: { kind: "custom", text: "yes" },
              deferLinkedFindings: false,
            },
          );
          expect(resolvedRes.status).toBe(200);
          const pendingRows = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 10);
          expect(pendingRows).toHaveLength(2);
          const creatorRow = pendingRows.find((r) => r.threadId === "creator")!;
          const rootRow = pendingRows.find((r) => r.threadId === "root")!;

          // Hold the root thread lock -> creator row delivery MUST wait on root lock (not creator lock).
          const held = yield* Deferred.make<void>();
          const release = yield* Deferred.make<void>();
          const holder = yield* store
            .withThreadLock(
              "root",
              Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(release))),
            )
            .pipe(Effect.forkChild({ startImmediately: true }));
          yield* Deferred.await(held);

          const creatorDelivery = yield* deliver(creatorRow).pipe(
            Effect.forkChild({ startImmediately: true }),
          );
          yield* Effect.yieldNow;
          expect(fake.sent).toEqual([]);

          // Release root lock so creator delivery proceeds and finishes.
          yield* Deferred.succeed(release, undefined);
          yield* Fiber.join(holder);
          const sentCreator = yield* Fiber.join(creatorDelivery);
          expect(sentCreator?.state).toBe("sent");
          expect(fake.sent).toHaveLength(1);
          expect(fake.sent[0]!.threadId).toBe("creator");

          // Reopen committed before root row delivery -> root row is abandoned and never sent.
          const reopenRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/root/plans/${planId}/decisions/${dec.decision.decisionId}/reopen`,
            { expectedRevision: resolvedRes.body.decision.revision },
          );
          expect(reopenRes.status).toBe(200);
          const afterReopen = yield* deliver(rootRow);
          expect(afterReopen?.state).toBe("abandoned");
          expect(fake.sent).toHaveLength(1);
        }).pipe(Effect.provideContext(storeContext), Effect.provide(threads));
      }).pipe(Effect.provide(NodeHttpServer.layerTest)),
    );
  },
);

it.live(
  "delivers valid batch plan_decision rows, replaces surviving entries on partial reopen, and rejects stale revisions in planDecisionHolds",
  () => {
    resetPlanRuntimeForTests();
    const fake = achatWorld();
    fake.add("lead-a", { parent: "root" });
    fake.add("lead-b", { parent: "root" });
    return Effect.scoped(
      Effect.gen(function* () {
        const storeContext = yield* Layer.build(layerWithRoots(["root"]));
        const threads = fake.layer;
        yield* HttpRouter.serve(planRoutes({ deliverMode: "skip" }), {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(threads, ownerAuthLayer, Layer.succeedContext(storeContext)),
          ),
          Layer.build,
        );
        const client = yield* HttpClient.HttpClient;
        return yield* Effect.gen(function* () {
          const store = yield* OrchStore;
          for (const id of ["lead-a", "lead-b"] as const) {
            yield* store.upsertMember({
              threadId: id,
              rootThreadId: "root",
              parentThreadId: "root",
              depth: 1,
              kind: "subagent",
              taskId: `task-${id}`,
              source: "follower",
            });
          }
          const view = yield* initPlan({
            rootThreadId: "root",
            callerId: "root",
            title: "Batch Outbox Plan",
            nodes: [{ nodeId: "a", title: "A", kind: "review" }],
          });
          const planId = view.plan!.planId;
          const d1 = yield* addPlanDecision({
            rootThreadId: "root",
            callerId: "lead-a",
            canGate: false,
            planId,
            question: "First?",
          });
          const d2 = yield* addPlanDecision({
            rootThreadId: "root",
            callerId: "lead-a",
            canGate: false,
            planId,
            question: "Second?",
          });
          const d3 = yield* addPlanDecision({
            rootThreadId: "root",
            callerId: "lead-b",
            canGate: false,
            planId,
            question: "Third?",
          });

          const resolvedRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/root/plans/${planId}/decisions/resolve-batch`,
            {
              items: [
                {
                  decisionId: d1.decision.decisionId,
                  expectedRevision: d1.decision.revision,
                  answer: { kind: "custom", text: "alpha" },
                },
                {
                  decisionId: d2.decision.decisionId,
                  expectedRevision: d2.decision.revision,
                  answer: { kind: "custom", text: "beta" },
                },
                {
                  decisionId: d3.decision.decisionId,
                  expectedRevision: d3.decision.revision,
                  answer: { kind: "custom", text: "gamma" },
                },
              ],
            },
          );
          expect(resolvedRes.status).toBe(200);
          const pendingRows = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 10);
          expect(pendingRows).toHaveLength(3);
          const rootRow = pendingRows.find((r) => r.threadId === "root")!;
          const leadARow = pendingRows.find((r) => r.threadId === "lead-a")!;
          const leadBRow = pendingRows.find((r) => r.threadId === "lead-b")!;
          expect(rootRow.title).toBe("D1:2,D2:2,D3:2");
          expect(leadARow.title).toBe("D1:2,D2:2");
          expect(leadBRow.title).toBe("D3:2");

          // Valid batch creator row delivers cleanly.
          const sentLeadA = yield* deliver(leadARow);
          expect(sentLeadA?.state).toBe("sent");
          expect(fake.sent).toHaveLength(1);
          expect(fake.sent[0]!.threadId).toBe("lead-a");

          // Reopening D3 immediately abandons matching pending batches and replaces Root with surviving D1, D2.
          const d3After = resolvedRes.body.view.decisions.find(
            (d: { decisionId: string }) => d.decisionId === d3.decision.decisionId,
          );
          const reopenRes = yield* postJson(
            client,
            `/api/fork/orchestration/threads/root/plans/${planId}/decisions/${d3.decision.decisionId}/reopen`,
            { expectedRevision: d3After.revision },
          );
          expect(reopenRes.status).toBe(200);
          expect(yield* store.getOutbox(rootRow.commandId)).toMatchObject({
            state: "abandoned",
            lastError: "decision reopened",
          });
          expect(yield* store.getOutbox(leadBRow.commandId)).toMatchObject({
            state: "abandoned",
            lastError: "decision reopened",
          });

          const afterReopenPending = yield* store.pendingOutbox("2099-01-01T00:00:00.000Z", 10);
          expect(afterReopenPending).toHaveLength(1);
          const replacementRoot = afterReopenPending[0]!;
          expect(replacementRoot.threadId).toBe("root");
          expect(replacementRoot.title).toBe("D1:2,D2:2");
          expect(replacementRoot.text).toContain("D1: First?");
          expect(replacementRoot.text).toContain("D2: Second?");
          expect(replacementRoot.text).not.toContain("D3: Third?");

          const sentReplacement = yield* deliver(replacementRoot);
          expect(sentReplacement?.state).toBe("sent");
          expect(fake.sent).toHaveLength(2);
          expect(fake.sent[1]).toMatchObject({ threadId: "root" });
          expect(fake.sent[1]!.text).toContain("alpha");
          expect(fake.sent[1]!.text).toContain("beta");
          expect(fake.sent[1]!.text).not.toContain("gamma");

          // Re-delivering already-abandoned rows sends nothing.
          expect((yield* deliver(rootRow))?.state).toBe("abandoned");
          expect((yield* deliver(leadBRow))?.state).toBe("abandoned");
          expect(fake.sent).toHaveLength(2);

          // Final outbox safety check still rejects a pending batch row carrying an outdated decision revision.
          const reresolved = yield* postJson(
            client,
            `/api/fork/orchestration/threads/root/plans/${planId}/decisions/${d3.decision.decisionId}/resolve`,
            {
              expectedRevision: reopenRes.body.decision.revision,
              answer: { kind: "custom", text: "gamma-v2" },
              deferLinkedFindings: false,
            },
          );
          expect(reresolved.status).toBe(200);
          const staleBatchRow = yield* store.enqueueOutbox({
            commandId: `command:umcode-orch:plan-decision-batch:${planId}:stale:lead-b`,
            messageId: `message:umcode-orch:plan-decision-batch:${planId}:stale:lead-b`,
            threadId: "lead-b",
            kind: "plan_decision",
            dedupeKey: `plan_decision_batch:${planId}:stale:lead-b`,
            subjectId: `${planId}/batch:999`,
            fromRevision: 999,
            title: "D3:2",
            text: "stale batch for lead-b",
            createdBy: "user",
          });
          const abandonedStale = yield* deliver(staleBatchRow);
          expect(abandonedStale).toMatchObject({
            state: "abandoned",
            lastError: "plan decision superseded",
          });
          expect(fake.sent).toHaveLength(2);
        }).pipe(Effect.provideContext(storeContext), Effect.provide(threads));
      }).pipe(Effect.provide(NodeHttpServer.layerTest)),
    );
  },
);

it.effect(
  "abandons batch plan_decision rows when the plan is archived or when title metadata is missing or malformed",
  () => {
    resetPlanRuntimeForTests();
    const fake = achatWorld();
    return Effect.gen(function* () {
      const store = yield* OrchStore;
      const view = yield* initPlan({
        rootThreadId: "root",
        callerId: "root",
        title: "Batch Guard Plan",
        nodes: [{ nodeId: "a", title: "A", kind: "review" }],
      });
      const planId = view.plan!.planId;
      const dec = yield* addPlanDecision({
        rootThreadId: "root",
        callerId: "root",
        canGate: false,
        planId,
        question: "Proceed?",
      });
      const resolved = (yield* store.plans.resolveDecision(planId, dec.decision.decisionId, {
        answer: "yes",
        optionId: null,
        deferredFindingIds: [],
        resolvedBy: "session:owner",
      }))!;

      for (const [label, title] of [
        ["missing", undefined],
        ["empty", ""],
        ["bad-format", "D1:not-a-rev"],
        [
          "duplicate",
          `${dec.decision.decisionId}:${resolved.decision.revision},${dec.decision.decisionId}:${resolved.decision.revision}`,
        ],
      ] as const) {
        const badRow = yield* store.enqueueOutbox({
          commandId: `command:umcode-orch:plan-decision-batch:${planId}:bad:${label}`,
          messageId: `message:umcode-orch:plan-decision-batch:${planId}:bad:${label}`,
          threadId: "root",
          kind: "plan_decision",
          dedupeKey: `plan_decision_batch:${planId}:bad:${label}`,
          subjectId: `${planId}/batch:99`,
          fromRevision: 99,
          title,
          text: "malformed batch",
          createdBy: "user",
        });
        const outcome = yield* deliver(badRow);
        expect(outcome, label).toMatchObject({
          state: "abandoned",
          lastError: "plan decision superseded",
        });
      }

      const archivedRow = yield* store.enqueueOutbox({
        commandId: `command:umcode-orch:plan-decision-batch:${planId}:arch:root`,
        messageId: `message:umcode-orch:plan-decision-batch:${planId}:arch:root`,
        threadId: "root",
        kind: "plan_decision",
        dedupeKey: `plan_decision_batch:${planId}:arch:root`,
        subjectId: `${planId}/batch:100`,
        fromRevision: 100,
        title: `${dec.decision.decisionId}:${resolved.decision.revision}`,
        text: "batch before archive",
        createdBy: "user",
      });
      yield* store.plans.archive(planId, "owner_archive");
      const archivedOutcome = yield* deliver(archivedRow);
      expect(archivedOutcome).toMatchObject({
        state: "abandoned",
        lastError: "plan decision superseded",
      });
      expect(fake.sent).toHaveLength(0);
    }).pipe(Effect.provide(env(fake)));
  },
);

type SentInput = Parameters<
  ThreadManagementService.ThreadManagementService["Service"]["sendToThread"]
>[0];

const spyEnv = (fake: FakeWorld, inputs: Array<SentInput>) =>
  Layer.mergeAll(
    layerWithRoots(["root"]),
    Layer.mock(ThreadManagementService.ThreadManagementService)({
      getThreadShell: (id) => Effect.succeed(fake.shellOf(id)),
      sendToThread: (input) => {
        inputs.push(input);
        return Effect.succeed({ delivery: "queued" } as never);
      },
    }),
  );

const expectedDelivery: Record<OutboxKind, ReturnType<(typeof DELIVERY)[OutboxKind]>> = {
  question_answer: { mode: "auto", continuesDelegatedWork: true },
  parent_question: { mode: "auto", continuesDelegatedWork: "for_asker" },
  unpark: { mode: "queue", continuesDelegatedWork: true },
  plan_decision: { mode: "queue", continuesDelegatedWork: true },
  failover: { mode: "queue", continuesDelegatedWork: true },
  bubble_up: { mode: "queue", continuesDelegatedWork: true },
  silent_exit: { mode: "queue", continuesDelegatedWork: true },
  quiet: { mode: "queue", continuesDelegatedWork: false },
  worker_bloat: { mode: "queue", continuesDelegatedWork: false },
  ancestor_cancel: { mode: "queue", continuesDelegatedWork: false },
  mode_enabled: { mode: "queue", continuesDelegatedWork: false },
  native_subagent: { mode: "auto", continuesDelegatedWork: false },
  achat: { mode: "queue", continuesDelegatedWork: false },
};

const rowOf = (kind: OutboxKind, title: string | null = null) =>
  ({ kind, title }) as Parameters<(typeof DELIVERY)[OutboxKind]>[0];

it("decides delivery for every outbox kind", () => {
  for (const kind of Object.keys(expectedDelivery) as Array<OutboxKind>) {
    expect(DELIVERY[kind](rowOf(kind)), kind).toEqual(expectedDelivery[kind]);
  }
});

it("lets an open question's informational notes land without continuing delegated work", () => {
  const note = (title: string | null) => DELIVERY.question_answer(rowOf("question_answer", title));
  expect(note(null)).toEqual({ mode: "auto", continuesDelegatedWork: true });
  expect(note("unanswerable")).toEqual({ mode: "auto", continuesDelegatedWork: true });
  expect(note("escalated")).toEqual({ mode: "auto", continuesDelegatedWork: false });
  expect(note("retargeted")).toEqual({ mode: "auto", continuesDelegatedWork: false });
});

const SIMPLE_KINDS = [
  "unpark",
  "failover",
  "bubble_up",
  "silent_exit",
  "quiet",
  "worker_bloat",
  "ancestor_cancel",
  "mode_enabled",
] as const;

it.effect("sends every note as server provenance with the table's mode and continuation", () => {
  const fake = achatWorld();
  const inputs: Array<SentInput> = [];
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    for (const createdBy of ["user", "agent"] as const) {
      for (const kind of SIMPLE_KINDS) {
        inputs.length = 0;
        const row = yield* store.enqueueOutbox({
          commandId: `cmd-${kind}-${createdBy}`,
          messageId: `msg-${kind}-${createdBy}`,
          threadId: "root",
          kind,
          dedupeKey: `${kind}:${createdBy}`,
          subjectId: `todo-${kind}-${createdBy}`,
          fromRevision: 1,
          title: "todo",
          text: `note ${kind}`,
          createdBy,
        });
        expect((yield* deliver(row))?.state, kind).toBe("sent");
        expect(inputs, kind).toHaveLength(1);
        const input = inputs[0]!;
        expect(input, kind).toMatchObject({
          mode: expectedDelivery[kind].mode,
          createdBy,
          creationSource: "server",
        });
        const expected = expectedDelivery[kind].continuesDelegatedWork;
        expect(input.continuesDelegatedWork, kind).toBe(expected === false ? undefined : expected);
        expect("continuesDelegatedWork" in input, kind).toBe(expected !== false);
      }
    }
  }).pipe(Effect.provide(spyEnv(fake, inputs)));
});

it.effect("sends an a-chat note as a queued server note that does not continue work", () => {
  const fake = achatWorld();
  const inputs: Array<SentInput> = [];
  return Effect.gen(function* () {
    const bound = yield* bindRoot();
    yield* deliver(yield* achatRow("a", bound.revision));
    expect(inputs).toHaveLength(1);
    expect(inputs[0]).toMatchObject({ mode: "queue", creationSource: "server" });
    expect("continuesDelegatedWork" in inputs[0]!).toBe(false);
  }).pipe(Effect.provide(spyEnv(fake, inputs)));
});

it.effect("sends a user-created plan decision as server provenance that continues work", () => {
  resetPlanRuntimeForTests();
  const fake = achatWorld();
  const inputs: Array<SentInput> = [];
  return Effect.gen(function* () {
    const store = yield* OrchStore;
    const view = yield* initPlan({
      rootThreadId: "root",
      callerId: "root",
      title: "Provenance Plan",
      nodes: [{ nodeId: "a", title: "A", kind: "review" }],
    });
    const planId = view.plan!.planId;
    const added = yield* addPlanDecision({
      rootThreadId: "root",
      callerId: "root",
      canGate: false,
      planId,
      question: "Proceed?",
    });
    const decisionId = added.decision.decisionId;
    const resolved = (yield* store.plans.resolveDecision(planId, decisionId, {
      answer: "yes",
      optionId: null,
      deferredFindingIds: [],
      resolvedBy: "session:owner",
    }))!;
    const row = yield* store.enqueueOutbox({
      commandId: `command:umcode-orch:plan-decision:${planId}:${decisionId}:root`,
      messageId: `message:umcode-orch:plan-decision:${planId}:${decisionId}:root`,
      threadId: "root",
      kind: "plan_decision",
      dedupeKey: `plan_decision:${planId}:${decisionId}:root`,
      subjectId: `${planId}/${decisionId}`,
      fromRevision: resolved.decision.revision,
      text: "decision resolved",
      createdBy: "user",
    });
    expect((yield* deliver(row))?.state).toBe("sent");
    expect(inputs).toHaveLength(1);
    expect(inputs[0]).toMatchObject({
      mode: "queue",
      createdBy: "user",
      creationSource: "server",
      continuesDelegatedWork: true,
    });
  }).pipe(Effect.provide(spyEnv(fake, inputs)));
});
