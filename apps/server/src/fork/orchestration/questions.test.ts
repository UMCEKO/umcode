import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import { TestClock } from "effect/testing";

import { lowerBarrier, raiseBarrier } from "./admission.ts";
import { queued } from "./bubbleQueue.ts";
import { deliver } from "./outbox.ts";
import { member, Phase3World } from "./phase3.testkit.ts";
import {
  answerQuestion,
  askParent,
  closeSubtree,
  escalateQuestion,
  listQuestions,
  retargetQuestionsOf,
  type QuestionCaller,
} from "./questions.ts";
import { answerCommandId } from "./questionStore.ts";
import { hasWaiter, resetWaitersForTests } from "./questionWaiters.ts";
import { layerMemory, OrchStore } from "./store.ts";
import { layerWithRoots } from "./testkit.ts";
import {
  QUESTION_INLINE_WAIT_MS,
  QUESTION_OPEN_PER_ASKER,
  QUESTION_OPEN_PER_ROOT,
} from "./wire.ts";

const ROOT = "thread:q-root";
const L1 = "thread:q-lead";
const L2 = "thread:q-mid";
const L3 = "thread:q-leaf";

const worldOf = () => new Phase3World().idle(ROOT).idle(L1).idle(L2).idle(L3);

const provide = (world: Phase3World) =>
  Effect.provide(Layer.mergeAll(layerWithRoots([ROOT], layerMemory), world.layer));

const caller = (threadId: string, kind: QuestionCaller["kind"] = "subagent"): QuestionCaller => ({
  threadId,
  requestNamespace: `provider:${threadId}`,
  kind,
});

const chain = Effect.gen(function* () {
  resetWaitersForTests();
  yield* member(L1, ROOT, ROOT);
  yield* member(L2, L1, ROOT);
  yield* member(L3, L2, ROOT);
});

const settle = Effect.gen(function* () {
  for (let turn = 0; turn < 25; turn++) yield* Effect.yieldNow;
});

const openFor = (threadId: string) =>
  Effect.gen(function* () {
    const store = yield* OrchStore;
    return yield* store.questions.openFor(threadId);
  });

const ask = (
  threadId: string,
  question: string,
  extra: { blocking?: boolean; clientRequestId?: string } = {},
) => askParent(caller(threadId), { question, ...extra } as never);

it.effect("refuses the root and a thread that is not in the tree", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const root = yield* ask(ROOT, "what now?").pipe(Effect.flip);
    expect(root).toMatchObject({ code: "invalid_request" });
    const stranger = yield* ask("thread:q-stranger", "hello?").pipe(Effect.flip);
    expect(stranger).toMatchObject({ code: "invalid_request" });
  }).pipe(provide(world));
});

it.effect("answers inline within the wait and sends no second message", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const fiber = yield* Effect.forkChild(ask(L1, "Which branch?"));
    yield* settle;
    const [row] = yield* openFor(ROOT);
    expect(row).toMatchObject({ askerThreadId: L1, blocking: true, status: "open" });
    expect(hasWaiter(row!.questionId)).toBe(true);
    expect(world.sent.map((note) => note.threadId)).toEqual([ROOT]);
    const given = yield* answerQuestion(caller(ROOT, "root"), {
      action: "answer",
      questionId: row!.questionId,
      answer: "main",
    } as never);
    expect(given).toMatchObject({ status: "answered", delivered: "inline", cascaded: 0 });
    const result = yield* Fiber.join(fiber);
    expect(result).toMatchObject({ status: "answered", answer: "main" });
    expect(world.sent).toHaveLength(1);
    expect(
      yield* store.getOutbox(
        `command:umcode-orch:question-answer:${encodeURIComponent(row!.questionId)}`,
      ),
    ).toMatchObject({
      state: "sent",
      delivery: "inline",
    });
  }).pipe(provide(world));
});

it.effect("returns pending after the inline wait with the right next step per kind", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const blocking = yield* Effect.forkChild(ask(L1, "Blocking one"));
    const quiet = yield* Effect.forkChild(ask(L2, "Quiet one", { blocking: false }));
    const worker = yield* Effect.forkChild(
      askParent(caller(L3, "script_worker"), {
        question: "Worker?",
      } as never),
    );
    yield* settle;
    yield* TestClock.adjust(QUESTION_INLINE_WAIT_MS + 1_000);
    const [first, second, third] = [
      yield* Fiber.join(blocking),
      yield* Fiber.join(quiet),
      yield* Fiber.join(worker),
    ];
    expect(first).toMatchObject({ status: "pending" });
    expect((first as { next: string }).next).toContain("waiting on q-");
    expect((second as { next: string }).next).toContain("Continue; the answer arrives");
    expect((third as { next: string }).next).toContain("stated assumption");
  }).pipe(provide(world));
});

it.effect("replays a clientRequestId and dedupes the same open text", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const input = {
      question: "Same thing?",
      clientRequestId: "req-1",
    } as never;
    const first = yield* Effect.forkChild(askParent(caller(L1), input));
    yield* settle;
    const replay = yield* Effect.forkChild(askParent(caller(L1), input));
    const shouted = yield* Effect.forkChild(ask(L1, "  SAME   thing? "));
    yield* settle;
    expect(yield* openFor(ROOT)).toHaveLength(1);
    yield* TestClock.adjust(QUESTION_INLINE_WAIT_MS + 1_000);
    const results = [
      yield* Fiber.join(first),
      yield* Fiber.join(replay),
      yield* Fiber.join(shouted),
    ];
    expect(
      new Set(results.map((result) => (result as { questionId: string }).questionId)).size,
    ).toBe(1);
    expect(world.sent).toHaveLength(1);
  }).pipe(provide(world));
});

it.effect("caps open questions per asker and per root", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const seed = (id: string, asker: string) =>
      store.questions.ask({
        questionId: id,
        rootThreadId: ROOT,
        askerThreadId: asker,
        askerTaskId: null,
        askerRunId: null,
        askerDepth: 3,
        targetThreadId: ROOT,
        question: `text ${id}`,
        context: null,
        options: [],
        blocking: false,
        requestNamespace: `provider:${asker}`,
        clientRequestId: undefined,
        noteText: "note",
      });
    for (let index = 0; index < QUESTION_OPEN_PER_ASKER; index++) yield* seed(`q-a${index}`, L3);
    const refused = yield* ask(L3, "one too many").pipe(Effect.flip);
    expect(refused).toMatchObject({ code: "invalid_request" });
    expect(String((refused as { message: string }).message)).toContain(
      `${QUESTION_OPEN_PER_ASKER} open`,
    );
    for (let index = QUESTION_OPEN_PER_ASKER; index < QUESTION_OPEN_PER_ROOT; index++) {
      yield* seed(`q-r${index}`, `thread:filler-${index}`);
    }
    const full = yield* ask(L2, "tree is full").pipe(Effect.flip);
    expect(String((full as { message: string }).message)).toContain(
      `${QUESTION_OPEN_PER_ROOT} open`,
    );
  }).pipe(provide(world));
});

it.effect("escalates 3 to 2 to 1 to root and one root answer reaches every asker once", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const leaf = yield* Effect.forkChild(ask(L3, "Deep question"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    expect(atMid).toBeDefined();
    const notMid = yield* escalateQuestion(caller(L1), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never).pipe(Effect.flip);
    expect(notMid).toMatchObject({ code: "invalid_request" });
    const up = yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never);
    expect(up).toMatchObject({ questionId: atMid!.questionId });
    const again = yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never).pipe(Effect.flip);
    expect(String((again as { message: string }).message)).toContain("already went up");
    const [atLead] = yield* openFor(L1);
    yield* escalateQuestion(caller(L1), {
      action: "escalate",
      questionId: atLead!.questionId,
    } as never);
    const [atRoot] = yield* openFor(ROOT);
    expect(atRoot).toMatchObject({ escalatedFrom: atLead!.questionId });
    expect(
      world.sent
        .filter((note) => note.threadId === L2)
        .map((note) => note.text.includes("went up")),
    ).toEqual([false, true]);
    const answered = yield* answerQuestion(caller(ROOT, "root"), {
      action: "answer",
      questionId: atRoot!.questionId,
      answer: "go left",
    } as never);
    expect(answered).toMatchObject({ status: "answered", cascaded: 2 });
    const result = yield* Fiber.join(leaf);
    expect(result).toMatchObject({ status: "answered", answer: "go left" });
    const answerTargets = world.sent
      .filter((note) => note.text.includes("go left"))
      .map((note) => note.threadId)
      .toSorted();
    expect(answerTargets).toEqual([L1, L2].toSorted());
    expect(yield* store.questions.get(atMid!.questionId)).toMatchObject({ status: "answered" });
    expect(yield* openFor(ROOT)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a direct answer withdraws the escalation above it", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const leaf = yield* Effect.forkChild(ask(L3, "Could be either"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never);
    const [atLead] = yield* openFor(L1);
    yield* answerQuestion(caller(L2), {
      action: "answer",
      questionId: atMid!.questionId,
      answer: "mid decided",
    } as never);
    expect(yield* Fiber.join(leaf)).toMatchObject({ status: "answered", answer: "mid decided" });
    expect((yield* store.questions.get(atLead!.questionId))?.status).not.toBe("open");
    expect(yield* openFor(L1)).toEqual([]);
  }).pipe(provide(world));
});

it.effect(
  "refuses an answer from a thread the question was not asked of, and a second answer",
  () => {
    const world = worldOf();
    return Effect.gen(function* () {
      yield* chain;
      const fiber = yield* Effect.forkChild(ask(L2, "Who answers?"));
      yield* settle;
      const [row] = yield* openFor(L1);
      const wrong = yield* answerQuestion(caller(ROOT, "root"), {
        action: "answer",
        questionId: row!.questionId,
        answer: "me",
      } as never).pipe(Effect.flip);
      expect(wrong).toMatchObject({ code: "invalid_request" });
      yield* answerQuestion(caller(L1), {
        action: "answer",
        questionId: row!.questionId,
        answer: "ok",
      } as never);
      const twice = yield* answerQuestion(caller(L1), {
        action: "answer",
        questionId: row!.questionId,
        answer: "ok again",
      } as never).pipe(Effect.flip);
      expect(String((twice as { message: string }).message)).toContain("already answered");
      yield* Fiber.join(fiber);
    }).pipe(provide(world));
  },
);

it.effect("cancelling a subtree closes its questions and wakes the waiting asker", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const fiber = yield* Effect.forkChild(ask(L3, "Will be cancelled"));
    yield* settle;
    const [row] = yield* openFor(L2);
    yield* closeSubtree(L2, [], "task cancelled");
    const result = yield* Fiber.join(fiber);
    expect(result).toMatchObject({ status: "cancelled" });
    expect(yield* store.questions.get(row!.questionId)).toMatchObject({
      status: "cancelled",
      closeReason: "task cancelled",
    });
    expect(yield* openFor(L2)).toEqual([]);
  }).pipe(provide(world));
});

it.effect("a settled asker closes only its non-blocking questions", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const blocking = yield* Effect.forkChild(ask(L3, "Blocking?"));
    const quiet = yield* Effect.forkChild(ask(L3, "Quiet?", { blocking: false }));
    yield* settle;
    const rows = yield* openFor(L2);
    const closed = yield* store.questions.cancelAsked([L3], "asker settled", "non_blocking");
    expect(closed.rows.map((row) => row.blocking)).toEqual([false]);
    expect((yield* openFor(L2)).map((row) => row.blocking)).toEqual([true]);
    expect(rows).toHaveLength(2);
    yield* store.questions.cancelAsked([L3], "task cancelled", "all");
    yield* Fiber.join(blocking);
    yield* Fiber.join(quiet);
  }).pipe(provide(world));
});

it.effect("lists what a thread asked and what it has to answer", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const fiber = yield* Effect.forkChild(ask(L2, "From mid"));
    yield* settle;
    const asked = yield* listQuestions(caller(L2));
    const toAnswer = yield* listQuestions(caller(L1));
    expect(asked).toMatchObject({ asked: [{ askerThreadId: L2 }], toAnswer: [] });
    expect(toAnswer).toMatchObject({ asked: [], toAnswer: [{ askerThreadId: L2 }] });
    yield* TestClock.adjust(QUESTION_INLINE_WAIT_MS + 1_000);
    yield* Fiber.join(fiber);
  }).pipe(provide(world));
});

it.effect("moves a question once when its target is gone, then closes it as unanswerable", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const fiber = yield* Effect.forkChild(ask(L3, "Where did you go?"));
    yield* settle;
    const [row] = yield* openFor(L2);
    world.thread(L2, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    yield* retargetQuestionsOf(L2);
    expect(yield* store.questions.get(row!.questionId)).toMatchObject({
      targetThreadId: L1,
      status: "open",
      retargeted: true,
    });
    world.thread(L1, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    queued.clear();
    yield* retargetQuestionsOf(L1);
    expect(yield* store.questions.get(row!.questionId)).toMatchObject({
      status: "unanswerable",
      retargeted: true,
    });
    expect(
      yield* store.getOutbox(
        `command:umcode-orch:question-unanswerable:${encodeURIComponent(row!.questionId)}`,
      ),
    ).toMatchObject({ state: "sent", threadId: L3 });
    expect(
      world.sent.some((note) => note.threadId === L3 && note.text.includes("cannot be answered")),
    ).toBe(true);
    expect(queued.has(L2)).toBe(true);
    expect(yield* Fiber.join(fiber)).toMatchObject({ status: "unanswerable" });
  }).pipe(provide(world));
});

it.effect("delivers a fast answer inline only while the first note is still sending", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const gate = yield* Deferred.make<void>();
    world.beforeSend = (input) => (input.threadId === ROOT ? Deferred.await(gate) : Effect.void);
    const fiber = yield* Effect.forkChild(ask(L1, "Fast one?"));
    yield* settle;
    const [row] = yield* openFor(ROOT);
    expect(row).toBeDefined();
    expect(world.sent).toEqual([]);
    const given = yield* answerQuestion(caller(ROOT, "root"), {
      action: "answer",
      questionId: row!.questionId,
      answer: "fast",
    } as never);
    expect(given).toMatchObject({ status: "answered", delivered: "inline" });
    yield* Deferred.succeed(gate, undefined);
    expect(yield* Fiber.join(fiber)).toMatchObject({ status: "answered", answer: "fast" });
    expect(world.sent.filter((note) => note.threadId === L1)).toEqual([]);
    expect(
      yield* store.getOutbox(
        `command:umcode-orch:question-answer:${encodeURIComponent(row!.questionId)}`,
      ),
    ).toMatchObject({ state: "sent", delivery: "inline" });
  }).pipe(provide(world));
});

it.effect("serves concurrent replays of one question without clobbering each other's wait", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const input = { question: "Replay?", clientRequestId: "req-9" } as never;
    const first = yield* Effect.forkChild(askParent(caller(L1), input));
    yield* settle;
    const second = yield* Effect.forkChild(askParent(caller(L1), input));
    const third = yield* Effect.forkChild(askParent(caller(L1), input));
    yield* settle;
    const [row] = yield* openFor(ROOT);
    expect(yield* openFor(ROOT)).toHaveLength(1);
    const given = yield* answerQuestion(caller(ROOT, "root"), {
      action: "answer",
      questionId: row!.questionId,
      answer: "once",
    } as never);
    expect(given).toMatchObject({ status: "answered", delivered: "inline" });
    for (const fiber of [first, second, third]) {
      expect(yield* Fiber.join(fiber)).toMatchObject({ status: "answered", answer: "once" });
    }
    expect(world.sent.filter((note) => note.threadId === L1)).toEqual([]);
    expect(hasWaiter(row!.questionId)).toBe(false);
  }).pipe(provide(world));
});

it.effect("refuses an ask whose root was switched off while its target was resolved", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const gate = yield* Deferred.make<void>();
    world.shellGate = (id) => (id === ROOT ? Deferred.await(gate) : Effect.void);
    const fiber = yield* Effect.forkChild(ask(L1, "Too late?").pipe(Effect.flip));
    yield* settle;
    const mode = yield* store.getMode(ROOT);
    yield* store.putMode(ROOT, { enabled: false, source: "owner" }, mode!.revision);
    yield* Deferred.succeed(gate, undefined);
    expect(yield* Fiber.join(fiber)).toMatchObject({ code: "invalid_request" });
    expect(yield* store.questions.openForRoot(ROOT, QUESTION_OPEN_PER_ROOT)).toEqual([]);
    expect(yield* store.getOutbox("command:umcode-orch:parent-question:none")).toBeNull();
    expect(world.sent).toEqual([]);
  }).pipe(provide(world));
});

it.effect("refuses an escalation whose root was switched off while its target was resolved", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const leaf = yield* Effect.forkChild(ask(L3, "Deep question"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    const gate = yield* Deferred.make<void>();
    world.shellGate = (id) => (id === L1 ? Deferred.await(gate) : Effect.void);
    const fiber = yield* Effect.forkChild(
      escalateQuestion(caller(L2), {
        action: "escalate",
        questionId: atMid!.questionId,
      } as never).pipe(Effect.flip),
    );
    yield* settle;
    const mode = yield* store.getMode(ROOT);
    yield* store.putMode(ROOT, { enabled: false, source: "owner" }, mode!.revision);
    yield* Deferred.succeed(gate, undefined);
    expect(yield* Fiber.join(fiber)).toMatchObject({ code: "invalid_request" });
    expect(yield* store.questions.openForRoot(ROOT, QUESTION_OPEN_PER_ROOT)).toEqual([]);
    yield* Fiber.join(leaf);
  }).pipe(provide(world));
});

it.effect("caps escalations per asker and per root", () => {
  const world = worldOf();
  const seed = (id: string, asker: string, target: string) =>
    Effect.gen(function* () {
      const store = yield* OrchStore;
      return yield* store.questions.ask({
        questionId: id,
        rootThreadId: ROOT,
        askerThreadId: asker,
        askerTaskId: null,
        askerRunId: null,
        askerDepth: 3,
        targetThreadId: target,
        question: `text ${id}`,
        context: null,
        options: [],
        blocking: false,
        requestNamespace: `provider:${asker}`,
        clientRequestId: undefined,
        noteText: "note",
      });
    });
  const escalate = (id: string, by = L2) =>
    escalateQuestion(caller(by), { action: "escalate", questionId: id } as never);
  return Effect.gen(function* () {
    yield* chain;
    for (let index = 0; index < QUESTION_OPEN_PER_ASKER; index++) {
      yield* seed(`q-e${index}`, `thread:filler-${index}`, L2);
      yield* escalate(`q-e${index}`);
    }
    yield* seed("q-e-extra", "thread:filler-extra", L2);
    const refused = yield* escalate("q-e-extra").pipe(Effect.flip);
    expect(String((refused as { message: string }).message)).toContain(
      `${QUESTION_OPEN_PER_ASKER} open escalations`,
    );
    const store = yield* OrchStore;
    yield* seed("q-e-last", "thread:filler-last", L1);
    const open = yield* store.questions.openForRoot(ROOT, QUESTION_OPEN_PER_ROOT);
    for (let index = open.length; index < QUESTION_OPEN_PER_ROOT; index++) {
      yield* seed(`q-r${index}`, `thread:root-filler-${index}`, ROOT);
    }
    const full = yield* escalate("q-e-last", L1).pipe(Effect.flip);
    expect(String((full as { message: string }).message)).toContain(
      `${QUESTION_OPEN_PER_ROOT} open`,
    );
  }).pipe(provide(world));
});

it.effect("returns unanswerable at once when nobody above is left", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    world.thread(ROOT, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    world.thread(L1, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    expect(yield* ask(L2, "Anyone there?")).toMatchObject({
      questionId: "none",
      status: "unanswerable",
    });
  }).pipe(provide(world));
});

it.effect("counts direct and escalated questions together toward the per-asker cap", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    for (const q of ["Direct 1", "Direct 2"]) {
      const f = yield* Effect.forkChild(ask(L2, q, { blocking: false }));
      yield* settle;
      yield* TestClock.adjust("41 seconds");
      yield* Fiber.join(f);
    }
    const c1 = yield* Effect.forkChild(ask(L3, "Child 1", { blocking: false }));
    const c2 = yield* Effect.forkChild(ask(L3, "Child 2", { blocking: false }));
    yield* settle;
    yield* TestClock.adjust("41 seconds");
    yield* Fiber.join(c1);
    yield* Fiber.join(c2);
    const [firstChild, secondChild] = yield* openFor(L2);
    yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: firstChild!.questionId,
    } as never);
    const over = yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: secondChild!.questionId,
    } as never).pipe(Effect.flip);
    expect(over).toMatchObject({ code: "invalid_request" });
    expect(String((over as { message: string }).message)).toMatch(/open (questions|escalations)/);
  }).pipe(provide(world));
});

it.effect("never delivers an answer both by message and inline when a replay races a send", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const first = yield* Effect.forkChild(
      ask(L2, "Paused answer race", { clientRequestId: "race-1" }),
    );
    yield* settle;
    yield* TestClock.adjust("41 seconds");
    const pending = yield* Fiber.join(first);
    expect(pending).toMatchObject({ status: "pending" });
    const questionId = "questionId" in pending ? pending.questionId : "";

    const reached = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    world.beforeSend = (input) =>
      input.threadId === L2
        ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Deferred.await(release)))
        : Effect.void;

    const answering = yield* Effect.forkChild(
      answerQuestion(caller(L1), {
        action: "answer",
        questionId,
        answer: "once only",
      } as never),
    );
    yield* Deferred.await(reached);

    const replay = yield* Effect.forkChild(
      ask(L2, "Paused answer race", { clientRequestId: "race-1" }),
    );
    yield* settle;
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(answering);
    const replayed = yield* Fiber.join(replay);

    expect(world.sent.filter((note) => note.threadId === L2)).toHaveLength(1);
    expect(replayed).toMatchObject({ status: "pending" });
    const outbox = yield* store.getOutbox(answerCommandId(questionId));
    expect(outbox).toMatchObject({ state: "sent" });
    expect(outbox?.delivery).not.toBe("inline");
  }).pipe(provide(world));
});

it.effect("refuses inline claim on replay after a prior answer send attempt failed", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const first = yield* Effect.forkChild(
      ask(L2, "Post-dispatch failure", { clientRequestId: "fail-1" }),
    );
    yield* settle;
    yield* TestClock.adjust("41 seconds");
    const pending = yield* Fiber.join(first);
    const questionId = "questionId" in pending ? pending.questionId : "";

    world.sendFailures = 1;
    yield* answerQuestion(caller(L1), {
      action: "answer",
      questionId,
      answer: "committed upstream",
    } as never);
    const failed = yield* store.getOutbox(answerCommandId(questionId));
    expect(failed).toMatchObject({ state: "pending", attempts: 1 });

    const replayed = yield* ask(L2, "Post-dispatch failure", { clientRequestId: "fail-1" });
    expect(replayed).toMatchObject({ status: "pending" });
    expect(yield* store.getOutbox(answerCommandId(questionId))).toMatchObject({
      state: "pending",
      attempts: 1,
    });
  }).pipe(provide(world));
});

it.effect("does not dispatch a parent_question note to a thread under a cancel barrier", () => {
  const world = worldOf();
  return Effect.gen(function* () {
    yield* chain;
    raiseBarrier([L1], "cancel-tok");
    const asking = yield* Effect.forkChild(ask(L2, "Under barrier"));
    yield* settle;
    yield* TestClock.adjust("41 seconds");
    yield* Fiber.join(asking);
    lowerBarrier([L1], "cancel-tok");
    expect(world.sent.filter((note) => note.threadId === L1)).toHaveLength(0);
  }).pipe(provide(world));
});

type SentNote = {
  readonly commandId: string;
  readonly mode: string;
  readonly createdBy: string;
  readonly creationSource: string;
  readonly continuesDelegatedWork?:
    | true
    | { readonly forChildThreadId: string; readonly forChildTaskId?: string | null };
};

const captureSends = (world: Phase3World) => {
  const notes: Array<SentNote> = [];
  world.beforeSend = (input) =>
    Effect.sync(() => {
      notes.push(input as unknown as SentNote);
    });
  const notesOf = (prefix: string) => notes.filter((note) => note.commandId.startsWith(prefix));
  const noteOf = (prefix: string) => {
    const matching = notesOf(prefix);
    expect(matching, prefix).toHaveLength(1);
    return matching[0]!;
  };
  return { noteOf, notesOf };
};

const PREFIX = "command:umcode-orch:";

it.effect("sends question notes as server notes that continue work only when owed", () => {
  const world = worldOf();
  const { noteOf, notesOf } = captureSends(world);
  return Effect.gen(function* () {
    yield* chain;
    yield* Effect.forkChild(ask(L3, "Deep question"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never);
    const [atLead] = yield* openFor(L1);
    yield* escalateQuestion(caller(L1), {
      action: "escalate",
      questionId: atLead!.questionId,
    } as never);
    const [atRoot] = yield* openFor(ROOT);
    yield* answerQuestion(caller(ROOT, "root"), {
      action: "answer",
      questionId: atRoot!.questionId,
      answer: "go left",
    } as never);

    const base = { mode: "auto", createdBy: "agent", creationSource: "server" };
    const asked = noteOf(`${PREFIX}parent-question:${encodeURIComponent(atMid!.questionId)}`);
    expect(atMid!.askerTaskId).toBe(`task-${L3}`);
    expect(atLead!.askerTaskId).toBe(`task-${L2}`);
    expect(asked).toMatchObject({
      ...base,
      continuesDelegatedWork: { forChildThreadId: L3, forChildTaskId: `task-${L3}` },
    });
    const answers = notesOf(`${PREFIX}question-answer:`);
    expect(answers).toHaveLength(2);
    for (const answered of answers) {
      expect(answered).toMatchObject({ ...base, continuesDelegatedWork: true });
    }
    const escalated = noteOf(
      `${PREFIX}question-escalated:${encodeURIComponent(atMid!.questionId)}`,
    );
    expect(escalated).toMatchObject(base);
    expect("continuesDelegatedWork" in escalated).toBe(false);
  }).pipe(provide(world));
});

it.effect("records the task the asking turn works for, not a reused child's older task", () => {
  const world = worldOf();
  const { noteOf } = captureSends(world);
  return Effect.gen(function* () {
    resetWaitersForTests();
    yield* member(L1, ROOT, ROOT);
    yield* member(L2, L1, ROOT);
    yield* member(L3, L2, ROOT, { taskId: "task-old" });
    world.run(L3, { id: "run:L3-new", ordinal: 2, status: "running", delegatedTaskId: "task-new" });
    world.run(L2, {
      id: "run:L2-new",
      ordinal: 4,
      status: "running",
      delegatedTaskId: "task-L2-new",
    });
    yield* Effect.forkChild(ask(L3, "Which way?"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    expect(atMid).toMatchObject({ askerTaskId: "task-new", askerRunId: "run:L3-new" });
    const asked = noteOf(`${PREFIX}parent-question:${encodeURIComponent(atMid!.questionId)}`);
    expect(asked.continuesDelegatedWork).toEqual({
      forChildThreadId: L3,
      forChildTaskId: "task-new",
    });
    yield* escalateQuestion(caller(L2), {
      action: "escalate",
      questionId: atMid!.questionId,
    } as never);
    const [atLead] = yield* openFor(L1);
    expect(atLead).toMatchObject({
      askerThreadId: L2,
      askerTaskId: "task-L2-new",
      askerRunId: "run:L2-new",
    });
  }).pipe(provide(world));
});

it.effect("records a question asked outside any follow-up as independent", () => {
  const world = worldOf();
  const { noteOf } = captureSends(world);
  return Effect.gen(function* () {
    yield* chain;
    world.thread(L3, {
      forkedFrom: { type: "node", nodeId: "orig-L3" },
      lineage: { rootThreadId: ROOT, parentThreadId: L2, relationshipToParent: "subagent" },
    } as never);
    world.task(L2, { id: "orig-L3", childThreadId: L3, status: "completed", result: "done" });
    world.run(L3, { id: "run:L3-free", ordinal: 3, status: "running" });
    yield* Effect.forkChild(ask(L3, "Anything else?"));
    yield* settle;
    const [atMid] = yield* openFor(L2);
    expect(atMid).toMatchObject({ askerTaskId: null, askerRunId: "run:L3-free" });
    const asked = noteOf(`${PREFIX}parent-question:${encodeURIComponent(atMid!.questionId)}`);
    expect(asked.continuesDelegatedWork).toEqual({ forChildThreadId: L3, forChildTaskId: null });
  }).pipe(provide(world));
});

it.effect("sends a question saved without its asker's task with only the asker thread", () => {
  const world = worldOf();
  const { noteOf } = captureSends(world);
  return Effect.gen(function* () {
    yield* chain;
    const store = yield* OrchStore;
    const outcome = yield* store.questions.ask({
      questionId: "q-legacy",
      rootThreadId: ROOT,
      askerThreadId: L3,
      askerTaskId: null,
      askerRunId: null,
      askerDepth: 3,
      targetThreadId: L2,
      question: "Saved before v25?",
      context: null,
      options: [],
      blocking: false,
      requestNamespace: `provider:${L3}`,
      clientRequestId: undefined,
      noteText: "note",
    });
    expect(outcome._tag).toBe("Created");
    if (outcome._tag !== "Created") return;
    yield* deliver(outcome.outbox);
    const note = noteOf(`${PREFIX}parent-question:q-legacy`);
    expect(note.continuesDelegatedWork).toEqual({ forChildThreadId: L3 });
  }).pipe(provide(world));
});

it.effect("sends retargeted as informational and unanswerable as continuing work", () => {
  const world = worldOf();
  const { noteOf } = captureSends(world);
  return Effect.gen(function* () {
    yield* chain;
    yield* Effect.forkChild(ask(L3, "Where did you go?"));
    yield* settle;
    const [row] = yield* openFor(L2);
    const id = encodeURIComponent(row!.questionId);
    world.thread(L2, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    yield* retargetQuestionsOf(L2);
    world.thread(L1, { deletedAt: "2026-01-01T00:00:00.000Z" } as never);
    yield* retargetQuestionsOf(L1);

    const base = { mode: "auto", createdBy: "agent", creationSource: "server" };
    const retargeted = noteOf(`${PREFIX}question-retargeted:${id}`);
    expect(retargeted).toMatchObject(base);
    expect("continuesDelegatedWork" in retargeted).toBe(false);
    expect(noteOf(`${PREFIX}question-unanswerable:${id}`)).toMatchObject({
      ...base,
      continuesDelegatedWork: true,
    });
  }).pipe(provide(world));
});
