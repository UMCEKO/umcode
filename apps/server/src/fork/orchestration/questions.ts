import { OrchestratorMcpFailure, type OrchestrationV2Run, ThreadId } from "@t3tools/contracts";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { linkOf } from "./context.ts";
import { deliver } from "./outbox.ts";
import {
  answerNote,
  askNote,
  bubbleForClosed,
  escalatedNotice,
  retargetQuestion,
  roleLabelOf,
  targetOf,
} from "./questionNotes.ts";
import { answerCommandId, type QuestionRow } from "./questionStore.ts";
import {
  claimWaiter,
  registerWaiter,
  signalClosed,
  unregisterWaiter,
  type Waiter,
} from "./questionWaiters.ts";
import { type MemberRow, OrchStore } from "./store.ts";
import { refusalText } from "./visibility.ts";
import {
  QUESTION_INLINE_WAIT_MS,
  QUESTION_OPEN_PER_ASKER,
  QUESTION_OPEN_PER_ROOT,
  QUESTION_PREVIEW_CHARS,
  type AskParentInput,
  type QuestionDetail,
  type QuestionToolInput,
  type QuestionToolResult,
  type QuestionView,
} from "./wire.ts";

const POLL_EVERY = Duration.seconds(2);
const QUESTION_TEXT_MAX = 2_200;
const CONTEXT_MAX = 4_000;

const NO_PARENT =
  "Nobody above you can answer. Proceed on the most conservative assumption and state it in your summary.";
const PENDING_BLOCKING = (questionId: string) =>
  `Your parent has the question. Continue with work that does not depend on it. If nothing is left, end your turn with one line: waiting on ${questionId}. The answer arrives as a message and resumes you.`;
const PENDING_NON_BLOCKING =
  "Continue; the answer arrives as a message. Don't redo work if it confirms your assumption.";
const PENDING_WORKER = "Proceed on a stated assumption; your attempt ends with your turn.";

const ROOT_OFF = "Orchestrator Mode is off for this tree; ask nobody.";

const refuse = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const cut = (text: string, max: number): string =>
  text.length <= max ? text : `${text.slice(0, max - 1)}…`;

const newQuestionId = Effect.sync(
  () => `q-${SecureRandom.uuidV4Unsafe().replaceAll("-", "").slice(0, 10)}`,
);

export interface QuestionCaller {
  readonly threadId: string;
  readonly requestNamespace: string;
  readonly kind: "root" | "subagent" | "script_worker";
}

export const viewOf = (row: QuestionRow): QuestionView => ({
  questionId: row.questionId,
  askerThreadId: ThreadId.make(row.askerThreadId),
  targetThreadId: ThreadId.make(row.targetThreadId),
  depth: row.askerDepth,
  blocking: row.blocking,
  escalatedAs: row.escalatedAs,
  createdAt: row.createdAt,
  preview: cut(row.question, QUESTION_PREVIEW_CHARS),
});

export const detailOf = (row: QuestionRow): QuestionDetail => ({
  ...viewOf(row),
  rootThreadId: ThreadId.make(row.rootThreadId),
  status: row.status,
  question: row.question,
  context: row.context,
  options: row.options,
  escalatedFrom: row.escalatedFrom,
  answer: row.answer,
  answeredBy: row.answeredBy,
  closeReason: row.closeReason,
  closedAt: row.closedAt,
});

const memberOf = Effect.fn("OrchQuestions.member")(function* (caller: QuestionCaller) {
  const store = yield* OrchStore;
  const member = yield* store.getMember(caller.threadId);
  if (member === null || member.deletedAt !== null) {
    return yield* refuse("t3_orch_question works only for members of an orchestration tree.");
  }
  return member;
});

const LIVE_RUN = new Set(["preparing", "starting", "running", "waiting"]);

/** The task the asking turn works for; the member's task can lag behind a reused child's newer one. */
const askingTurnTask = Effect.fn("OrchQuestions.askingTurnTask")(function* (member: MemberRow) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const threadId = ThreadId.make(member.threadId);
  const { runs, messages } = yield* threads.getThreadRecords(threadId, ["runs", "messages"], {
    messageRoles: ["user"],
    delegatedTaskMessagesOnly: true,
  });
  const asking =
    runs.filter((run) => LIVE_RUN.has(run.status)).toSorted((a, b) => b.ordinal - a.ordinal)[0] ??
    latestExecutedRun(runs);
  if (asking === null) return { taskId: member.taskId, runId: null };
  const runsById = new Map(runs.map((run) => [run.id, run]));
  const wokenBy = new Map(
    messages.flatMap((message) =>
      message.runId === null || message.delegatedCompletion === undefined
        ? []
        : [[message.runId, message.delegatedCompletion.parentRunId] as const],
    ),
  );
  // A wake's run works for the task of the run that started the work it reports.
  const seen = new Set<string>();
  let run: OrchestrationV2Run | undefined = asking;
  while (run !== undefined && !seen.has(run.id)) {
    if (run.delegatedTaskId !== undefined) return { taskId: run.delegatedTaskId, runId: asking.id };
    seen.add(run.id);
    const parentRunId = wokenBy.get(run.id);
    run = parentRunId === undefined ? undefined : runsById.get(parentRunId);
  }
  const shell = yield* threads.getThreadShell(threadId);
  const originalId = shell?.forkedFrom?.type === "node" ? shell.forkedFrom.nodeId : null;
  const parentThreadId = shell?.lineage.parentThreadId ?? null;
  if (originalId !== null && parentThreadId !== null) {
    const { subagents } = yield* threads.getThreadRecords(parentThreadId, ["subagents"], {
      subagentIds: [originalId],
    });
    if (subagents.find((task) => task.id === originalId)?.result === null) {
      return { taskId: originalId, runId: asking.id };
    }
  }
  return { taskId: null, runId: asking.id };
});

const pendingFor = (caller: QuestionCaller, row: QuestionRow): string =>
  caller.kind === "script_worker"
    ? PENDING_WORKER
    : row.blocking
      ? PENDING_BLOCKING(row.questionId)
      : PENDING_NON_BLOCKING;

const resultOf = (caller: QuestionCaller, row: QuestionRow): QuestionToolResult => {
  switch (row.status) {
    case "answered":
      return {
        questionId: row.questionId,
        status: "answered",
        answer: row.answer,
        answeredBy: row.answeredBy === null ? null : linkOf(row.answeredBy),
      };
    case "cancelled":
      return {
        questionId: row.questionId,
        status: "cancelled",
        answer: null,
        answeredBy: null,
        next: `The question was cancelled${row.closeReason === null ? "" : ` (${row.closeReason})`}. Proceed on a stated assumption.`,
      };
    case "unanswerable":
      return {
        questionId: row.questionId,
        status: "unanswerable",
        answer: null,
        answeredBy: null,
        next: NO_PARENT,
      };
    case "open":
      return {
        questionId: row.questionId,
        status: "pending",
        answer: null,
        answeredBy: null,
        next: pendingFor(caller, row),
      };
  }
};

/** Waits for the question to close: the registered waiter an answerer completes, a 2-second row poll as a safety net, and a bounded timeout. */
const awaitClosed = Effect.fn("OrchQuestions.awaitClosed")(function* (
  questionId: string,
  waiter: Waiter,
) {
  const store = yield* OrchStore;
  const poll = Effect.gen(function* () {
    for (;;) {
      yield* Effect.sleep(POLL_EVERY);
      const row = yield* store.questions.get(questionId).pipe(Effect.orElseSucceed(() => null));
      if (row === null || row.status !== "open") {
        signalClosed(questionId);
        return;
      }
    }
  });
  const poller = yield* Effect.forkChild(poll, { startImmediately: true });
  yield* Deferred.await(waiter.deferred).pipe(
    Effect.timeoutOption(Duration.millis(QUESTION_INLINE_WAIT_MS)),
    Effect.map((outcome) => {
      if (Option.isNone(outcome)) claimWaiter(waiter, "timeout");
    }),
    Effect.ensuring(Fiber.interrupt(poller)),
  );
});

/** Claims inline delivery on the asker's thread lock; returns false if the answer already went out by message. */
const consumeInline = Effect.fn("OrchQuestions.consumeInline")(function* (row: QuestionRow) {
  const store = yield* OrchStore;
  if (row.status !== "answered") return true;
  return yield* store
    .withThreadLock(
      row.askerThreadId,
      Effect.gen(function* () {
        const outbox = yield* store.getOutbox(answerCommandId(row.questionId));
        if (outbox === null) return true;
        if (outbox.state === "pending") {
          if (outbox.attempts > 0) return false;
          yield* store.markOutbox(outbox.commandId, { _tag: "Sent", delivery: "inline" });
          return true;
        }
        return outbox.state === "sent" && outbox.delivery === "inline";
      }),
    )
    .pipe(Effect.orElseSucceed(() => false));
});

export const askParent = Effect.fn("OrchQuestions.askParent")(function* (
  caller: QuestionCaller,
  input: AskParentInput,
) {
  const store = yield* OrchStore;
  if (caller.kind === "root") {
    return yield* refuse(
      "You are the root: ask the owner with t3_orch_plan decision_add when a plan is active, else in chat.",
    );
  }
  const text = input.question;
  if (text === undefined) return yield* refuse("t3_orch_ask_parent needs question.");
  const member = yield* memberOf(caller);
  const mode = yield* store.getMode(member.rootThreadId);
  if (mode?.enabled !== true) return yield* refuse(refusalText("t3_orch_ask_parent"));
  const target = yield* targetOf(member);
  if (target === null) {
    return {
      questionId: "none",
      status: "unanswerable",
      answer: null,
      answeredBy: null,
      next: NO_PARENT,
    } satisfies QuestionToolResult;
  }
  const questionId = yield* newQuestionId;
  const asking = yield* askingTurnTask(member);
  const blocking = input.blocking ?? true;
  const context = input.context === undefined || input.context === "" ? null : input.context;
  const options = input.options ?? [];
  const held: Array<{ readonly id: string; readonly waiter: Waiter }> = [];
  const hold = (id: string) => {
    const waiter = registerWaiter(id);
    held.push({ id, waiter });
    return waiter;
  };
  return yield* Effect.gen(function* () {
    // Registered before the insert, so an answer that commits at any later point finds the waiter.
    let waiter = hold(questionId);
    const outcome = yield* store.withThreadLock(
      target.threadId,
      store.questions.ask({
        questionId,
        rootThreadId: member.rootThreadId,
        askerThreadId: member.threadId,
        askerTaskId: asking.taskId,
        askerRunId: asking.runId,
        askerDepth: member.depth,
        targetThreadId: target.threadId,
        question: text,
        context,
        options,
        blocking,
        requestNamespace: caller.requestNamespace,
        clientRequestId: input.clientRequestId,
        noteText: askNote(
          { questionId, question: text, context, options, blocking },
          { threadId: member.threadId, depth: member.depth, roleLabel: roleLabelOf(member) },
          target.depth,
        ),
      }),
    );
    if (outcome._tag === "AskerCap") {
      return yield* refuse(
        `You have ${QUESTION_OPEN_PER_ASKER} open questions; wait for answers or end your turn.`,
      );
    }
    if (outcome._tag === "RootCap") {
      return yield* refuse(
        `This tree has ${QUESTION_OPEN_PER_ROOT} open questions; wait for answers or end your turn.`,
      );
    }
    if (outcome._tag === "RootOff") return yield* refuse(ROOT_OFF);
    if (outcome._tag === "Replayed") {
      for (const entry of held) unregisterWaiter(entry.id, entry.waiter);
      held.length = 0;
      waiter = hold(outcome.row.questionId);
    }
    if (outcome._tag === "Created") yield* deliver(outcome.outbox).pipe(Effect.ignore);
    const current = (yield* store.questions.get(outcome.row.questionId)) ?? outcome.row;
    if (current.status === "open") yield* awaitClosed(current.questionId, waiter);
    const after = (yield* store.questions.get(current.questionId)) ?? current;
    // A timed-out wait leaves the answer to its note, so it is never delivered twice.
    if (waiter.claimed === "timeout" && after.status === "answered") {
      return resultOf(caller, { ...after, status: "open" });
    }
    if (after.status === "answered" && !(yield* consumeInline(after))) {
      return resultOf(caller, { ...after, status: "open" });
    }
    return resultOf(caller, after);
  }).pipe(
    Effect.ensuring(
      Effect.sync(() => {
        for (const entry of held) unregisterWaiter(entry.id, entry.waiter);
      }),
    ),
  );
});

export const answerQuestion = Effect.fn("OrchQuestions.answer")(function* (
  caller: QuestionCaller,
  input: QuestionToolInput,
) {
  const store = yield* OrchStore;
  if (input.questionId === undefined) return yield* refuse("answer needs questionId.");
  if (input.answer === undefined) return yield* refuse("answer needs answer.");
  const outcome = yield* store.questions.answer({
    questionId: input.questionId,
    by: caller.threadId,
    answer: input.answer,
    textFor: answerNote,
  });
  switch (outcome._tag) {
    case "Missing":
      return yield* refuse(`No question ${input.questionId}.`);
    case "NotTarget":
      return yield* refuse(
        `Question ${input.questionId} was asked of ${linkOf(outcome.row.targetThreadId)}; only that thread answers it.`,
      );
    case "Closed":
      return yield* refuse(`Question ${input.questionId} is already ${outcome.row.status}.`);
    case "Answered":
      break;
  }
  let inline = false;
  for (const { row, outbox } of outcome.answered) {
    const claimed = signalClosed(row.questionId);
    if (row.questionId === input.questionId) inline = claimed;
    if (!claimed) yield* deliver(outbox).pipe(Effect.ignore);
  }
  yield* bubbleForClosed(outcome.answered.map((entry) => entry.row));
  return {
    questionId: input.questionId,
    status: "answered" as const,
    delivered: inline ? ("inline" as const) : ("message" as const),
    cascaded: outcome.answered.length - 1,
  } satisfies QuestionToolResult;
});

export const escalateQuestion = Effect.fn("OrchQuestions.escalate")(function* (
  caller: QuestionCaller,
  input: QuestionToolInput,
) {
  const store = yield* OrchStore;
  if (caller.kind === "root") {
    return yield* refuse(
      "You are the root and nobody is above you: answer it, or decide with the owner and then answer.",
    );
  }
  if (input.questionId === undefined) return yield* refuse("escalate needs questionId.");
  const member = yield* memberOf(caller);
  const mode = yield* store.getMode(member.rootThreadId);
  if (mode?.enabled !== true) return yield* refuse(refusalText("t3_orch_question"));
  const target = yield* targetOf(member);
  if (target === null) {
    return yield* refuse("Nobody above you can take this question; answer it yourself.");
  }
  const newId = yield* newQuestionId;
  const asking = yield* askingTurnTask(member);
  const roleLabel = roleLabelOf(member);
  const outcome = yield* store.withThreadLock(
    target.threadId,
    store.questions.escalate({
      questionId: input.questionId,
      by: caller.threadId,
      byTaskId: asking.taskId,
      byRunId: asking.runId,
      byDepth: member.depth,
      newQuestionId: newId,
      targetThreadId: target.threadId,
      requestNamespace: caller.requestNamespace,
      build: (origin) => {
        const question = cut(
          `From ${linkOf(origin.askerThreadId)}: ${origin.question}`,
          QUESTION_TEXT_MAX,
        );
        const context =
          [origin.context, input.context]
            .filter((part): part is string => part !== null && part !== undefined && part !== "")
            .join("\n") || null;
        const cutContext = context === null ? null : cut(context, CONTEXT_MAX);
        return {
          question,
          context: cutContext,
          noteText: askNote(
            {
              questionId: newId,
              question,
              context: cutContext,
              options: origin.options,
              blocking: origin.blocking,
            },
            { threadId: member.threadId, depth: member.depth, roleLabel },
            target.depth,
          ),
          noticeText: origin.blocking ? escalatedNotice(origin.questionId, target.threadId) : null,
        };
      },
    }),
  );
  switch (outcome._tag) {
    case "Missing":
      return yield* refuse(`No question ${input.questionId}.`);
    case "NotTarget":
      return yield* refuse(
        `Question ${input.questionId} was asked of ${linkOf(outcome.row.targetThreadId)}; only that thread escalates it.`,
      );
    case "Closed":
      return yield* refuse(`Question ${input.questionId} is already ${outcome.row.status}.`);
    case "AlreadyEscalated":
      return yield* refuse(
        `Question ${input.questionId} already went up as ${outcome.row.escalatedAs}.`,
      );
    case "AskerCap":
      return yield* refuse(
        `You have ${QUESTION_OPEN_PER_ASKER} open escalations; wait for answers or answer one yourself.`,
      );
    case "RootCap":
      return yield* refuse(
        `This tree has ${QUESTION_OPEN_PER_ROOT} open questions; wait for answers or answer one yourself.`,
      );
    case "RootOff":
      return yield* refuse(ROOT_OFF);
    case "Escalated":
      break;
  }
  yield* deliver(outcome.outbox).pipe(Effect.ignore);
  if (outcome.notice !== null) yield* deliver(outcome.notice).pipe(Effect.ignore);
  return {
    questionId: input.questionId,
    escalatedAs: outcome.row.questionId,
    to: linkOf(target.threadId),
  } satisfies QuestionToolResult;
});

export const listQuestions = Effect.fn("OrchQuestions.list")(function* (caller: QuestionCaller) {
  const store = yield* OrchStore;
  const asked = yield* store.questions.openAskedBy(caller.threadId);
  const toAnswer = yield* store.questions.openFor(caller.threadId);
  return {
    asked: asked.map(viewOf),
    toAnswer: toAnswer.map(viewOf),
  } satisfies QuestionToolResult;
});

/** Closes what these threads asked and tells the parents whose hand-up was held; `all` also closes blocking questions. */
const closeAskedBy = Effect.fn("OrchQuestions.closeAskedBy")(function* (
  threadIds: ReadonlyArray<string>,
  reason: string,
  scope: "all" | "non_blocking",
  createdAtMax?: string,
) {
  const store = yield* OrchStore;
  const closed = yield* store.questions.cancelAsked(threadIds, reason, scope, createdAtMax);
  yield* bubbleForClosed(closed.rows);
  return closed.rows;
});

const SUBTREE_LIMIT = 2_000;

const withThreadLocks = <A, E, R>(
  store: OrchStore["Service"],
  ids: ReadonlyArray<string>,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  ids.reduceRight((inner, id) => store.withThreadLock(id, inner), effect);

/** Sorted thread ids in `start`'s stored subtree plus `extra`, bounded by SUBTREE_LIMIT. */
export const subtreeThreadIds = Effect.fn("OrchQuestions.subtreeThreadIds")(function* (
  start: string,
  extra: Iterable<string>,
) {
  const store = yield* OrchStore;
  const found = new Set<string>([start, ...extra]);
  const queue = [...found];
  for (let index = 0; index < queue.length && found.size < SUBTREE_LIMIT; index++) {
    for (const child of yield* store.membersByParent(queue[index]!)) {
      if (found.has(child.threadId)) continue;
      found.add(child.threadId);
      queue.push(child.threadId);
    }
  }
  return [...found].toSorted();
});

/** Closes every question asked by `start`, its descendants and `extra`; a cancel is the one close that takes blocking questions too. */
export const closeSubtree = Effect.fn("OrchQuestions.closeSubtree")(function* (
  start: string,
  extra: Iterable<string>,
  reason: string,
  createdAtMax?: string,
) {
  const store = yield* OrchStore;
  const sorted = yield* subtreeThreadIds(start, extra);
  return yield* withThreadLocks(store, sorted, closeAskedBy(sorted, reason, "all", createdAtMax));
});

/** What a cancel of `start`'s subtree would close right now, so a later close touches nothing asked afterwards. */
export const snapshotQuestionIds = Effect.fn("OrchQuestions.snapshotIds")(function* (
  start: string,
  extra: Iterable<string>,
) {
  const store = yield* OrchStore;
  return yield* store.questions.closableBy(yield* subtreeThreadIds(start, extra));
});

/** Closes exactly the snapshotted questions, queued notes included, and tells the parents whose hand-up was held. */
export const closeQuestionIds = Effect.fn("OrchQuestions.closeIds")(function* (
  questionIds: ReadonlyArray<string>,
  reason: string,
) {
  const store = yield* OrchStore;
  const closed = yield* store.questions.cancelByIds(questionIds, reason);
  yield* bubbleForClosed(closed.rows);
  return closed.rows;
});

/** A deleted thread no longer answers: each open question asked of it moves to the next live ancestor, or closes. */
export const retargetQuestionsOf = Effect.fn("OrchQuestions.retargetQuestionsOf")(function* (
  threadId: string,
) {
  const store = yield* OrchStore;
  for (const row of yield* store.questions.openFor(threadId)) {
    const notes = yield* retargetQuestion(row);
    for (const note of notes) yield* deliver(note).pipe(Effect.ignore);
  }
});
