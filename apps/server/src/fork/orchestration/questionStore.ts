import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

import * as Bus from "./bus.ts";
import { signalClosed } from "./questionWaiters.ts";
import type { OrchStoreError, OutboxInput, OutboxRow } from "./store.ts";
import {
  QUESTION_OPEN_PER_ASKER,
  QUESTION_OPEN_PER_ROOT,
  type QuestionOption,
  type QuestionStatus,
} from "./wire.ts";

export const QUESTION_CLOSED = "question closed";
const CHAIN_LIMIT = 16;

export const QUESTION_MIGRATION: ReadonlyArray<string> = [
  `CREATE TABLE fork_orch_questions (
    question_id        TEXT PRIMARY KEY,
    root_thread_id     TEXT NOT NULL,
    asker_thread_id    TEXT NOT NULL,
    asker_depth        INTEGER NOT NULL CHECK (asker_depth >= 1),
    target_thread_id   TEXT NOT NULL,
    escalated_from     TEXT REFERENCES fork_orch_questions (question_id),
    escalated_as       TEXT REFERENCES fork_orch_questions (question_id),
    question           TEXT NOT NULL CHECK (length(question) BETWEEN 1 AND 2200),
    context            TEXT CHECK (context IS NULL OR length(context) <= 4000),
    options_json       TEXT,
    blocking           INTEGER NOT NULL CHECK (blocking IN (0, 1)),
    retargeted         INTEGER NOT NULL DEFAULT 0 CHECK (retargeted IN (0, 1)),
    status             TEXT NOT NULL CHECK (status IN ('open','answered','cancelled','unanswerable')),
    answer             TEXT CHECK (answer IS NULL OR length(answer) <= 4000),
    answered_by        TEXT,
    close_reason       TEXT,
    request_namespace  TEXT,
    client_request_id  TEXT,
    revision           INTEGER NOT NULL,
    created_at         TEXT NOT NULL,
    closed_at          TEXT,
    CHECK ((status = 'answered') = (answer IS NOT NULL)),
    UNIQUE (asker_thread_id, request_namespace, client_request_id)
  )`,
  `CREATE INDEX fork_orch_questions_target_open ON fork_orch_questions (target_thread_id) WHERE status = 'open'`,
  `CREATE INDEX fork_orch_questions_root_open ON fork_orch_questions (root_thread_id) WHERE status = 'open'`,
  `CREATE INDEX fork_orch_questions_asker_open ON fork_orch_questions (asker_thread_id) WHERE status = 'open'`,
  `CREATE TABLE fork_orch_outbox_v8 (
    command_id       TEXT PRIMARY KEY,
    message_id       TEXT NOT NULL,
    thread_id        TEXT NOT NULL,
    kind             TEXT NOT NULL CHECK (kind IN ('unpark','bubble_up','quiet','silent_exit','ancestor_cancel','failover','achat','plan_decision','parent_question','question_answer')),
    dedupe_key       TEXT NOT NULL UNIQUE,
    subject_id       TEXT,
    from_revision    INTEGER,
    title            TEXT,
    text             TEXT NOT NULL,
    created_by       TEXT NOT NULL CHECK (created_by IN ('user','agent')),
    state            TEXT NOT NULL CHECK (state IN ('pending','sent','abandoned')),
    delivery         TEXT CHECK (delivery IN ('started','queued','steered','restarted','inline')),
    last_error       TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_at          TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    binding_revision INTEGER,
    CHECK (kind <> 'unpark' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL AND title IS NOT NULL)),
    CHECK (kind <> 'plan_decision' OR (subject_id IS NOT NULL AND from_revision IS NOT NULL)),
    CHECK (kind NOT IN ('parent_question','question_answer') OR subject_id IS NOT NULL)
  )`,
  `INSERT INTO fork_orch_outbox_v8 (
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  ) SELECT
    command_id, message_id, thread_id, kind, dedupe_key, subject_id, from_revision, title, text,
    created_by, state, delivery, last_error, attempts, next_at, created_at, updated_at, binding_revision
  FROM fork_orch_outbox`,
  `DROP TABLE fork_orch_outbox`,
  `ALTER TABLE fork_orch_outbox_v8 RENAME TO fork_orch_outbox`,
  `CREATE INDEX fork_orch_outbox_pending ON fork_orch_outbox (next_at) WHERE state = 'pending'`,
  `CREATE UNIQUE INDEX fork_orch_outbox_unpark ON fork_orch_outbox (thread_id, subject_id, from_revision) WHERE kind = 'unpark'`,
  `CREATE INDEX fork_orch_outbox_achat_pending ON fork_orch_outbox (thread_id) WHERE kind = 'achat' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_plan_pending ON fork_orch_outbox (subject_id) WHERE kind = 'plan_decision' AND state = 'pending'`,
  `CREATE INDEX fork_orch_outbox_question_pending ON fork_orch_outbox (subject_id) WHERE kind IN ('parent_question','question_answer') AND state = 'pending'`,
];

export interface QuestionRow {
  readonly questionId: string;
  readonly rootThreadId: string;
  readonly askerThreadId: string;
  readonly askerTaskId: string | null;
  readonly askerRunId: string | null;
  readonly askerDepth: number;
  readonly targetThreadId: string;
  readonly escalatedFrom: string | null;
  readonly escalatedAs: string | null;
  readonly question: string;
  readonly context: string | null;
  readonly options: ReadonlyArray<QuestionOption>;
  readonly blocking: boolean;
  readonly retargeted: boolean;
  readonly status: QuestionStatus;
  readonly answer: string | null;
  readonly answeredBy: string | null;
  readonly closeReason: string | null;
  readonly requestNamespace: string | null;
  readonly clientRequestId: string | null;
  readonly revision: number;
  readonly createdAt: string;
  readonly closedAt: string | null;
}

interface QuestionDb {
  readonly question_id: string;
  readonly root_thread_id: string;
  readonly asker_thread_id: string;
  readonly asker_task_id: string | null;
  readonly asker_run_id: string | null;
  readonly asker_depth: number;
  readonly target_thread_id: string;
  readonly escalated_from: string | null;
  readonly escalated_as: string | null;
  readonly question: string;
  readonly context: string | null;
  readonly options_json: string | null;
  readonly blocking: number;
  readonly retargeted: number;
  readonly status: QuestionStatus;
  readonly answer: string | null;
  readonly answered_by: string | null;
  readonly close_reason: string | null;
  readonly request_namespace: string | null;
  readonly client_request_id: string | null;
  readonly revision: number;
  readonly created_at: string;
  readonly closed_at: string | null;
}

const parseOptions = (json: string | null): ReadonlyArray<QuestionOption> => {
  if (json === null) return [];
  try {
    const parsed: unknown = JSON.parse(json);
    return Array.isArray(parsed) ? (parsed as ReadonlyArray<QuestionOption>) : [];
  } catch {
    return [];
  }
};

const toQuestion = (row: QuestionDb): QuestionRow => ({
  questionId: row.question_id,
  rootThreadId: row.root_thread_id,
  askerThreadId: row.asker_thread_id,
  askerTaskId: row.asker_task_id,
  askerRunId: row.asker_run_id,
  askerDepth: row.asker_depth,
  targetThreadId: row.target_thread_id,
  escalatedFrom: row.escalated_from,
  escalatedAs: row.escalated_as,
  question: row.question,
  context: row.context,
  options: parseOptions(row.options_json),
  blocking: row.blocking === 1,
  retargeted: row.retargeted === 1,
  status: row.status,
  answer: row.answer,
  answeredBy: row.answered_by,
  closeReason: row.close_reason,
  requestNamespace: row.request_namespace,
  clientRequestId: row.client_request_id,
  revision: row.revision,
  createdAt: row.created_at,
  closedAt: row.closed_at,
});

const optionsJson = (options: ReadonlyArray<QuestionOption>): string | null =>
  options.length === 0 ? null : JSON.stringify(options);

/** Trimmed, whitespace-collapsed and case-folded, so a re-asked question is recognised. */
const normalizeQuestion = (text: string): string => text.trim().replace(/\s+/g, " ").toLowerCase();

export const answerCommandId = (questionId: string) =>
  `command:umcode-orch:question-answer:${encodeURIComponent(questionId)}`;
const askCommandId = (questionId: string, retarget: number) =>
  `command:umcode-orch:parent-question:${encodeURIComponent(questionId)}${retarget === 0 ? "" : `:r${retarget}`}`;
const noteCommandId = (kind: string, questionId: string) =>
  `command:umcode-orch:question-${kind}:${encodeURIComponent(questionId)}`;

export type QuestionNoteKind = "escalated" | "retargeted" | "unanswerable";

export interface QuestionNote {
  readonly threadId: string;
  readonly text: string;
}

export interface AskInput {
  readonly questionId: string;
  readonly rootThreadId: string;
  readonly askerThreadId: string;
  readonly askerTaskId: string | null;
  readonly askerRunId: string | null;
  readonly askerDepth: number;
  readonly targetThreadId: string;
  readonly question: string;
  readonly context: string | null;
  readonly options: ReadonlyArray<QuestionOption>;
  readonly blocking: boolean;
  readonly requestNamespace: string;
  readonly clientRequestId: string | undefined;
  readonly noteText: string;
}

export type AskOutcome =
  | { readonly _tag: "Created"; readonly row: QuestionRow; readonly outbox: OutboxRow }
  | { readonly _tag: "Replayed"; readonly row: QuestionRow }
  | { readonly _tag: "AskerCap" }
  | { readonly _tag: "RootCap" }
  | { readonly _tag: "RootOff" };

export interface AnsweredRow {
  readonly row: QuestionRow;
  readonly outbox: OutboxRow;
}

export type AnswerOutcome =
  | {
      readonly _tag: "Answered";
      readonly answered: ReadonlyArray<AnsweredRow>;
      readonly withdrawn: ReadonlyArray<QuestionRow>;
    }
  | { readonly _tag: "Missing" }
  | { readonly _tag: "NotTarget"; readonly row: QuestionRow }
  | { readonly _tag: "Closed"; readonly row: QuestionRow };

export type EscalateOutcome =
  | {
      readonly _tag: "Escalated";
      readonly origin: QuestionRow;
      readonly row: QuestionRow;
      readonly outbox: OutboxRow;
      readonly notice: OutboxRow | null;
    }
  | { readonly _tag: "Missing" }
  | { readonly _tag: "NotTarget"; readonly row: QuestionRow }
  | { readonly _tag: "Closed"; readonly row: QuestionRow }
  | { readonly _tag: "AlreadyEscalated"; readonly row: QuestionRow }
  | { readonly _tag: "AskerCap" }
  | { readonly _tag: "RootCap" }
  | { readonly _tag: "RootOff" };

export type RetargetOutcome =
  | {
      readonly _tag: "Moved";
      readonly row: QuestionRow;
      readonly outbox: OutboxRow;
      readonly notice: OutboxRow;
    }
  | { readonly _tag: "Closed" };

export interface Closed {
  readonly rows: ReadonlyArray<QuestionRow>;
}

type StoreResult<A> = Effect.Effect<A, OrchStoreError>;

interface Deps {
  readonly sql: SqlClient.SqlClient;
  readonly now: Effect.Effect<string>;
  readonly query: <A>(message: string, effect: Effect.Effect<A, SqlError>) => StoreResult<A>;
  readonly insertOutbox: (
    input: OutboxInput,
    at: string,
  ) => Effect.Effect<OutboxRow, SqlError | OrchStoreError>;
  readonly guard: <A, E>(
    message: string,
    effect: Effect.Effect<A, E>,
  ) => Effect.Effect<A, Exclude<E, SqlError> | OrchStoreError>;
}

export const makeQuestionQueries = ({ sql, now, query, insertOutbox, guard }: Deps) => {
  const ids = (values: ReadonlyArray<string>) => JSON.stringify(values);

  const read = (questionId: string) =>
    sql<QuestionDb>`SELECT * FROM fork_orch_questions WHERE question_id = ${questionId}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? null : toQuestion(rows[0]))),
    );

  const publish = (rootThreadId: string) =>
    sql.afterCommit(
      Effect.sync(() =>
        Bus.publish({
          type: "ops",
          rootThreadId,
          sections: ["questions", "tree", "summary"],
        }),
      ),
    );

  const wake = (rows: ReadonlyArray<QuestionRow>) =>
    sql.afterCommit(
      Effect.sync(() => {
        for (const row of rows) signalClosed(row.questionId);
      }),
    );

  const abandonOutbox = (questionIds: ReadonlyArray<string>, at: string) =>
    questionIds.length === 0
      ? Effect.void
      : sql`UPDATE fork_orch_outbox SET state = 'abandoned', last_error = ${QUESTION_CLOSED}, updated_at = ${at}
          WHERE kind IN ('parent_question','question_answer') AND state = 'pending'
            AND subject_id IN (SELECT value FROM json_each(${ids(questionIds)}))`.pipe(
          Effect.asVoid,
        );

  const close = (
    row: QuestionRow,
    status: Exclude<QuestionStatus, "open">,
    at: string,
    fields: { readonly answer?: string; readonly by?: string; readonly reason?: string },
  ) =>
    sql<QuestionDb>`UPDATE fork_orch_questions
      SET status = ${status}, answer = ${fields.answer ?? null}, answered_by = ${fields.by ?? null},
        close_reason = ${fields.reason ?? null}, closed_at = ${at}, revision = revision + 1
      WHERE question_id = ${row.questionId} AND status = 'open' AND revision = ${row.revision}
      RETURNING *`.pipe(Effect.map((rows) => (rows[0] === undefined ? null : toQuestion(rows[0]))));

  /** The open rows that escalated from `row`, down the whole chain, `row` first. */
  const chainBelow = Effect.fn("OrchQuestions.chainBelow")(function* (row: QuestionRow) {
    const found: Array<QuestionRow> = [row];
    for (let index = 0; index < found.length && found.length < CHAIN_LIMIT; index++) {
      const below = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
        WHERE escalated_as = ${found[index]!.questionId} AND status = 'open'`;
      for (const entry of below) found.push(toQuestion(entry));
    }
    return found;
  });

  /** The open escalations that stand above `row`, nearest first. */
  const chainAbove = Effect.fn("OrchQuestions.chainAbove")(function* (row: QuestionRow) {
    const found: Array<QuestionRow> = [];
    let next = row.escalatedAs;
    while (next !== null && found.length < CHAIN_LIMIT) {
      const above = yield* read(next);
      if (above === null || above.status !== "open") break;
      found.push(above);
      next = above.escalatedAs;
    }
    return found;
  });

  const get = (questionId: string): StoreResult<QuestionRow | null> =>
    query("Could not read the question.", read(questionId));

  const getForRoot = (rootThreadId: string, questionId: string): StoreResult<QuestionRow | null> =>
    get(questionId).pipe(
      Effect.map((row) => (row !== null && row.rootThreadId === rootThreadId ? row : null)),
    );

  /** Inside the caller's transaction: refuses a root switched off or deleted, then both open-question caps. */
  const admit = Effect.fn("OrchQuestions.admit")(function* (
    rootThreadId: string,
    askerThreadId: string,
  ) {
    const [mode] = yield* sql<{
      readonly n: number;
    }>`SELECT count(*) AS n FROM fork_orch_modes
      WHERE thread_id = ${rootThreadId} AND enabled = 1 AND deleted_at IS NULL`;
    if ((mode?.n ?? 0) === 0) return "RootOff" as const;
    const [own] = yield* sql<{
      readonly n: number;
    }>`SELECT count(*) AS n FROM fork_orch_questions
      WHERE asker_thread_id = ${askerThreadId} AND status = 'open'`;
    if ((own?.n ?? 0) >= QUESTION_OPEN_PER_ASKER) return "AskerCap" as const;
    const [total] = yield* sql<{
      readonly n: number;
    }>`SELECT count(*) AS n FROM fork_orch_questions
      WHERE root_thread_id = ${rootThreadId} AND status = 'open'`;
    if ((total?.n ?? 0) >= QUESTION_OPEN_PER_ROOT) return "RootCap" as const;
    return null;
  });

  const ask = (input: AskInput): StoreResult<AskOutcome> =>
    guard(
      "Could not save the question.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          if (input.clientRequestId !== undefined) {
            const [prior] = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
              WHERE asker_thread_id = ${input.askerThreadId}
                AND request_namespace = ${input.requestNamespace}
                AND client_request_id = ${input.clientRequestId}`;
            if (prior !== undefined) return { _tag: "Replayed", row: toQuestion(prior) } as const;
          } else {
            const open = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
              WHERE asker_thread_id = ${input.askerThreadId} AND status = 'open' AND escalated_from IS NULL`;
            const wanted = normalizeQuestion(input.question);
            const same = open.find((row) => normalizeQuestion(row.question) === wanted);
            if (same !== undefined) return { _tag: "Replayed", row: toQuestion(same) } as const;
          }
          const refused = yield* admit(input.rootThreadId, input.askerThreadId);
          if (refused !== null) return { _tag: refused } as const;
          yield* sql`INSERT INTO fork_orch_questions (
              question_id, root_thread_id, asker_thread_id, asker_task_id, asker_run_id, asker_depth,
              target_thread_id, escalated_from, question, context, options_json, blocking, status,
              request_namespace, client_request_id, revision, created_at
            ) VALUES (
              ${input.questionId}, ${input.rootThreadId}, ${input.askerThreadId}, ${input.askerTaskId},
              ${input.askerRunId}, ${input.askerDepth},
              ${input.targetThreadId}, NULL, ${input.question}, ${input.context},
              ${optionsJson(input.options)},
              ${input.blocking ? 1 : 0}, 'open', ${input.requestNamespace}, ${input.clientRequestId ?? null},
              1, ${at}
            )`;
          const row = (yield* read(input.questionId))!;
          const outbox = yield* insertOutbox(
            {
              commandId: askCommandId(input.questionId, 0),
              messageId: askCommandId(input.questionId, 0).replace("command:", "message:"),
              threadId: input.targetThreadId,
              kind: "parent_question",
              dedupeKey: `parent_question:${input.questionId}`,
              subjectId: input.questionId,
              text: input.noteText,
              createdBy: "agent",
            },
            at,
          );
          yield* publish(input.rootThreadId);
          return { _tag: "Created", row, outbox } as const;
        }),
      ),
    );

  const note = (
    kind: QuestionNoteKind,
    questionId: string,
    threadId: string,
    text: string,
    at: string,
  ) =>
    insertOutbox(
      {
        commandId: noteCommandId(kind, questionId),
        messageId: noteCommandId(kind, questionId).replace("command:", "message:"),
        threadId,
        kind: "question_answer",
        dedupeKey: `question_${kind}:${questionId}`,
        subjectId: questionId,
        title: kind,
        text,
        createdBy: "agent",
      },
      at,
    );

  /** Answers `questionId` and every open question escalated from it, down the chain; `textFor` builds each asker's note. */
  const answer = (input: {
    readonly questionId: string;
    readonly by: string;
    readonly answer: string;
    readonly textFor: (row: QuestionRow, origin: QuestionRow) => string;
  }): StoreResult<AnswerOutcome> =>
    guard(
      "Could not save the answer.",
      sql.withTransaction(
        Effect.gen(function* () {
          const row = yield* read(input.questionId);
          if (row === null) return { _tag: "Missing" } as const;
          if (row.targetThreadId !== input.by) return { _tag: "NotTarget", row } as const;
          if (row.status !== "open") return { _tag: "Closed", row } as const;
          const at = yield* now;
          const answered: Array<AnsweredRow> = [];
          for (const entry of yield* chainBelow(row)) {
            const closed = yield* close(entry, "answered", at, {
              answer: input.answer,
              by: input.by,
            });
            if (closed === null) continue;
            const outbox = yield* insertOutbox(
              {
                commandId: answerCommandId(closed.questionId),
                messageId: answerCommandId(closed.questionId).replace("command:", "message:"),
                threadId: closed.askerThreadId,
                kind: "question_answer",
                dedupeKey: `question_answer:${closed.questionId}`,
                subjectId: closed.questionId,
                text: input.textFor(closed, row),
                createdBy: "agent",
              },
              at,
            );
            answered.push({ row: closed, outbox });
          }
          if (answered.length === 0) return { _tag: "Closed", row } as const;
          const withdrawn: Array<QuestionRow> = [];
          for (const above of yield* chainAbove(row)) {
            const closed = yield* close(above, "cancelled", at, { reason: "answered by target" });
            if (closed !== null) withdrawn.push(closed);
          }
          yield* abandonOutbox(
            withdrawn.map((entry) => entry.questionId),
            at,
          );
          yield* wake(withdrawn);
          yield* publish(row.rootThreadId);
          return { _tag: "Answered", answered, withdrawn } as const;
        }),
      ),
    );

  const escalate = (input: {
    readonly questionId: string;
    readonly by: string;
    readonly byTaskId: string | null;
    readonly byRunId: string | null;
    readonly byDepth: number;
    readonly newQuestionId: string;
    readonly targetThreadId: string;
    readonly requestNamespace: string;
    readonly build: (origin: QuestionRow) => {
      readonly question: string;
      readonly context: string | null;
      readonly noteText: string;
      readonly noticeText: string | null;
    };
  }): StoreResult<EscalateOutcome> =>
    guard(
      "Could not escalate the question.",
      sql.withTransaction(
        Effect.gen(function* () {
          const origin = yield* read(input.questionId);
          if (origin === null) return { _tag: "Missing" } as const;
          if (origin.targetThreadId !== input.by)
            return { _tag: "NotTarget", row: origin } as const;
          if (origin.status !== "open") return { _tag: "Closed", row: origin } as const;
          if (origin.escalatedAs !== null)
            return { _tag: "AlreadyEscalated", row: origin } as const;
          const refused = yield* admit(origin.rootThreadId, input.by);
          if (refused !== null) return { _tag: refused } as const;
          const at = yield* now;
          const built = input.build(origin);
          yield* sql`INSERT INTO fork_orch_questions (
              question_id, root_thread_id, asker_thread_id, asker_task_id, asker_run_id, asker_depth,
              target_thread_id, escalated_from, question, context, options_json, blocking, status,
              request_namespace, revision, created_at
            ) VALUES (
              ${input.newQuestionId}, ${origin.rootThreadId}, ${input.by}, ${input.byTaskId},
              ${input.byRunId}, ${input.byDepth},
              ${input.targetThreadId}, ${origin.questionId}, ${built.question}, ${built.context},
              ${optionsJson(origin.options)},
              ${origin.blocking ? 1 : 0}, 'open', ${input.requestNamespace}, 1, ${at}
            )`;
          const updated = yield* sql`UPDATE fork_orch_questions
            SET escalated_as = ${input.newQuestionId}, revision = revision + 1
            WHERE question_id = ${origin.questionId} AND status = 'open' AND revision = ${origin.revision}
              AND escalated_as IS NULL RETURNING question_id`;
          if (updated.length === 0) return { _tag: "Closed", row: origin } as const;
          const row = (yield* read(input.newQuestionId))!;
          const outbox = yield* insertOutbox(
            {
              commandId: askCommandId(row.questionId, 0),
              messageId: askCommandId(row.questionId, 0).replace("command:", "message:"),
              threadId: input.targetThreadId,
              kind: "parent_question",
              dedupeKey: `parent_question:${row.questionId}`,
              subjectId: row.questionId,
              text: built.noteText,
              createdBy: "agent",
            },
            at,
          );
          const notice =
            built.noticeText === null
              ? null
              : yield* note(
                  "escalated",
                  origin.questionId,
                  origin.askerThreadId,
                  built.noticeText,
                  at,
                );
          yield* publish(origin.rootThreadId);
          return {
            _tag: "Escalated",
            origin: (yield* read(origin.questionId))!,
            row,
            outbox,
            notice,
          } as const;
        }),
      ),
    );

  /** Moves an open question to a new target once; its first note is abandoned and a fresh one queued. */
  const retarget = (input: {
    readonly questionId: string;
    readonly targetThreadId: string;
    readonly noteText: string;
    readonly noticeText: string;
  }): StoreResult<RetargetOutcome> =>
    guard(
      "Could not move the question.",
      sql.withTransaction(
        Effect.gen(function* () {
          const row = yield* read(input.questionId);
          if (row === null || row.status !== "open") return { _tag: "Closed" } as const;
          const at = yield* now;
          const moved = yield* sql<QuestionDb>`UPDATE fork_orch_questions
            SET target_thread_id = ${input.targetThreadId}, retargeted = 1, revision = revision + 1
            WHERE question_id = ${row.questionId} AND status = 'open' AND revision = ${row.revision}
              AND retargeted = 0
            RETURNING *`;
          if (moved[0] === undefined) return { _tag: "Closed" } as const;
          const outbox = yield* insertOutbox(
            {
              commandId: askCommandId(row.questionId, 1),
              messageId: askCommandId(row.questionId, 1).replace("command:", "message:"),
              threadId: input.targetThreadId,
              kind: "parent_question",
              dedupeKey: `parent_question:${row.questionId}:r1`,
              subjectId: row.questionId,
              text: input.noteText,
              createdBy: "agent",
            },
            at,
          );
          const notice = yield* note(
            "retargeted",
            row.questionId,
            row.askerThreadId,
            input.noticeText,
            at,
          );
          yield* publish(row.rootThreadId);
          return { _tag: "Moved", row: toQuestion(moved[0]), outbox, notice } as const;
        }),
      ),
    );

  /** Nobody is left to answer: this row and every open escalation below it close, each asker getting `textFor`. */
  const markUnanswerable = (input: {
    readonly questionId: string;
    readonly reason: string;
    readonly textFor: (row: QuestionRow) => string;
  }): StoreResult<ReadonlyArray<AnsweredRow>> =>
    guard(
      "Could not close the question.",
      sql.withTransaction(
        Effect.gen(function* () {
          const row = yield* read(input.questionId);
          if (row === null || row.status !== "open") return [];
          const at = yield* now;
          const closedQuestions: Array<QuestionRow> = [];
          for (const entry of yield* chainBelow(row)) {
            const closed = yield* close(entry, "unanswerable", at, { reason: input.reason });
            if (closed !== null) closedQuestions.push(closed);
          }
          yield* abandonOutbox(
            closedQuestions.map((entry) => entry.questionId),
            at,
          );
          const closedRows: Array<AnsweredRow> = [];
          for (const closed of closedQuestions) {
            closedRows.push({
              row: closed,
              outbox: yield* note(
                "unanswerable",
                closed.questionId,
                closed.askerThreadId,
                input.textFor(closed),
                at,
              ),
            });
          }
          yield* wake(closedRows.map((entry) => entry.row));
          yield* publish(row.rootThreadId);
          return closedRows;
        }),
      ),
    );

  const cancelRows = Effect.fn("OrchQuestions.cancelRows")(function* (
    rows: ReadonlyArray<QuestionDb>,
    reason: string,
    at: string,
  ) {
    const closedRows: Array<QuestionRow> = [];
    const seen = new Set<string>();
    const queue = rows.map(toQuestion);
    for (let index = 0; index < queue.length; index++) {
      const row = queue[index]!;
      if (seen.has(row.questionId)) continue;
      seen.add(row.questionId);
      const closed = yield* close(row, "cancelled", at, { reason });
      if (closed === null) continue;
      closedRows.push(closed);
      if (closed.escalatedAs !== null) {
        const above = yield* read(closed.escalatedAs);
        if (above !== null && above.status === "open") queue.push(above);
      }
    }
    yield* abandonOutbox(
      closedRows.map((row) => row.questionId),
      at,
    );
    yield* wake(closedRows);
    for (const root of new Set(closedRows.map((row) => row.rootThreadId))) yield* publish(root);
    return closedRows;
  });

  /** Cancels what these threads asked, plus an escalation left with nobody behind it; `blocking` rows stay unless `all`. */
  const cancelAsked = (
    threadIds: ReadonlyArray<string>,
    reason: string,
    scope: "all" | "non_blocking",
    createdAtMax?: string,
  ): StoreResult<Closed> =>
    guard(
      "Could not cancel the questions.",
      sql.withTransaction(
        Effect.gen(function* () {
          if (threadIds.length === 0) return { rows: [] };
          const at = yield* now;
          const rows = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
            WHERE status = 'open' AND asker_thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))
              AND (${scope === "all" ? 1 : 0} = 1 OR blocking = 0)
              AND (${createdAtMax === undefined ? 1 : 0} = 1 OR created_at <= ${createdAtMax ?? ""})`;
          const closed = yield* cancelRows(rows, reason, at);
          if (scope === "all") {
            yield* sql`UPDATE fork_orch_outbox SET state = 'abandoned', last_error = ${QUESTION_CLOSED}, updated_at = ${at}
              WHERE kind = 'question_answer' AND state = 'pending'
                AND thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))
                AND (${createdAtMax === undefined ? 1 : 0} = 1
                  OR subject_id IN (
                    SELECT question_id FROM fork_orch_questions WHERE created_at <= ${createdAtMax ?? ""}
                  ))`;
          }
          return { rows: closed };
        }),
      ),
    );

  /** Ids of what cancelling these threads closes: their open questions and the questions whose answer note is still queued to them. */
  const closableBy = (threadIds: ReadonlyArray<string>): StoreResult<ReadonlyArray<string>> =>
    guard(
      "Could not read the questions.",
      Effect.gen(function* () {
        if (threadIds.length === 0) return [];
        const open = yield* sql<{
          readonly question_id: string;
        }>`SELECT question_id FROM fork_orch_questions
          WHERE status = 'open' AND asker_thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))`;
        const noted = yield* sql<{
          readonly subject_id: string;
        }>`SELECT subject_id FROM fork_orch_outbox
          WHERE kind = 'question_answer' AND state = 'pending'
            AND thread_id IN (SELECT value FROM json_each(${ids(threadIds)}))`;
        return [
          ...new Set([
            ...open.map((row) => row.question_id),
            ...noted.map((row) => row.subject_id),
          ]),
        ].toSorted();
      }),
    );

  /** Cancels exactly these questions and abandons their queued notes; any other question is left alone. */
  const cancelByIds = (questionIds: ReadonlyArray<string>, reason: string): StoreResult<Closed> =>
    guard(
      "Could not cancel the questions.",
      sql.withTransaction(
        Effect.gen(function* () {
          if (questionIds.length === 0) return { rows: [] };
          const at = yield* now;
          const rows = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
            WHERE status = 'open' AND question_id IN (SELECT value FROM json_each(${ids(questionIds)}))`;
          const closed = yield* cancelRows(rows, reason, at);
          yield* abandonOutbox(questionIds, at);
          return { rows: closed };
        }),
      ),
    );

  /** Inside the caller's transaction: a mode switch-off or a root deletion closes every open question of the root. */
  const cancelForRootRaw = Effect.fn("OrchQuestions.cancelForRoot")(function* (
    rootThreadId: string,
    reason: string,
    at: string,
  ) {
    const rows = yield* sql<QuestionDb>`SELECT * FROM fork_orch_questions
      WHERE status = 'open' AND root_thread_id = ${rootThreadId}`;
    return yield* cancelRows(rows, reason, at);
  });

  const cancelForRoot = (rootThreadId: string, reason: string): StoreResult<Closed> =>
    guard(
      "Could not cancel the questions.",
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* now;
          return { rows: yield* cancelForRootRaw(rootThreadId, reason, at) };
        }),
      ),
    );

  const openForRoot = (
    rootThreadId: string,
    limit: number,
  ): StoreResult<ReadonlyArray<QuestionRow>> =>
    query(
      "Could not list the questions.",
      sql<QuestionDb>`SELECT * FROM fork_orch_questions
        WHERE root_thread_id = ${rootThreadId} AND status = 'open'
        ORDER BY created_at, question_id LIMIT ${limit}`.pipe(
        Effect.map((rows) => rows.map(toQuestion)),
      ),
    );

  const openAskedBy = (askerThreadId: string): StoreResult<ReadonlyArray<QuestionRow>> =>
    query(
      "Could not list the questions.",
      sql<QuestionDb>`SELECT * FROM fork_orch_questions
        WHERE asker_thread_id = ${askerThreadId} AND status = 'open' AND escalated_from IS NULL
        ORDER BY created_at, question_id`.pipe(Effect.map((rows) => rows.map(toQuestion))),
    );

  const openFor = (targetThreadId: string): StoreResult<ReadonlyArray<QuestionRow>> =>
    query(
      "Could not list the questions.",
      sql<QuestionDb>`SELECT * FROM fork_orch_questions
        WHERE target_thread_id = ${targetThreadId} AND status = 'open'
        ORDER BY created_at, question_id`.pipe(Effect.map((rows) => rows.map(toQuestion))),
    );

  const hasOpenBlocking = (askerThreadId: string): StoreResult<boolean> =>
    query(
      "Could not read the questions.",
      sql<{ readonly n: number }>`SELECT count(*) AS n FROM fork_orch_questions
        WHERE asker_thread_id = ${askerThreadId} AND status = 'open' AND blocking = 1
          AND escalated_from IS NULL`.pipe(Effect.map((rows) => (rows[0]?.n ?? 0) > 0)),
    );

  return {
    get,
    getForRoot,
    ask,
    answer,
    escalate,
    retarget,
    markUnanswerable,
    cancelAsked,
    closableBy,
    cancelByIds,
    cancelForRoot,
    cancelForRootRaw,
    openForRoot,
    openAskedBy,
    openFor,
    hasOpenBlocking,
  };
};

export type QuestionQueries = ReturnType<typeof makeQuestionQueries>;
