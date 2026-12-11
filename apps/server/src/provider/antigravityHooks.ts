import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

export const ANTIGRAVITY_NO_SUBAGENTS_HOOK = "umcode-no-subagents";
/** browser_subagent is exempt: Umcode keeps agy's browser tooling. */
export const ANTIGRAVITY_NO_SUBAGENTS_MATCHER =
  "invoke_subagent|define_subagent|manage_subagents|swarm";
const DENY_SCRIPT_RELATIVE = ["umcode", "deny-subagents.sh"] as const;

/** The one native subagent allowed: agy's built-in image generation has no T3 equivalent. */
export const ANTIGRAVITY_ALLOWED_SUBAGENT = "image-generator";

// agy sends one JSON object on stdin, with the call under toolCall: {name, args: {TypeName, ...}}.
// Dropping escapes first leaves only structural quotes, so text inside string values (the user's
// prompt is in lastUserInput) cannot pose as a key. A repeated key yields two lines and is denied.
const ANTIGRAVITY_DENY_SUBAGENTS_SCRIPT = String.raw`#!/bin/sh
structure=$(cat | sed 's/\\.//g')
member() { printf '%s' "$structure" | grep -oE "\"$1\"[[:space:]]*:[[:space:]]*\"[^\"]*\"" | sed 's/.*"\([^"]*\)"$/\1/'; }
if [ "$(member name)" = "invoke_subagent" ] && [ "$(member TypeName)" = "${ANTIGRAVITY_ALLOWED_SUBAGENT}" ]; then
  printf '{"decision":"allow"}\n'
else
  printf '{"decision":"deny","reason":"Native subagents are disabled in Umcode; use T3 delegate_task or t3_orch_delegate instead."}\n'
fi
`;

const HooksFile = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const decodeHooksFile = Schema.decodeUnknownOption(HooksFile);
const encodeHooksFile = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown, { space: 2 }));
const encodeCompact = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const shellQuote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

const antigravityNoSubagentsHookEntry = (scriptPath: string) => ({
  PreToolUse: [
    {
      matcher: ANTIGRAVITY_NO_SUBAGENTS_MATCHER,
      hooks: [{ type: "command", command: `sh ${shellQuote(scriptPath)}`, timeout: 10 }],
    },
  ],
});

/** agy fails open on hook errors, so the script is plain sh with no dependencies. */
export const installAntigravityNoSubagentsHook = Effect.fn("installAntigravityNoSubagentsHook")(
  function* (profileDirectory: string) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const scriptPath = path.join(profileDirectory, ...DENY_SCRIPT_RELATIVE);
    const hooksPath = path.join(profileDirectory, "config", "hooks.json");

    const currentScript = yield* fs
      .readFileString(scriptPath)
      .pipe(Effect.orElseSucceed((): string | undefined => undefined));
    if (currentScript !== ANTIGRAVITY_DENY_SUBAGENTS_SCRIPT) {
      yield* fs.makeDirectory(path.dirname(scriptPath), { recursive: true });
      yield* fs.writeFileString(scriptPath, ANTIGRAVITY_DENY_SUBAGENTS_SCRIPT);
    }
    yield* fs.chmod(scriptPath, 0o755);

    // Only a missing file is a fresh install; any other failure must not cost the user's hooks.
    const read = yield* fs.readFileString(hooksPath).pipe(
      Effect.asSome,
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(Option.none<string>())),
      Effect.result,
    );
    if (Result.isFailure(read)) {
      yield* Effect.logWarning(
        "Antigravity hooks.json could not be read; subagent block skipped.",
        {
          hooksPath,
          error: read.failure,
        },
      );
      return;
    }
    const existingText = Option.getOrUndefined(read.success);
    const existing =
      existingText === undefined || existingText.trim() === ""
        ? Option.some<Record<string, unknown>>({})
        : decodeHooksFile(existingText);
    if (Option.isNone(existing)) {
      yield* Effect.logWarning(
        "Antigravity hooks.json is not a JSON object; subagent block skipped.",
        {
          hooksPath,
        },
      );
      return;
    }
    const entry = antigravityNoSubagentsHookEntry(scriptPath);
    const current = existing.value[ANTIGRAVITY_NO_SUBAGENTS_HOOK];
    if (current !== undefined && encodeCompact(current) === encodeCompact(entry)) return;
    yield* fs.makeDirectory(path.dirname(hooksPath), { recursive: true });
    const temporary = `${hooksPath}.t3-tmp`;
    yield* fs.writeFileString(
      temporary,
      `${encodeHooksFile({ ...existing.value, [ANTIGRAVITY_NO_SUBAGENTS_HOOK]: entry })}\n`,
    );
    yield* fs.rename(temporary, hooksPath);
  },
);
