// @effect-diagnostics-next-line nodeBuiltinImport:off - the script under test is run with a plain synchronous sh.
import * as NodeChildProcess from "node:child_process";
// @effect-diagnostics-next-line nodeBuiltinImport:off - synchronous reads keep the assertions plain.
import * as NodeFS from "node:fs";

import { it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import { assert } from "vite-plus/test";

import {
  ANTIGRAVITY_ALLOWED_SUBAGENT,
  ANTIGRAVITY_NO_SUBAGENTS_HOOK,
  ANTIGRAVITY_NO_SUBAGENTS_MATCHER,
  installAntigravityNoSubagentsHook,
} from "./antigravityHooks.ts";

interface HookGroups {
  readonly [event: string]: ReadonlyArray<{
    readonly matcher: string;
    readonly hooks: ReadonlyArray<unknown>;
  }>;
}

const readHooks = (hooksPath: string): Record<string, HookGroups> =>
  JSON.parse(NodeFS.readFileSync(hooksPath, "utf8"));

it.layer(NodeServices.layer)("Antigravity no-subagents hook", (it) => {
  const makeProfile = Effect.fn(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const profile = yield* fs.makeTempDirectoryScoped();
    return {
      profile,
      hooksPath: path.join(profile, "config", "hooks.json"),
      scriptPath: path.join(profile, "umcode", "deny-subagents.sh"),
    };
  });

  it.effect(
    "creates hooks.json from scratch with the exact matcher and exempts browser_subagent",
    () =>
      Effect.gen(function* () {
        const { profile, hooksPath, scriptPath } = yield* makeProfile();
        yield* installAntigravityNoSubagentsHook(profile);
        const group = readHooks(hooksPath)[ANTIGRAVITY_NO_SUBAGENTS_HOOK]!.PreToolUse![0]!;
        assert.equal(group.matcher, "invoke_subagent|define_subagent|manage_subagents|swarm");
        assert.equal(group.matcher, ANTIGRAVITY_NO_SUBAGENTS_MATCHER);
        const matcher = new RegExp(`^(?:${group.matcher})$`);
        for (const denied of ["invoke_subagent", "define_subagent", "manage_subagents", "swarm"]) {
          assert.isTrue(matcher.test(denied), denied);
        }
        for (const allowed of ["browser_subagent", "run_command", "view_file"]) {
          assert.isFalse(new RegExp(group.matcher).test(allowed), allowed);
        }
        assert.deepEqual(group.hooks, [
          { type: "command", command: `sh '${scriptPath}'`, timeout: 10 },
        ]);
        assert.equal(NodeFS.statSync(scriptPath).mode & 0o777, 0o755);
      }).pipe(Effect.scoped),
  );

  it.effect("keeps other hooks and is idempotent across restarts", () =>
    Effect.gen(function* () {
      const { profile, hooksPath } = yield* makeProfile();
      const fs = yield* FileSystem.FileSystem;
      const userHooks = {
        "lint-checker": {
          PostToolUse: [
            { matcher: "run_command", hooks: [{ type: "command", command: "./lint.sh" }] },
          ],
        },
        "umcode-no-subagents": { PreToolUse: [] },
      };
      yield* fs.makeDirectory(`${profile}/config`, { recursive: true });
      yield* fs.writeFileString(hooksPath, JSON.stringify(userHooks));
      yield* installAntigravityNoSubagentsHook(profile);
      const first = NodeFS.readFileSync(hooksPath, "utf8");
      yield* installAntigravityNoSubagentsHook(profile);
      yield* installAntigravityNoSubagentsHook(profile);
      assert.equal(NodeFS.readFileSync(hooksPath, "utf8"), first);
      const merged = readHooks(hooksPath);
      assert.deepEqual(merged["lint-checker"], userHooks["lint-checker"]);
      assert.deepEqual(Object.keys(merged).toSorted(), ["lint-checker", "umcode-no-subagents"]);
      assert.lengthOf(merged["umcode-no-subagents"]!.PreToolUse!, 1);
    }).pipe(Effect.scoped),
  );

  it.effect("leaves a hooks.json that is not a JSON object untouched", () =>
    Effect.gen(function* () {
      const { profile, hooksPath } = yield* makeProfile();
      const fs = yield* FileSystem.FileSystem;
      yield* fs.makeDirectory(`${profile}/config`, { recursive: true });
      yield* fs.writeFileString(hooksPath, "[1, 2");
      yield* installAntigravityNoSubagentsHook(profile);
      assert.equal(NodeFS.readFileSync(hooksPath, "utf8"), "[1, 2");
    }).pipe(Effect.scoped),
  );

  it.effect("leaves hooks.json untouched when it cannot be read for any reason but NotFound", () =>
    Effect.gen(function* () {
      const { profile, hooksPath } = yield* makeProfile();
      const fs = yield* FileSystem.FileSystem;
      const userHooks = JSON.stringify({ mine: { Stop: [] } });
      yield* fs.makeDirectory(`${profile}/config`, { recursive: true });
      yield* fs.writeFileString(hooksPath, userHooks);
      yield* installAntigravityNoSubagentsHook(profile).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fs,
          readFileString: (file, encoding) =>
            file === hooksPath
              ? Effect.fail(
                  PlatformError.systemError({
                    _tag: "PermissionDenied",
                    module: "FileSystem",
                    method: "readFileString",
                    pathOrDescriptor: file,
                  }),
                )
              : fs.readFileString(file, encoding),
        }),
      );
      assert.equal(NodeFS.readFileSync(hooksPath, "utf8"), userHooks);
    }).pipe(Effect.scoped),
  );

  it.effect("ships a script that exits 0 and prints a deny decision", () =>
    Effect.gen(function* () {
      const { profile, scriptPath } = yield* makeProfile();
      yield* installAntigravityNoSubagentsHook(profile);
      const stdin = JSON.stringify({
        conversationId: "ec33ebf9-0cba-4100-8142-c61503f6c587",
        hookEventName: "PreToolUse",
        toolCall: { id: "toolu_01", name: "invoke_subagent", args: {} },
      });
      const stdout = NodeChildProcess.execFileSync("sh", [scriptPath], {
        input: stdin,
        encoding: "utf8",
      });
      const decision: { decision: string; reason: string } = JSON.parse(stdout);
      assert.equal(decision.decision, "deny");
      assert.include(decision.reason, "t3_orch_delegate");
      const direct = NodeChildProcess.execFileSync(scriptPath, { input: stdin, encoding: "utf8" });
      assert.equal(direct, stdout);
    }).pipe(Effect.scoped),
  );

  // Shape captured from agy 1.5.25 running gemini-4-neon's image request.
  const imageGeneratorCall = {
    artifactDirectoryPath: "/profile/antigravity-acp/brain/5dfd3441",
    conversationId: "5dfd3441-1162-439e-a123-f8e291e0b894",
    cwd: "/work",
    hookEventName: "PreToolUse",
    lastUserInput: "Use the image-generator subagent to draw a red apple.",
    modelName: "gemini-4-neon-high",
    rootConversationId: "5dfd3441-1162-439e-a123-f8e291e0b894",
    stepIdx: 2,
    toolCall: {
      args: {
        Prompt: "A red apple on white.",
        Role: "Image Generator",
        TypeName: "image-generator",
      },
      id: "call_553901426659844496",
      name: "invoke_subagent",
    },
    transcriptPath: "/profile/antigravity-acp/brain/5dfd3441/transcript_full.jsonl",
    workspacePaths: ["/work"],
  };

  const decide = Effect.fn(function* (stdin: string) {
    const { profile, scriptPath } = yield* makeProfile();
    yield* installAntigravityNoSubagentsHook(profile);
    const stdout = NodeChildProcess.execFileSync("sh", [scriptPath], {
      input: stdin,
      encoding: "utf8",
    });
    const decision: { decision: string } = JSON.parse(stdout);
    return decision.decision;
  });

  it.effect("allows only invoke_subagent of image-generator", () =>
    Effect.gen(function* () {
      assert.equal(ANTIGRAVITY_ALLOWED_SUBAGENT, "image-generator");
      assert.equal(yield* decide(JSON.stringify(imageGeneratorCall)), "allow");
      assert.equal(yield* decide(JSON.stringify(imageGeneratorCall, null, 2)), "allow");
      const call = (name: string, typeName: string) =>
        JSON.stringify({
          ...imageGeneratorCall,
          toolCall: { ...imageGeneratorCall.toolCall, name, args: { TypeName: typeName } },
        });
      assert.equal(yield* decide(call("invoke_subagent", "general")), "deny");
      assert.equal(yield* decide(call("invoke_subagent", "image-generator-2")), "deny");
      assert.equal(yield* decide(call("define_subagent", "image-generator")), "deny");
      assert.equal(yield* decide(call("swarm", "image-generator")), "deny");
    }).pipe(Effect.scoped),
  );

  it.effect("denies when only string contents or a repeated key name image-generator", () =>
    Effect.gen(function* () {
      const spoofed = JSON.stringify({
        lastUserInput: `"name":"invoke_subagent" "TypeName":"image-generator"`,
        toolCall: { args: { TypeName: "general" }, name: "invoke_subagent" },
      });
      assert.equal(yield* decide(spoofed), "deny");
      const repeated = `{"toolCall":{"args":{"TypeName":"image-generator","TypeName":"general"},"name":"invoke_subagent"}}`;
      assert.equal(yield* decide(repeated), "deny");
      assert.equal(yield* decide(""), "deny");
    }).pipe(Effect.scoped),
  );
});
