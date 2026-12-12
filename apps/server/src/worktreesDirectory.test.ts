import * as NodePath from "@effect/platform-node/NodePath";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

import { managedWorktreesDirectories, resolveWorktreesDirectory } from "./worktreesDirectory.ts";

const DEFAULT = "C:\\t3\\worktrees";
const HOME = "C:\\Users\\me";

it.effect("takes only drive and UNC paths as absolute on Windows", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const resolve = (setting: string) => resolveWorktreesDirectory(setting, DEFAULT, path, HOME);
    assert.equal(resolve("D:/trees"), "D:\\trees");
    assert.equal(resolve("~/trees"), "C:\\Users\\me\\trees");
    assert.equal(resolve("\\\\nas\\share\\trees"), "\\\\nas\\share\\trees");
    // Synced from macOS or Linux, or relative to the current drive.
    assert.isNull(resolve("/Users/me/trees"));
    assert.isNull(resolve("\\trees"));
    assert.isNull(resolve("D:trees"));
    assert.isNull(resolve("D:\\"));
    assert.isNull(resolve("\\\\nas\\share"));
  }).pipe(Effect.provide(NodePath.layerWin32)),
);

it.effect("lists a Windows folder once whatever its case", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const settings = {
      worktreesDirectory: "D:\\Trees",
      previousWorktreesDirectories: ["d:\\trees\\", "c:\\T3\\Worktrees"],
    };
    assert.deepEqual(managedWorktreesDirectories(settings, DEFAULT, path, HOME), [
      DEFAULT,
      "D:\\Trees",
    ]);
  }).pipe(Effect.provide(NodePath.layerWin32)),
);

it.effect("keeps folders that differ in case on other platforms", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const settings = { worktreesDirectory: "/Trees", previousWorktreesDirectories: ["/trees"] };
    assert.deepEqual(managedWorktreesDirectories(settings, "/t3/worktrees", path, "/home/me"), [
      "/t3/worktrees",
      "/Trees",
      "/trees",
    ]);
  }).pipe(Effect.provide(NodePath.layerPosix)),
);
