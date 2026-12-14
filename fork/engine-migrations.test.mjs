import * as NodeAssert from "node:assert/strict";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeTest from "node:test";

const assert = NodeAssert.default ?? NodeAssert;
const test = NodeTest.test;

const repoRoot = NodePath.resolve(import.meta.dirname, "..");
const migrationsDir = "apps/server/src/persistence/Migrations";
const migrationFile = /^\d+_\w+\.ts$/;

// The fork-sync workflow has the local `upstream` mirror; a plain clone has origin/upstream.
const upstreamRefs = [
  "refs/heads/upstream",
  "refs/remotes/origin/upstream",
  "refs/remotes/pingdotgg/main",
];

function git(args) {
  return NodeChildProcess.execFileSync("git", args, {
    cwd: repoRoot,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "ignore"],
  });
}

function findUpstreamRef() {
  for (const ref of upstreamRefs) {
    try {
      git(["rev-parse", "--verify", "--quiet", ref]);
      return ref;
    } catch {
      // Try the next name.
    }
  }
  return undefined;
}

// Upstream owns every numeric migration id. A fork migration under one collides with upstream's
// next migration and leaves databases unopenable; put fork schema in
// apps/server/src/fork/persistence/forkMigrations.ts instead.
test("engine migrations are all upstream's", (t) => {
  const ref = findUpstreamRef();
  if (ref === undefined) {
    t.skip("no upstream ref; fetch origin upstream to run this check");
    return;
  }
  const upstreamFiles = new Set(
    git(["ls-tree", "--name-only", `${ref}:${migrationsDir}`])
      .split("\n")
      .filter((name) => migrationFile.test(name)),
  );
  const forkOnly = NodeFS.readdirSync(NodePath.join(repoRoot, migrationsDir)).filter(
    (name) => migrationFile.test(name) && !upstreamFiles.has(name),
  );
  assert.deepEqual(
    forkOnly,
    [],
    `Fork-only migrations under upstream ids (compared with ${ref}): ${forkOnly.join(", ")}. ` +
      "Move them to apps/server/src/fork/persistence/forkMigrations.ts.",
  );
});
