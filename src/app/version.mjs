/**
 * Version / commit reporting for Twelve.
 *
 * The live deployment copies src/ into the gateway home and runs it
 * with no .git directory, so the commit cannot come from git alone.
 * Resolution order (first hit wins; anything missing is null, never
 * fatal):
 *   version: package.json found by walking up from this module, else
 *            <home>/package.json.
 *   commit:  $TWELVE_COMMIT, else commit.txt next to src/ (the
 *            gateway home in a live copy) or in <home>, else
 *            `git rev-parse HEAD` in the package.json directory
 *            (only when a .git checkout is present).
 *
 * Importing this module has no side effects; getVersionInfo() does
 * only local file reads and at most one git invocation.
 *
 * Node stdlib only.
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const COMMIT_RE = /^[0-9a-f]{7,40}$/i;

function isCommit(value) {
  return typeof value === "string" && COMMIT_RE.test(value.trim());
}

/** Walk up from `startDir` looking for a package.json with a version. */
function findPackage(startDir) {
  let dir = path.resolve(startDir);
  for (;;) {
    const candidate = path.join(dir, "package.json");
    try {
      const pkg = JSON.parse(fs.readFileSync(candidate, "utf-8"));
      if (pkg && typeof pkg.version === "string" && pkg.version.trim() !== "") {
        return { version: pkg.version.trim(), dir };
      }
    } catch {
      /* not here (or unreadable) — keep walking up */
    }
    const parent = path.dirname(dir);
    if (parent === dir) return null;
    dir = parent;
  }
}

/** First line of a commit.txt file, or null when absent/invalid. */
function readCommitFile(file) {
  try {
    const line = fs.readFileSync(file, "utf-8").split("\n")[0]?.trim() ?? "";
    return isCommit(line) ? line : null;
  } catch {
    return null;
  }
}

function gitCommit(cwd) {
  try {
    const out = execFileSync("git", ["rev-parse", "HEAD"], {
      cwd,
      timeout: 5000,
      stdio: ["ignore", "pipe", "ignore"],
      encoding: "utf-8",
    }).trim();
    return isCommit(out) ? out : null;
  } catch {
    return null;
  }
}

/**
 * @param {string} [home] — the server home (TWELVE_HOME /
 *   GATEWAY_HOME); used for <home>/package.json and
 *   <home>/commit.txt lookups.
 * @returns {{ version: string|null, commit: string|null }}
 */
export function getVersionInfo(home) {
  const moduleDir = path.dirname(fileURLToPath(import.meta.url));
  // src/app -> src -> <repo root | gateway home>.
  const srcParent = path.resolve(moduleDir, "..", "..");

  const fromModule = findPackage(moduleDir);
  const fromHome =
    home && path.resolve(home) !== (fromModule?.dir ?? "")
      ? findPackage(path.resolve(home))
      : null;
  const pkg = fromModule ?? fromHome;
  const version = pkg?.version ?? null;

  const envCommit = process.env.TWELVE_COMMIT;
  if (isCommit(envCommit)) return { version, commit: envCommit.trim() };

  const commitFiles = [];
  if (home) commitFiles.push(path.join(path.resolve(home), "commit.txt"));
  commitFiles.push(path.join(srcParent, "commit.txt"));
  for (const file of commitFiles) {
    const commit = readCommitFile(file);
    if (commit) return { version, commit };
  }

  const commit = gitCommit(pkg?.dir ?? srcParent);
  return { version, commit };
}
