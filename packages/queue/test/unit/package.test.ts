import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";

// Loads the BUILT package the way services do: plain Node ESM (import) and CommonJS (require).
// The other tests run the TypeScript source through tsx, which forgives things plain Node does not
// (e.g. extensionless deep imports in the ESM build).
const pkg = join(__dirname, "..", "..");
const built = existsSync(join(pkg, "dist", "index.mjs")) && existsSync(join(pkg, "dist", "index.js"));

for (const [kind, code] of [
  ["ESM import", `import("@teamdurbin/queue").then((m) => { if (typeof m.createQueue !== "function") process.exit(1); new m.SchemaValidator(undefined, {}); })`],
  ["CommonJS require", `const m = require("@teamdurbin/queue"); if (typeof m.createQueue !== "function") process.exit(1); new m.SchemaValidator(undefined, {});`],
] as const) {
  test(`built package loads with ${kind}`, { skip: built ? false : "run npm run build first" }, () => {
    execFileSync(process.execPath, ["-e", code], { cwd: pkg, stdio: "pipe" });
  });
}
