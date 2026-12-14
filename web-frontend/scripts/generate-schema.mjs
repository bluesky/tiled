// Regenerate src/openapi_schemas.ts from the Tiled server's OpenAPI spec.
//
// The spec comes from scripts/dump_openapi.py, run in a Python environment
// that has tiled's server dependencies, made by either uv or pixi. By default
// uv is used if it is on PATH, otherwise pixi. To choose, pass `uv` or `pixi`
// as an argument (`npm run generate-schema -- pixi`) or set
// TILED_SCHEMA_RUNNER.
//
// The TypeScript is printed by the openapi-typescript pinned in
// scripts/codegen/package-lock.json.

import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const scriptsDir = dirname(fileURLToPath(import.meta.url));
const frontendDir = resolve(scriptsDir, "..");
const repoDir = resolve(frontendDir, "..");
const codegenDir = join(scriptsDir, "codegen");
const output = join(frontendDir, "src", "openapi_schemas.ts");
const isWindows = process.platform === "win32";

function run(command, args, options = {}) {
  console.log(`$ ${command} ${args.join(" ")}`);
  const result = spawnSync(command, args, {
    stdio: "inherit",
    // npm, npx and the node_modules/.bin shims are .cmd files on Windows.
    shell: isWindows,
    ...options,
  });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`${command} exited with status ${result.status}`);
  }
}

function onPath(command) {
  const probe = spawnSync(command, ["--version"], {
    stdio: "ignore",
    shell: isWindows,
  });
  return !probe.error && probe.status === 0;
}

function chooseRunner() {
  const requested = process.argv[2] ?? process.env.TILED_SCHEMA_RUNNER;
  if (requested) {
    if (requested !== "uv" && requested !== "pixi") {
      throw new Error(`Unknown runner "${requested}": use "uv" or "pixi".`);
    }
    return requested;
  }
  if (onPath("uv")) return "uv";
  if (onPath("pixi")) return "pixi";
  throw new Error(
    "Neither uv nor pixi was found on PATH. Install one of them: " +
      "https://docs.astral.sh/uv/ or https://pixi.sh/",
  );
}

const pythonCommands = {
  uv: (script, out) => [
    "uv",
    ["run", "--project", repoDir, "--extra", "server", "python", script, out],
  ],
  pixi: (script, out) => [
    "pixi",
    [
      "run",
      "--manifest-path",
      join(repoDir, "pixi.toml"),
      "--environment",
      "server",
      "python",
      script,
      out,
    ],
  ],
};

const runner = chooseRunner();
const workDir = mkdtempSync(join(tmpdir(), "tiled-openapi-"));
const specPath = join(workDir, "openapi.json");
try {
  const [command, args] = pythonCommands[runner](
    join(scriptsDir, "dump_openapi.py"),
    specPath,
  );
  run(command, args, { cwd: repoDir });

  if (!existsSync(join(codegenDir, "node_modules"))) {
    run("npm", ["ci", "--no-audit", "--no-fund"], { cwd: codegenDir });
  }
  const bin = (dir, name) =>
    join(dir, "node_modules", ".bin", isWindows ? `${name}.cmd` : name);
  run(bin(codegenDir, "openapi-typescript"), [specPath, "--output", output]);
  run(bin(frontendDir, "prettier"), ["--write", output]);
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
