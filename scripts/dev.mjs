import { spawn } from "node:child_process";

const isWin = process.platform === "win32";
const procs = [];

function start(name, cmd, args) {
  const child = spawn(cmd, args, {
    stdio: "inherit",
    shell: isWin,
  });
  child.on("exit", (code) => {
    if (code !== null && code !== 0) {
      console.error(`[${name}] exited with code ${code}`);
    }
  });
  procs.push(child);
}

start("api", "uv", [
  "run",
  "--package",
  "workbench-api",
  "uvicorn",
  "workbench_api.main:app",
  "--reload",
  "--port",
  "8000",
]);

start("web", "npm", ["--workspace=apps/web", "run", "dev"]);

function shutdown() {
  for (const p of procs) {
    try {
      p.kill("SIGINT");
    } catch {
      // ignore
    }
  }
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
