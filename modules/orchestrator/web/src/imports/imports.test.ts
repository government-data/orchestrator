import { describe, expect, it } from "vitest";
import { formatBytes, items, problem, propose, type FoundArtefact } from "./imports";

const artefact = (over: Partial<FoundArtefact>): FoundArtefact => ({
  path: "/srv/flows/sales/daily/report",
  segments: ["sales", "daily", "report"],
  sha256: "ab".repeat(32),
  size_bytes: 2048,
  flags: [],
  schedules: [],
  ...over,
});

describe("an import", () => {
  it("proposes the folder from the first segment and the name from the rest", () => {
    expect(propose(artefact({}))).toMatchObject({ folder: "sales", name: "daily/report", picked: false });
    expect(propose(artefact({ segments: ["alone"] }))).toMatchObject({ folder: "", name: "alone" });
  });

  it("needs flags confirmed before an artefact with any can go", () => {
    const flagged = artefact({ flags: [{ kind: "code", subject: "node 4" }] });
    const c = { ...propose(flagged), picked: true, kind: "batch" };
    expect(problem(c)).toBe("flags");
    expect(problem({ ...c, flagsConfirmed: true })).toBeNull();
  });

  it("says what is missing: folder, name, kind, timeout", () => {
    const c = { ...propose(artefact({})), picked: true, kind: "batch" };
    expect(problem({ ...c, folder: " " })).toBe("folder");
    expect(problem({ ...c, name: "x".repeat(201) })).toBe("name");
    expect(problem({ ...c, kind: "" })).toBe("kind");
    expect(problem({ ...c, timeoutMinutes: 0 })).toBe("timeout");
    expect(problem(c)).toBeNull();
  });

  it("sends only picked, complete choices with their artefact's flags exactly", () => {
    const flags = [{ kind: "path" as const, subject: "/data/in.csv" }];
    const a = artefact({ flags });
    const b = artefact({ path: "/srv/flows/b", segments: ["x", "b"] });
    const choices = [
      { ...propose(a), picked: true, kind: " batch ", flagsConfirmed: true, timeoutMinutes: 1.5 },
      { ...propose(b), picked: false, kind: "batch" },
    ];
    expect(items(choices, [a, b])).toEqual([
      {
        path: a.path,
        folder: "sales",
        name: "daily/report",
        kind: "batch",
        timeout_secs: 90,
        confirmed_flags: flags,
      },
    ]);
  });

  it("writes sizes in their unit", () => {
    expect(formatBytes(512)).toBe("512 B");
    expect(formatBytes(2048)).toBe("2.0 KB");
    expect(formatBytes(5 * 1024 * 1024)).toBe("5.0 MB");
  });
});
