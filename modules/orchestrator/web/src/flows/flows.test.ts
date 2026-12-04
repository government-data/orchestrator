import { describe, expect, it } from "vitest";
import type { Flow, RunState } from "../api";
import {
  engineLabel,
  flowStatus,
  formatSeconds,
  matchesStatus,
  parseStatus,
  searchFlows,
  versionText,
} from "./flows";

const flow = (over: Partial<Flow>): Flow => ({
  id: "f",
  folder_id: "d1",
  name: "Daily",
  description: "",
  engine: "e",
  line: "-",
  kind: "k",
  cluster: null,
  parameters: {},
  timeout_secs: 60,
  allow_overlap: false,
  paused_at: null,
  enabled: true,
  ...over,
});

describe("the flows list", () => {
  const folders = [
    { id: "d1", name: "Finanzas" },
    { id: "d2", name: "Ventas" },
  ];
  const flows = [
    flow({ id: "a", name: "Cierre", description: "informe diario" }),
    flow({ id: "b", name: "Informé mensual", folder_id: "d2" }),
    flow({ id: "c", name: "Carga", folder_id: "d2" }),
  ];

  it("finds every word in any field, the name's first, without accents", () => {
    expect(searchFlows(flows, folders, "informe").map((f) => f.id)).toEqual(["b", "a"]);
    expect(searchFlows(flows, folders, "ventas carga").map((f) => f.id)).toEqual(["c"]);
    expect(searchFlows(flows, folders, "  ")).toBe(flows);
  });

  it("tells a disabled, a paused and an active flow apart", () => {
    expect(flowStatus(flow({ enabled: false, paused_at: "2026-11-30T00:00:00Z" }))).toBe("disabled");
    expect(flowStatus(flow({ paused_at: "2026-11-30T00:00:00Z" }))).toBe("paused");
    expect(flowStatus(flow({}))).toBe("active");
  });

  it("says durations in hours, minutes and seconds", () => {
    expect(formatSeconds(45)).toBe("45 s");
    expect(formatSeconds(200)).toBe("3 min 20 s");
    expect(formatSeconds(3900)).toBe("1 h 5 min");
    expect(formatSeconds(7200)).toBe("2 h");
  });

  const ran = (state: RunState) =>
    flow({
      summary: {
        counts: { [state]: 1 },
        last_run: { id: "r", state, queued_at: "2026-12-01T00:00:00Z", started_at: null, finished_at: null },
        next_run_at: null,
        schedules_active: 0,
        schedules_paused: 0,
        deployed: null,
      },
    });

  it("filters by how the last run went, or by the flow", () => {
    expect(matchesStatus(ran("running"), "open")).toBe(true);
    expect(matchesStatus(ran("lost"), "failed")).toBe(true);
    expect(matchesStatus(ran("succeeded"), "failed")).toBe(false);
    expect(matchesStatus(flow({}), "never")).toBe(true);
    expect(matchesStatus(ran("queued"), "never")).toBe(false);
    expect(matchesStatus(flow({ paused_at: "2026-11-30T00:00:00Z" }), "paused")).toBe(true);
    expect(matchesStatus(flow({ enabled: false }), "disabled")).toBe(true);
    expect(parseStatus("open")).toBe("open");
    expect(parseStatus("nope")).toBe("");
  });

  it("names engines by their brand, and others by their short name", () => {
    expect(engineLabel("engine-trino")).toBe("Trino");
    expect(engineLabel("trino")).toBe("Trino");
    expect(engineLabel("engine-spark")).toBe("Spark");
  });

  it("shows the engine's version, or the digest's start", () => {
    const deployed = (version: string | null, sha256: string | null) =>
      flow({
        summary: {
          counts: {},
          last_run: null,
          next_run_at: null,
          schedules_active: 0,
          schedules_paused: 0,
          deployed: { path: "/p", version, sha256, at: null },
        },
      });
    expect(versionText(deployed("v3", "a".repeat(64)))).toBe("v3");
    expect(versionText(deployed(null, "abcdef0123456789"))).toBe("abcdef012345");
    expect(versionText(flow({}))).toBeNull();
  });
});
