import { describe, expect, it } from "vitest";
import type { Flow } from "../api";
import { flowStatus, formatSeconds, searchFlows } from "./flows";

const flow = (over: Partial<Flow>): Flow => ({
  id: "f",
  folder_id: "d1",
  name: "Daily",
  description: "",
  engine: "e",
  line: "-",
  kind: "k",
  cluster: null,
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
});
