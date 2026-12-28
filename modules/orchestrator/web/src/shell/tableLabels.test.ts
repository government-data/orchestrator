import { describe, expect, it } from "vitest";
import { rowLabels } from "./tableLabels";

describe("table labels", () => {
  it("names each cell after its column", () => {
    expect(rowLabels(["Tarea", "Estado", ""], [1, 1, 1])).toEqual(["Tarea", "Estado", ""]);
  });

  it("gives a spanning cell no label and follows the columns after it", () => {
    expect(rowLabels(["A", "B", "C"], [2, 1])).toEqual(["", "C"]);
    expect(rowLabels(["A", "B", "C"], [3])).toEqual([""]);
  });

  it("gives cells past the header no label", () => {
    expect(rowLabels(["A"], [1, 1])).toEqual(["A", ""]);
  });
});
