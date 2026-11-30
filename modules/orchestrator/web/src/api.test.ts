import { describe, expect, it } from "vitest";
import { query } from "./api";

describe("a query string", () => {
  it("carries only the values set", () => {
    expect(query({ folder: "f 1", state: "", limit: 50, offset: 0, from: undefined })).toBe(
      "?folder=f+1&limit=50&offset=0",
    );
    expect(query({ folder: undefined })).toBe("");
  });
});
