/**
 * Regression tests for GoogleSheetAdapter's deferred-write fallback chain.
 *
 * These tests run in Node with a stubbed `Sheets` global.  They are
 * deliberately NOT part of the runtime parity catalog: the failure they
 * exercise — `Values.batchUpdate` throwing at flush time — cannot be
 * reproduced deterministically against the real Sheets API.
 *
 * Background: `updateRowSparse` enqueues ranges anchored at columns other
 * than A (e.g. `C8:C8` for a single dirty cell in column C).  When the
 * deferred batch flush failed, `writeDeferredFallback` → `rawWriteA1` used
 * to throw `Cannot map range "C8:C8" to raw coordinates` because it only
 * accepted `A{r}:...` ranges and hardcoded the write column to 1 — the
 * fallback crashed instead of completing the write via SpreadsheetApp.
 */

import { GoogleSheetAdapter } from "../src/storage/GoogleSheetAdapter";
import { flushPendingWrites } from "../src/storage/SheetsRpc";

interface CapturedWrite {
  row: number;
  col: number;
  numRows: number;
  numCols: number;
  values: unknown[][];
}

/** Minimal fake of a GAS Sheet covering the surface the adapter touches. */
function makeFakeSheet(writes: CapturedWrite[]) {
  return {
    getParent: () => ({ getId: () => "ss-test" }),
    getName: () => "T",
    getRange: (row: number, col: number, numRows?: number, numCols?: number) => ({
      setNumberFormats: () => undefined,
      setNumberFormat: () => undefined,
      setValues: (values: unknown[][]) => {
        writes.push({
          row,
          col,
          numRows: numRows ?? 1,
          numCols: numCols ?? 1,
          values,
        });
      },
      setValue: (value: unknown) => {
        writes.push({ row, col, numRows: 1, numCols: 1, values: [[value]] });
      },
    }),
  };
}

/**
 * Install a `Sheets` global whose Values.batchUpdate always fails with a
 * grid-limits client error.  Client errors deliberately carry no write
 * cooldown (see markSheetsUnavailable), so every item's fallback fires and
 * later tests in this file can still enqueue writes.
 */
function installFailingSheetsGlobal(): void {
  (globalThis as Record<string, unknown>)["Sheets"] = {
    Spreadsheets: {
      batchUpdate: jest.fn(),
      get: jest.fn(() => ({ sheets: [] })),
      Values: {
        batchUpdate: jest.fn(() => {
          throw new Error("This action would exceed grid limits of the sheet");
        }),
        batchGet: jest.fn(),
        get: jest.fn(),
      },
    },
  };
}

describe("GoogleSheetAdapter deferred-write fallback", () => {
  let writes: CapturedWrite[];
  let adapter: GoogleSheetAdapter;

  beforeEach(() => {
    writes = [];
    installFailingSheetsGlobal();
    adapter = new GoogleSheetAdapter(makeFakeSheet(writes) as never, { title: "T" });
  });

  afterAll(() => {
    delete (globalThis as Record<string, unknown>)["Sheets"];
  });

  it("writes a sparse single-cell range (C8:C8) at its true coordinates after a failed flush", () => {
    // Data row index 6 → sheet row 8; column index 2 → column C.
    adapter.updateRowSparse(6, [[2, "x"]]);
    expect(writes).toEqual([]); // deferred — nothing written yet

    flushPendingWrites();

    expect(writes).toEqual([{ row: 8, col: 3, numRows: 1, numCols: 1, values: [["x"]] }]);
  });

  it("writes an A-anchored row range at column 1 after a failed flush", () => {
    adapter.updateRow(3, ["a", "b"]);

    flushPendingWrites();

    expect(writes).toEqual([{ row: 5, col: 1, numRows: 1, numCols: 2, values: [["a", "b"]] }]);
  });

  it("writes a multi-letter column range (AA8:AA8) at column 27 after a failed flush", () => {
    adapter.updateRowSparse(6, [[26, "y"]]);

    flushPendingWrites();

    expect(writes).toEqual([{ row: 8, col: 27, numRows: 1, numCols: 1, values: [["y"]] }]);
  });

  it("writes an adjacent sparse span (C8:D8) in one setValues call after a failed flush", () => {
    adapter.updateRowSparse(6, [
      [2, "a"],
      [3, "b"],
    ]);

    flushPendingWrites();

    expect(writes).toEqual([{ row: 8, col: 3, numRows: 1, numCols: 2, values: [["a", "b"]] }]);
  });
});
