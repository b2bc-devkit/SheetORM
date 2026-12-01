import { GoogleSpreadsheetAdapter } from "../src/storage/GoogleSpreadsheetAdapter";
import type { SpreadsheetResolver } from "../src/SheetOrm";

const globalScope = globalThis as Record<string, unknown>;
const originalSpreadsheetApp = globalScope["SpreadsheetApp"];

function fakeSpreadsheet(id: string): GoogleAppsScript.Spreadsheet.Spreadsheet {
  return { getId: () => id } as unknown as GoogleAppsScript.Spreadsheet.Spreadsheet;
}

describe("GoogleSpreadsheetAdapter spreadsheet resolver", () => {
  let activeSpreadsheet: GoogleAppsScript.Spreadsheet.Spreadsheet;
  let activeCalls: number;

  beforeEach(() => {
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(null);
    activeSpreadsheet = fakeSpreadsheet("active");
    activeCalls = 0;
    globalScope["SpreadsheetApp"] = {
      getActiveSpreadsheet: () => {
        activeCalls++;
        return activeSpreadsheet;
      },
    };
  });

  afterEach(() => {
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(null);
  });

  afterAll(() => {
    if (originalSpreadsheetApp === undefined) {
      delete globalScope["SpreadsheetApp"];
    } else {
      globalScope["SpreadsheetApp"] = originalSpreadsheetApp;
    }
  });

  it("uses an explicit spreadsheet without consulting the resolver or active spreadsheet", () => {
    const explicitSpreadsheet = fakeSpreadsheet("explicit");
    const resolvedSpreadsheet = fakeSpreadsheet("resolved");
    let resolverCalls = 0;
    const resolver: SpreadsheetResolver = () => {
      resolverCalls++;
      return resolvedSpreadsheet;
    };
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(resolver);

    const adapter = new GoogleSpreadsheetAdapter(explicitSpreadsheet);

    expect(adapter.getSpreadsheetId()).toBe("explicit");
    expect(resolverCalls).toBe(0);
    expect(activeCalls).toBe(0);
  });

  it("prefers a registered resolver over the active spreadsheet", () => {
    const resolvedSpreadsheet = fakeSpreadsheet("resolved");
    let resolverCalls = 0;
    const resolver: SpreadsheetResolver = () => {
      resolverCalls++;
      return resolvedSpreadsheet;
    };
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(resolver);

    const adapter = new GoogleSpreadsheetAdapter();

    expect(adapter.getSpreadsheetId()).toBe("resolved");
    expect(resolverCalls).toBe(1);
    expect(activeCalls).toBe(0);
  });

  it("falls back to the active spreadsheet when the resolver returns null", () => {
    let resolverCalls = 0;
    const resolver: SpreadsheetResolver = () => {
      resolverCalls++;
      return null;
    };
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(resolver);

    const adapter = new GoogleSpreadsheetAdapter();

    expect(adapter.getSpreadsheetId()).toBe("active");
    expect(resolverCalls).toBe(1);
    expect(activeCalls).toBe(1);
  });

  it("falls back to the active spreadsheet when the resolver returns undefined", () => {
    let resolverCalls = 0;
    const resolver: SpreadsheetResolver = () => {
      resolverCalls++;
      return undefined;
    };
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(resolver);

    const adapter = new GoogleSpreadsheetAdapter();

    expect(adapter.getSpreadsheetId()).toBe("active");
    expect(resolverCalls).toBe(1);
    expect(activeCalls).toBe(1);
  });

  it("uses the active spreadsheet when the hook was never registered", () => {
    const adapter = new GoogleSpreadsheetAdapter();

    expect(adapter.getSpreadsheetId()).toBe("active");
    expect(activeCalls).toBe(1);
  });

  it("stops using the resolver after the hook is reset", () => {
    const resolvedSpreadsheet = fakeSpreadsheet("resolved");
    let resolverCalls = 0;
    const resolver: SpreadsheetResolver = () => {
      resolverCalls++;
      return resolvedSpreadsheet;
    };
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(resolver);
    GoogleSpreadsheetAdapter.setSpreadsheetResolver(null);

    const adapter = new GoogleSpreadsheetAdapter();

    expect(adapter.getSpreadsheetId()).toBe("active");
    expect(resolverCalls).toBe(0);
    expect(activeCalls).toBe(1);
  });
});
