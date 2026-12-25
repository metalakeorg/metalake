import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, within } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { CatalogPage } from "./Catalog";
import { Keep } from "./kept";
import { QueryPage } from "./Query";
import { problem } from "./test/problem";
import { SAMPLE } from "./views";

/** A lake of two branches and a tag, `main` and the tag with a table of their own, in the schema `shop` of the catalog `workspace` (I7). */
const LAKE: Record<string, unknown> = {
  "/api/v1/refs": [
    { name: "main", kind: "branch", parent: null, fork_seq: null, created_seq: 1, protected: true },
    { name: "v1", kind: "tag", parent: "main", fork_seq: 3, created_seq: 5, protected: false },
    { name: "dev", kind: "branch", parent: "main", fork_seq: 3, created_seq: 6, protected: false },
  ],
  "/api/v1/refs/dev/tables": [],
  "/api/v1/refs/main/tables": [{ namespace: ["workspace", "shop"], name: "customers" }],
  "/api/v1/refs/v1/tables": [{ namespace: ["workspace", "shop"], name: "customers_then" }],
  "/api/v1/refs/main": {
    name: "main",
    kind: "branch",
    parent: null,
    fork_seq: null,
    created_seq: 1,
    protected: true,
    warehouse: "file:///lake/data",
    size: { tables: 1, rows: 3, bytes: 2048 },
    schemas: [{ namespace: ["workspace", "shop"], size: { tables: 1, rows: 3, bytes: 2048 } }],
  },
  // A schema's levels travel joined by U+001F, escaped in the path.
  "/api/v1/refs/main/schemas/workspace%1Fshop": {
    namespace: ["workspace", "shop"],
    properties: { owner_team: "sales" },
    size: { tables: 1, rows: 3, bytes: 2048 },
    tables: [{ name: "customers", rows: 3, bytes: 2048, changed_at: "2026-11-14T10:00:00Z" }],
  },
  "/api/v1/refs/main/tables/workspace%1Fshop/customers": {
    namespace: ["workspace", "shop"],
    name: "customers",
    id: "0e0c4a",
    location: "file:///lake/data/shop/customers",
    columns: [
      { id: 1, parent: null, name: "id", type: "long", required: true, doc: "the key", default: null },
      { id: 2, parent: null, name: "name", type: "string", required: false, doc: null, default: null },
    ],
    rows: 3,
    bytes: 2048,
    files: 0,
    inline_files: 2,
    deleted_rows: 1,
    partition: null,
    sort_order: null,
    cluster_key: [],
    properties: {},
    iceberg: null,
  },
  "/api/v1/refs/main/tables/workspace%1Fshop/customers/snapshots": [
    { id: 77, parent: 76, operation: "append", committed_at: "2026-11-14T10:00:00Z" },
  ],
  "/api/v1/refs/main/commits": [
    { seq: 4, committed_at: "2026-11-14T10:00:00Z", author: "ana", operation: "append", message: "first orders" },
  ],
};

/** What each `POST /api/v1/sql` asked: a table's sample. */
let asked: { sql: string; branch: string }[] = [];

/** The refs deleted, which `/api/v1/refs` no longer lists. */
let gone: string[] = [];

beforeEach(() => {
  asked = [];
  gone = [];
  vi.stubGlobal("fetch", async (request: Request) => {
    const path = new URL(request.url).pathname;
    if (path === "/api/v1/sql") asked.push(await request.clone().json());
    const refs = (LAKE["/api/v1/refs"] as { name: string }[]).filter((r) => !gone.includes(r.name));
    const body = path === "/api/v1/refs" ? refs : LAKE[path];
    return new Response(JSON.stringify(body ?? problem("UI_ROUTE_NOT_FOUND", "failed", "no such path")), {
      status: body ? 200 : 404,
      headers: { "content-type": "application/json" },
    });
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
});

/** The page, and the way to leave it for another and come back, as the sidebar does. */
function page() {
  const queries = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const showing = (shown: ReactNode) => (
    <QueryClientProvider client={queries}>
      <Keep>{shown}</Keep>
    </QueryClientProvider>
  );
  const { rerender } = render(showing(<CatalogPage />));
  return {
    queries,
    open: (other: ReactNode) => rerender(showing(other)),
    leave: () => rerender(showing(null)),
    back: () => rerender(showing(<CatalogPage />)),
  };
}

describe("CatalogPage", () => {
  it("shows the tree of the branch picked, and of a tag of it picked", async () => {
    page();
    const assets = within(screen.getByRole("complementary", { name: "Assets" }));
    expect(await assets.findByRole("list", { name: "workspace.shop" })).toHaveTextContent("customers");
    await assets.findByRole("option", { name: "v1" });
    fireEvent.change(await assets.findByRole("combobox", { name: "Tag" }), { target: { value: "v1" } });
    expect(await assets.findByText("customers_then")).toBeInTheDocument();
  });

  it("shows the ref's catalog at first: what it holds, its schemas, and its commits", async () => {
    page();
    const view = await screen.findByRole("region", { name: "Branch main" });
    const overview = within(view);
    expect(overview.getByText("file:///lake/data")).toBeInTheDocument();
    expect(overview.getAllByText("2.0 KB").length).toBeGreaterThan(0);
    expect(within(overview.getByRole("table", { name: "Schemas" })).getByText("workspace.shop")).toBeInTheDocument();

    fireEvent.click(overview.getByRole("tab", { name: "History" }));
    const history = within(await overview.findByRole("table", { name: "Commits" }));
    expect(history.getByText("first orders")).toBeInTheDocument();
    expect(history.getByText("append")).toBeInTheDocument();
  });

  it("shows a schema picked in the tree: its tables, and its properties", async () => {
    page();
    const assets = within(screen.getByRole("complementary", { name: "Assets" }));
    await assets.findByRole("list", { name: "workspace.shop" });
    fireEvent.click(assets.getByRole("button", { name: "shop" }));
    const view = within(await screen.findByRole("region", { name: "Schema workspace.shop" }));
    expect(within(await view.findByRole("table", { name: "Tables" })).getByText("customers")).toBeInTheDocument();
    fireEvent.click(view.getByRole("tab", { name: "Details" }));
    expect(within(view.getByRole("table", { name: "Properties" })).getByText("sales")).toBeInTheDocument();
  });

  it("shows a table picked in the tree: its columns, what it holds, and its snapshots", async () => {
    page();
    const assets = within(screen.getByRole("complementary", { name: "Assets" }));
    await assets.findByRole("list", { name: "workspace.shop" });
    fireEvent.click(assets.getByRole("button", { name: "customers" }));
    const view = within(await screen.findByRole("region", { name: "Table workspace.shop.customers" }));
    expect(view.getByText("main.workspace.shop")).toBeInTheDocument();
    // Its sample names its catalog, its schema and itself, and runs on the ref: no name says a ref (I7).
    const sample = { sql: `select * from "workspace"."shop"."customers" limit ${SAMPLE}`, branch: "main" };
    await vi.waitFor(() => expect(asked).toContainEqual(expect.objectContaining(sample)));
    expect(view.getByRole("heading", { level: 1 })).toHaveTextContent("customerstable");
    const columns = within(await view.findByRole("table", { name: "Columns" }));
    expect(columns.getByText("the key")).toBeInTheDocument();
    expect(columns.getByText("long")).toBeInTheDocument();
    fireEvent.click(view.getByRole("tab", { name: "Details" }));
    expect(view.getByText("file:///lake/data/shop/customers")).toBeInTheDocument();
    expect(view.getByText("not written on commit")).toBeInTheDocument();
    fireEvent.click(view.getByRole("tab", { name: "History" }));
    expect(within(await view.findByRole("table", { name: "Snapshots" })).getByText("77")).toBeInTheDocument();
  });

  it("shows a ref's catalog again when the ref is picked again", async () => {
    page();
    const assets = within(screen.getByRole("complementary", { name: "Assets" }));
    await assets.findByRole("list", { name: "workspace.shop" });
    fireEvent.click(assets.getByRole("button", { name: "shop" }));
    await screen.findByRole("region", { name: "Schema workspace.shop" });
    fireEvent.change(await assets.findByRole("combobox", { name: "Tag" }), { target: { value: "v1" } });
    await assets.findByText("customers_then");
    fireEvent.change(assets.getByRole("combobox", { name: "Tag" }), { target: { value: "" } });
    expect(await screen.findByRole("region", { name: "Branch main" })).toBeInTheDocument();
  });

  it("keeps the ref picked while another page is open, apart from Query's", async () => {
    const { open, back } = page();
    await screen.findByRole("option", { name: "v1" });
    fireEvent.change(screen.getByRole("combobox", { name: "Tag" }), { target: { value: "v1" } });
    open(<QueryPage />);
    await screen.findByRole("option", { name: "v1" });
    expect(screen.getByRole("combobox", { name: "Tag" })).toHaveValue("");
    fireEvent.change(screen.getByRole("combobox", { name: "Branch" }), { target: { value: "dev" } });
    back();
    expect(screen.getByRole("combobox", { name: "Branch" })).toHaveValue("main");
    expect(screen.getByRole("combobox", { name: "Tag" })).toHaveValue("v1");
    expect(await screen.findByText("customers_then")).toBeInTheDocument();
    open(<QueryPage />);
    expect(screen.getByRole("combobox", { name: "Branch" })).toHaveValue("dev");
  });

  it("goes back to main when the branch was deleted while another page was open", async () => {
    const { leave, back } = page();
    await screen.findByRole("option", { name: "dev" });
    fireEvent.change(screen.getByRole("combobox", { name: "Branch" }), { target: { value: "dev" } });
    leave();
    gone = ["dev"];
    back();
    expect(screen.getByRole("combobox", { name: "Branch" })).toHaveValue("dev");
    expect(await screen.findByRole("region", { name: "Branch main" })).toBeInTheDocument();
    expect(screen.getByRole("combobox", { name: "Branch" })).toHaveValue("main");
  });
});
