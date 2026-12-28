import { useQuery } from "@tanstack/react-query";
import { ArrowRight } from "lucide-react";
import { type ReactNode, useState } from "react";
import { type Column, Failure, said, tableDetails } from "./client";
import { Details } from "./Details";
import { CatalogIcon, RefIcon, SchemaIcon, TableIcon, TypeIcon } from "./icons";
import { CATALOG } from "./live";

export type Asset =
  | { kind: "ref" }
  | { kind: "schema"; namespace: string[] }
  | { kind: "table"; namespace: string[]; name: string };

export function same(a: Asset | undefined, b: Asset): boolean {
  if (!a || a.kind !== b.kind) return false;
  if (a.kind === "ref") return true;
  const levels = (x: Asset) => (x.kind === "ref" ? "" : x.namespace.join("\u001f"));
  if (levels(a) !== levels(b)) return false;
  return a.kind !== "table" || (b.kind === "table" && a.name === b.name);
}

export interface Table {
  namespace: string[];
  name: string;
}

export function byNamespace(
  tables: readonly Table[],
  schemas: readonly string[][] = [],
): [string, string[], string[]][] {
  const grouped = new Map<string, { levels: string[]; names: string[] }>();
  for (const levels of schemas) grouped.set(levels.join("\u001f"), { levels, names: [] });
  for (const table of tables) {
    const key = table.namespace.join("\u001f");
    const group = grouped.get(key) ?? { levels: table.namespace, names: [] };
    group.names.push(table.name);
    grouped.set(key, group);
  }
  return [...grouped.values()]
    .map(({ levels, names }): [string, string[], string[]] => [
      levels.join("."),
      names.sort((a, b) => a.localeCompare(b)),
      levels,
    ])
    .sort(([a, , x], [b, , y]) => a.localeCompare(b) || x.length - y.length);
}

export function byCatalog(
  tables: readonly Table[],
  schemas: readonly string[][] = [],
): [string, [string, string[], string[]][]][] {
  const catalogs = new Map<string, [string, string[], string[]][]>();
  for (const [, names, levels] of byNamespace(tables, schemas)) {
    const [catalog = "", ...schema] = levels;
    const inside = catalogs.get(catalog) ?? [];
    if (schema.length > 0) inside.push([schema.join("."), names, levels]);
    catalogs.set(catalog, inside);
  }
  return [...catalogs.entries()].sort(([a], [b]) => a.localeCompare(b));
}

export function Assets({
  branches,
  tags = [],
  branch,
  tag = null,
  onBranch,
  onTag,
  tables,
  schemas,
  failure,
  children,
  onPick,
  picked,
  columns = false,
  onInsert,
}: {
  onInsert?: ((text: string) => void) | undefined;
  columns?: boolean;
  onPick?: ((asset: Asset) => void) | undefined;
  picked?: Asset | undefined;
  branches: readonly string[];
  tags?: readonly string[];
  children?: ReactNode;
  branch: string;
  tag?: string | null;
  onBranch: (branch: string) => void;
  onTag?: (tag: string | null) => void;
  tables: readonly Table[] | undefined;
  schemas?: readonly string[][] | undefined;
  failure?: Error | null;
}) {
  const tagged = tag !== null;
  return (
    <aside aria-label="Assets" className="flex w-60 shrink-0 flex-col border-zinc-200 border-r dark:border-zinc-800">
      <div className="border-zinc-200 border-b p-2 dark:border-zinc-800">
        <label className="flex items-center gap-2 text-xs text-zinc-500 dark:text-zinc-400">
          <span className="w-12">Branch</span>
          <select
            value={branch}
            onChange={(event) => onBranch(event.target.value)}
            className="min-w-0 flex-1 rounded border border-zinc-300 bg-transparent px-1.5 py-1 font-mono text-sm text-zinc-900 disabled:opacity-50 dark:border-zinc-700 dark:text-zinc-100"
          >
            {branches.map((name) => (
              <option key={name} value={name} className="bg-white dark:bg-zinc-900">
                {name}
              </option>
            ))}
          </select>
        </label>
        <label className="mt-2 flex items-center gap-2 text-xs text-zinc-500 dark:text-zinc-400">
          <span className="w-12">Tag</span>
          <select
            value={tag ?? ""}
            disabled={tags.length === 0}
            onChange={(event) => onTag?.(event.target.value || null)}
            className="min-w-0 flex-1 rounded border border-zinc-300 bg-transparent px-1.5 py-1 font-mono text-sm text-zinc-900 disabled:opacity-50 dark:border-zinc-700 dark:text-zinc-100"
          >
            <option value="" className="bg-white dark:bg-zinc-900">
              {tags.length === 0 ? "no tags" : "—"}
            </option>
            {tags.map((name) => (
              <option key={name} value={name} className="bg-white dark:bg-zinc-900">
                {name}
              </option>
            ))}
          </select>
        </label>
        {children}
      </div>
      <div className="min-h-0 flex-1 overflow-auto p-2 text-sm">
        <Tables
          branch={tag ?? branch}
          tagged={tagged}
          tables={tables}
          schemas={schemas}
          failure={failure ?? null}
          onPick={onPick}
          picked={picked}
          columns={columns}
          onInsert={onInsert}
        />
      </div>
    </aside>
  );
}

function Node({
  icon,
  note,
  name,
  children,
  onName,
  current,
}: {
  icon: ReactNode;
  note?: string | undefined;
  name: string;
  children: ReactNode;
  onName?: (() => void) | undefined;
  current?: boolean | undefined;
}) {
  return (
    <details open className="group">
      <summary className="flex cursor-pointer list-none items-center gap-1 rounded px-1 py-0.5 hover:bg-zinc-100 dark:hover:bg-zinc-800">
        <span aria-hidden className="w-3 text-zinc-400 text-xs transition-transform group-open:rotate-90">
          ▸
        </span>
        {icon}
        {onName ? (
          <button
            type="button"
            aria-current={current ? "true" : undefined}
            onClick={(event) => {
              event.preventDefault();
              onName();
            }}
            className="truncate rounded px-0.5 font-mono hover:underline aria-[current]:bg-zinc-200 dark:aria-[current]:bg-zinc-800"
          >
            {name}
          </button>
        ) : (
          <span className="truncate font-mono">{name}</span>
        )}
        {note && (
          <span className="ml-auto text-[10px] text-amber-700 uppercase tracking-wide dark:text-amber-400">{note}</span>
        )}
      </summary>
      <div className="ml-2 border-zinc-200 border-l pl-2 dark:border-zinc-800">{children}</div>
    </details>
  );
}

function Tables({
  branch,
  tagged,
  tables,
  schemas,
  failure,
  onPick,
  picked,
  columns,
  onInsert,
}: {
  columns: boolean;
  onInsert?: ((text: string) => void) | undefined;
  branch: string;
  tagged: boolean;
  tables: readonly Table[] | undefined;
  schemas?: readonly string[][] | undefined;
  failure: Error | null;
  onPick?: ((asset: Asset) => void) | undefined;
  picked?: Asset | undefined;
}) {
  if (failure) {
    return (
      <div role="alert" className="px-1 text-red-700 text-xs dark:text-red-400">
        <p>metalake: {said(failure)}</p>
        {failure instanceof Failure && <Details fault={failure.fault} />}
      </div>
    );
  }
  if (tables === undefined) {
    return <p className="px-1 text-xs text-zinc-500">Reading the catalog…</p>;
  }
  const catalogs = byCatalog(tables, schemas);
  return (
    <Node
      icon={<RefIcon />}
      note={tagged ? "read only" : undefined}
      name={branch}
      onName={onPick && (() => onPick({ kind: "ref" }))}
      current={same(picked, { kind: "ref" })}
    >
      {catalogs.length === 0 && (
        <p className="px-1 py-0.5 text-xs text-zinc-500">No tables on this {tagged ? "tag" : "branch"}.</p>
      )}
      {catalogs.map(([catalog, groups]) => (
        <Node key={catalog} icon={<CatalogIcon />} name={catalog}>
          {groups.length === 0 && <p className="py-0.5 pl-4 text-xs text-zinc-400 dark:text-zinc-500">No schemas.</p>}
          {groups.map(([schema, names, levels]) => (
            <Node
              key={levels.join("\u001f")}
              icon={<SchemaIcon />}
              name={schema}
              onName={onPick && (() => onPick({ kind: "schema", namespace: levels }))}
              current={same(picked, { kind: "schema", namespace: levels })}
            >
              {names.length === 0 && <p className="py-0.5 pl-4 text-xs text-zinc-400 dark:text-zinc-500">No tables.</p>}
              <ul aria-label={levels.join(".")}>
                {names.map((name) => (
                  <TableNode
                    key={name}
                    on={branch}
                    levels={levels}
                    name={name}
                    columns={columns}
                    onInsert={onInsert}
                    onPick={onPick && (() => onPick({ kind: "table", namespace: levels, name }))}
                    current={same(picked, { kind: "table", namespace: levels, name })}
                  />
                ))}
              </ul>
            </Node>
          ))}
        </Node>
      ))}
    </Node>
  );
}

const ROW = "flex items-center gap-1 rounded px-1 py-0.5 font-mono hover:bg-zinc-100 dark:hover:bg-zinc-800";

function TableNode({
  on,
  levels,
  name,
  columns,
  onInsert,
  onPick,
  current,
}: {
  on: string;
  levels: string[];
  name: string;
  columns: boolean;
  onInsert?: ((text: string) => void) | undefined;
  onPick?: (() => void) | undefined;
  current: boolean;
}) {
  const [open, setOpen] = useState(false);
  const label = onPick ? (
    <button
      type="button"
      aria-current={current ? "true" : undefined}
      onClick={(event) => {
        event.preventDefault();
        onPick();
      }}
      className="min-w-0 flex-1 truncate text-left hover:underline aria-[current]:bg-zinc-200 dark:aria-[current]:bg-zinc-800"
    >
      {name}
    </button>
  ) : (
    <span className="min-w-0 flex-1 truncate">{name}</span>
  );
  const [catalog = "", ...schema] = levels;
  const put = onInsert && (
    <Put name={name} onPut={() => onInsert([catalog, schema.join("."), name].map(identifier).join("."))} />
  );
  if (!columns) {
    return (
      <li className={`${ROW} group/row pl-4`}>
        <TableIcon />
        {label}
        {put}
      </li>
    );
  }
  return (
    <li>
      <details open={open} onToggle={(event) => setOpen(event.currentTarget.open)} className="group/table">
        <summary aria-label={name} className={`${ROW} group/row cursor-pointer list-none`}>
          <span aria-hidden className="w-3 text-zinc-400 text-xs transition-transform group-open/table:rotate-90">
            ▸
          </span>
          <TableIcon />
          {label}
          {put}
        </summary>
        {open && <Columns on={on} levels={levels} name={name} onInsert={onInsert} />}
      </details>
    </li>
  );
}

function Columns({
  on,
  levels,
  name,
  onInsert,
}: {
  on: string;
  levels: string[];
  name: string;
  onInsert?: ((text: string) => void) | undefined;
}) {
  const details = useQuery({
    queryKey: [...CATALOG, "table", on, ...levels, name],
    queryFn: () => tableDetails(on, levels, name),
  });
  if (details.error) {
    return (
      <div className="py-0.5 pl-8 text-red-700 text-xs dark:text-red-400">
        <p>metalake: {said(details.error)}</p>
        {details.error instanceof Failure && <Details fault={details.error.fault} />}
      </div>
    );
  }
  if (!details.data) return <p className="py-0.5 pl-8 text-xs text-zinc-500">Reading the columns…</p>;
  const all = details.data.columns;
  const below = (parent: number | null) => all.filter((c) => (c.parent ?? null) === parent);
  const rows = (parent: number | null, path: string[]): ReactNode[] =>
    below(parent).flatMap((c) => [
      <ColumnRow key={c.id} column={c} path={path} onInsert={onInsert} />,
      ...rows(c.id, [...path, c.name]),
    ]);
  return <ul aria-label={`Columns of ${name}`}>{rows(null, [])}</ul>;
}

function ColumnRow({
  column,
  path,
  onInsert,
}: {
  column: Column;
  path: string[];
  onInsert?: ((text: string) => void) | undefined;
}) {
  const [top, ...fields] = [...path, column.name];
  const said = `${identifier(top ?? column.name)}${fields.map((f) => `['${f.replaceAll("'", "''")}']`).join("")}`;
  return (
    <li
      title={`${column.name}: ${column.type}${column.required ? ", required" : ""}`}
      style={{ paddingLeft: `${2 + path.length}rem` }}
      className="group/row flex items-center gap-1 rounded py-0.5 pr-1 font-mono text-xs hover:bg-zinc-100 dark:hover:bg-zinc-800"
    >
      <TypeIcon type={column.type} />
      <span className="min-w-0 flex-1 truncate">{column.name}</span>
      {onInsert && <Put name={column.name} onPut={() => onInsert(said)} />}
    </li>
  );
}

export function identifier(name: string): string {
  return /^[a-z_][a-z0-9_]*$/.test(name) ? name : `"${name.replaceAll('"', '""')}"`;
}

function Put({ name, onPut }: { name: string; onPut: () => void }) {
  return (
    <button
      type="button"
      aria-label={`Put ${name} in the editor`}
      title="Put in the editor"
      onClick={(event) => {
        event.preventDefault();
        event.stopPropagation();
        onPut();
      }}
      className="shrink-0 rounded p-0.5 text-zinc-400 opacity-0 hover:bg-zinc-200 hover:text-zinc-900 focus-visible:opacity-100 group-hover/row:opacity-100 dark:hover:bg-zinc-700 dark:hover:text-zinc-100"
    >
      <ArrowRight aria-hidden strokeWidth={1.75} className="size-3" />
    </button>
  );
}
