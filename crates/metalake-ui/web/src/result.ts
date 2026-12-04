// Arrow IPC via Flechette (ADR 0007 §4.1): int64 as BigInt, timestamps as Date

import { tableFromIPC } from "@uwdata/flechette";

export interface Result {
  columns: string[];
  rows: unknown[][];
  truncated: boolean;
}

// by position: duplicate names stay distinct
export function decode(bytes: ArrayBuffer, truncated: boolean): Result {
  const table = tableFromIPC(new Uint8Array(bytes), { useBigInt: true, useDate: true });
  const columns = table.schema.fields.map((field) => field.name);
  const children = columns.map((_, index) => table.getChildAt(index));
  const rows: unknown[][] = [];
  for (let row = 0; row < table.numRows; row++) {
    rows.push(children.map((column) => column.at(row)));
  }
  return { columns, rows, truncated };
}

export function show(value: unknown): string {
  if (value === null || value === undefined) return "NULL";
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Uint8Array) return `0x${[...value].map((b) => b.toString(16).padStart(2, "0")).join("")}`;
  if (typeof value === "object") {
    return JSON.stringify(value, (_, inner) => (typeof inner === "bigint" ? inner.toString() : inner));
  }
  return String(value);
}

// int64 as a number only while exact
function plain(value: unknown): unknown {
  if (value === undefined) return null;
  if (typeof value === "bigint") {
    return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)
      ? Number(value)
      : value.toString();
  }
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return show(value);
  return value;
}

export function toJson(result: Result): string {
  const names = new Set(result.columns);
  const used = new Set<string>();
  const keys = result.columns.map((name) => {
    let key = name;
    for (let n = 2; used.has(key) || (key !== name && names.has(key)); n++) key = `${name}_${n}`;
    used.add(key);
    return key;
  });
  const objects = result.rows.map((row) => Object.fromEntries(keys.map((key, at) => [key, row[at]])));
  return JSON.stringify(objects, (_, value) => plain(value), 2);
}
