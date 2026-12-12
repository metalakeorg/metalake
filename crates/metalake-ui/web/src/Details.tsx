import type { Fault } from "./client";

/**
 * A fault's details, folded under its message: what a script or whoever supports the lake asks for, as the API gives
 * it. Its parameters are in the message already; here each stands alone, with what the message leaves out.
 */
export function Details({ fault }: { fault: Fault }) {
  const rows: [string, string][] = [
    ["sqlstate", fault.sqlstate],
    ["retry", fault.retry],
    ["instance", fault.instance],
    ...Object.entries(fault.params ?? {}),
  ].filter((r): r is [string, string] => typeof r[1] === "string" && r[1] !== "");
  return (
    <details className="mt-1 font-mono text-red-700 text-xs dark:text-red-400">
      <summary className="cursor-pointer select-none">details</summary>
      <dl className="mt-1 grid grid-cols-[max-content_1fr] gap-x-3 gap-y-0.5 pl-4">
        {rows.map(([name, value]) => (
          <div key={name} className="contents">
            <dt className="opacity-70">{name}</dt>
            <dd className="whitespace-pre-wrap break-all">{value}</dd>
          </div>
        ))}
      </dl>
    </details>
  );
}
