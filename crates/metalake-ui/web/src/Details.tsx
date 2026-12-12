import type { Fault } from "./client";

/**
 * A fault's details, folded under its message: what a script or whoever supports the lake asks for, as the API gives
 * it. What every fault has comes first; then `params`, its condition's own parameters, when it has any: they are in the
 * message already, here each stands alone, with what the message leaves out.
 */
export function Details({ fault }: { fault: Fault }) {
  const params = Object.entries(fault.params ?? {}).filter(given);
  return (
    <details className="mt-1 font-mono text-red-700 text-xs dark:text-red-400">
      <summary className="cursor-pointer select-none">details</summary>
      <dl className="mt-1 grid grid-cols-[max-content_1fr] gap-x-3 gap-y-0.5 pl-4">
        {(
          [
            ["sqlstate", fault.sqlstate],
            ["retry", fault.retry],
            ["instance", fault.instance],
          ] as [string, string][]
        )
          .filter(given)
          .map(([name, value]) => (
            <Row key={name} name={name} value={value} />
          ))}
        {params.length > 0 && (
          <div className="contents">
            <dt className="col-span-2 opacity-70">params</dt>
            <dd className="col-span-2 pl-4">
              <dl className="grid grid-cols-[max-content_1fr] gap-x-3 gap-y-0.5">
                {params.map(([name, value]) => (
                  <Row key={name} name={name} value={value} />
                ))}
              </dl>
            </dd>
          </div>
        )}
      </dl>
    </details>
  );
}

function given(entry: [string, unknown]): entry is [string, string] {
  return typeof entry[1] === "string" && entry[1] !== "";
}

function Row({ name, value }: { name: string; value: string }) {
  return (
    <div className="contents">
      <dt className="opacity-70">{name}</dt>
      <dd className="whitespace-pre-wrap break-all">{value}</dd>
    </div>
  );
}
