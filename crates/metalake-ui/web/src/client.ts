import createClient, { type Middleware } from "openapi-fetch";
import { token, Unauthorized } from "./auth";
import { decode, type Result } from "./result";
import type { components, paths } from "./schema";

export type Status = components["schemas"]["Status"];
export type Fault = components["schemas"]["Problem"];

export class Failure extends Error {
  readonly fault: Fault;

  constructor(fault: Fault) {
    super(fault.detail);
    this.name = "Failure";
    this.fault = fault;
  }
}

export function said(error: Error | Fault): string {
  if (error instanceof Failure) return said(error.fault);
  if (error instanceof Error) return error.message;
  return `[${error.condition}] ${error.detail}`;
}

const bearer: Middleware = {
  onRequest({ request }) {
    const given = token();
    if (given) request.headers.set("Authorization", `Bearer ${given}`);
    return request;
  },
  onResponse({ response }) {
    if (response.status === 401) throw new Unauthorized();
    return response;
  },
};

export function client(call: typeof fetch = (request) => fetch(request)) {
  const api = createClient<paths>({ baseUrl: globalThis.location?.origin ?? "", fetch: (request) => call(request) });
  api.use(bearer);
  return api;
}

export type Client = ReturnType<typeof client>;

export async function status(api: Client = client()): Promise<Status> {
  const { data, error } = await api.GET("/api/v1/status");
  if (error) throw new Failure(error);
  return data;
}

export type Ref = components["schemas"]["Ref"];
export type Table = components["schemas"]["Table"];
export type Mark = components["schemas"]["Mark"];

export async function refs(api: Client = client()): Promise<Ref[]> {
  const { data, error } = await api.GET("/api/v1/refs");
  if (error) throw new Failure(error);
  return data;
}

export async function tables(on: string, api: Client = client()): Promise<Table[]> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}/tables", { params: { path: { ref: on } } });
  if (error) throw new Failure(error);
  return data;
}

export type RefDetails = components["schemas"]["RefDetails"];
export type Commit = components["schemas"]["Commit"];
export type SchemaDetails = components["schemas"]["SchemaDetails"];
export type TableDetails = components["schemas"]["TableDetails"];
export type Snapshot = components["schemas"]["Snapshot"];
export type Column = components["schemas"]["Column"];

export function schemaPath(namespace: readonly string[]): string {
  return namespace.join("");
}

export async function refDetails(on: string, api: Client = client()): Promise<RefDetails> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}", { params: { path: { ref: on } } });
  if (error) throw new Failure(error);
  return data;
}

export async function commits(on: string, limit?: number, api: Client = client()): Promise<Commit[]> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}/commits", {
    params: { path: { ref: on }, query: limit === undefined ? {} : { limit } },
  });
  if (error) throw new Failure(error);
  return data;
}

export async function schemaDetails(
  on: string,
  namespace: readonly string[],
  api: Client = client(),
): Promise<SchemaDetails> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}/schemas/{schema}", {
    params: { path: { ref: on, schema: schemaPath(namespace) } },
  });
  if (error) throw new Failure(error);
  return data;
}

export async function tableDetails(
  on: string,
  namespace: readonly string[],
  table: string,
  api: Client = client(),
): Promise<TableDetails> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}/tables/{schema}/{table}", {
    params: { path: { ref: on, schema: schemaPath(namespace), table } },
  });
  if (error) throw new Failure(error);
  return data;
}

export async function snapshots(
  on: string,
  namespace: readonly string[],
  table: string,
  limit?: number,
  api: Client = client(),
): Promise<Snapshot[]> {
  const { data, error } = await api.GET("/api/v1/refs/{ref}/tables/{schema}/{table}/snapshots", {
    params: { path: { ref: on, schema: schemaPath(namespace), table }, query: limit === undefined ? {} : { limit } },
  });
  if (error) throw new Failure(error);
  return data;
}

export const LIMIT = 10_000;

export async function run(sql: string, branch: string, signal?: AbortSignal, api: Client = client()): Promise<Result> {
  const { data, error, response } = await api.POST("/api/v1/sql", {
    body: { sql, branch, limit: LIMIT },
    parseAs: "arrayBuffer",
    ...(signal ? { signal } : {}),
  });
  if (error) throw new Failure(error);
  return decode(data, response.headers.get("metalake-truncated") === "true");
}

export type StepResult = components["schemas"]["StepResult"];
export type StepState = components["schemas"]["StepState"];
export type Written = components["schemas"]["WrittenResult"];

export interface Step {
  index: number;
  sql: string;
  state: StepState;
  engine?: string;
  ms?: number;
  ref?: string;
  result?: Result;
  written?: Written;
  fault?: Fault;
}

export async function* runSteps(
  sql: string,
  branch: string,
  signal?: AbortSignal,
  api: Client = client(),
): AsyncGenerator<Step> {
  const { error, response } = await api.POST("/api/v1/sql/run", {
    body: { sql, branch, limit: LIMIT },
    parseAs: "stream",
    ...(signal ? { signal } : {}),
  });
  if (error) throw new Failure(error);
  if (!response.body) return;
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let held = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      held += value;
      let end = held.indexOf("\n");
      while (end >= 0) {
        const line = held.slice(0, end);
        held = held.slice(end + 1);
        if (line.trim()) yield step(JSON.parse(line) as StepResult);
        end = held.indexOf("\n");
      }
    }
    if (held.trim()) yield step(JSON.parse(held) as StepResult);
  } finally {
    reader.releaseLock();
  }
}

export function step(line: StepResult): Step {
  const read: Step = { index: line.index, sql: line.sql, state: line.state };
  if (line.ms != null) read.ms = line.ms;
  if (line.engine != null) read.engine = line.engine;
  if (line.ref != null) read.ref = line.ref;
  if (line.arrow != null) read.result = decode(fromBase64(line.arrow), line.truncated === true);
  if (line.written != null) read.written = line.written;
  if (line.fault != null) read.fault = line.fault;
  return read;
}

function fromBase64(text: string): ArrayBuffer {
  const binary = atob(text);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes.buffer;
}

export type NotebookState = components["schemas"]["Notebook"];

export async function notebook(api: Client = client()): Promise<NotebookState> {
  const { data, error } = await api.GET("/api/v1/notebook");
  if (error) throw new Failure(error);
  return data;
}

export async function startNotebook(api: Client = client()): Promise<NotebookState> {
  const { data, error } = await api.POST("/api/v1/notebook/start");
  if (error) throw new Failure(error);
  return data;
}
