// SSE via fetch, not EventSource (needs the token header); reconnects, and the first event resyncs

import { type QueryClient, useQueryClient } from "@tanstack/react-query";
import { useEffect } from "react";
import { token, Unauthorized } from "./auth";
import type { Fault, Mark } from "./client";

export const CATALOG = ["catalog"] as const;

const AGAIN_MS = 2000;

export interface Sent {
  event: string;
  data: string;
}

export class Parser {
  private buffer = "";

  push(chunk: string): Sent[] {
    this.buffer += chunk.replace(/\r\n?/g, "\n");
    const sent: Sent[] = [];
    let end = this.buffer.indexOf("\n\n");
    while (end >= 0) {
      const block = this.buffer.slice(0, end);
      this.buffer = this.buffer.slice(end + 2);
      let event = "message";
      const data: string[] = [];
      for (const line of block.split("\n")) {
        // SSE comment: keep-alive
        if (line.startsWith("event:")) event = line.slice(6).trim();
        else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
      }
      if (data.length > 0) sent.push({ event, data: data.join("\n") });
      end = this.buffer.indexOf("\n\n");
    }
    return sent;
  }
}

export async function marks(
  onMark: (mark: Mark) => void,
  signal: AbortSignal,
  call: typeof fetch = fetch,
): Promise<void> {
  const headers = new Headers({ Accept: "text/event-stream" });
  const given = token();
  if (given) headers.set("Authorization", `Bearer ${given}`);
  const response = await call("/api/v1/events", { headers, signal });
  if (response.status === 401) throw new Unauthorized();
  if (!response.ok || !response.body) throw new Error(`the events answered ${response.status}`);
  const parser = new Parser();
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    for (const sent of parser.push(value)) {
      if (sent.event === "mark") onMark(JSON.parse(sent.data) as Mark);
      if (sent.event === "fault") throw new Error((JSON.parse(sent.data) as Fault).message);
    }
  }
}

export function same(a: Mark | null, b: Mark): boolean {
  return a !== null && a.seq === b.seq && a.recent === b.recent && a.deleted === b.deleted;
}

export async function follow(queries: QueryClient, signal: AbortSignal, call: typeof fetch = fetch): Promise<void> {
  let last: Mark | null = null;
  while (!signal.aborted) {
    try {
      await marks(
        (mark) => {
          if (last !== null && !same(last, mark)) void queries.invalidateQueries({ queryKey: CATALOG });
          last = mark;
        },
        signal,
        call,
      );
    } catch (error) {
      // a refused token stays refused: stop
      if (error instanceof Unauthorized || signal.aborted) return;
    }
    await new Promise((resolve) => setTimeout(resolve, AGAIN_MS));
  }
}

export function useLive(enabled: boolean): void {
  const queries = useQueryClient();
  useEffect(() => {
    if (!enabled) return;
    const stop = new AbortController();
    void follow(queries, stop.signal);
    return () => stop.abort();
  }, [enabled, queries]);
}
