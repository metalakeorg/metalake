// What a page keeps when another is opened, for as long as the UI is open in the tab: in memory, gone on a reload.

import { createContext, type ReactNode, useCallback, useContext, useState, useSyncExternalStore } from "react";

class Store {
  private readonly values = new Map<string, unknown>();
  private readonly listeners = new Set<() => void>();

  get<T>(key: string, initial: T): T {
    return this.values.has(key) ? (this.values.get(key) as T) : initial;
  }

  set(key: string, value: unknown): void {
    this.values.set(key, value);
    for (const listener of this.listeners) listener();
  }

  readonly subscribe = (listener: () => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };
}

const Kept = createContext<Store | null>(null);

/** Holds what the pages under it keep. */
export function Keep({ children }: { children: ReactNode }) {
  const [store] = useState(() => new Store());
  return <Kept value={store}>{children}</Kept>;
}

/**
 * `useState` whose value outlives the page, under `key`. Set after the page is left, as a run that ends then does, it
 * is there when the page opens again.
 */
export function useKept<T>(key: string, initial: T): [T, (value: T) => void] {
  const store = useContext(Kept);
  if (!store) throw new Error("useKept is used outside Keep");
  const value = useSyncExternalStore(store.subscribe, () => store.get(key, initial));
  const set = useCallback((next: T) => store.set(key, next), [store, key]);
  return [value, set];
}
