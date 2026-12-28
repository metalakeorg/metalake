export interface Page {
  path: "/" | "/notebook" | "/catalog";
  title: string;
}

export const PAGES: readonly Page[] = [
  { path: "/", title: "Query" },
  { path: "/notebook", title: "Notebook" },
  { path: "/catalog", title: "Catalog" },
];
