const KEY = "metalake-theme";

export type Theme = "light" | "dark";

export function applyTheme(): Theme {
  let picked: string | null = null;
  try {
    picked = localStorage.getItem(KEY);
  } catch {}
  const chosen: Theme =
    picked === "light" || picked === "dark"
      ? picked
      : globalThis.matchMedia?.("(prefers-color-scheme: dark)").matches
        ? "dark"
        : "light";
  document.documentElement.setAttribute("data-theme", chosen);
  return chosen;
}

export function theme(): Theme {
  return document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
}

export function toggleTheme(): Theme {
  const next: Theme = theme() === "dark" ? "light" : "dark";
  document.documentElement.setAttribute("data-theme", next);
  try {
    localStorage.setItem(KEY, next);
  } catch {}
  return next;
}
