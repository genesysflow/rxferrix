import { readStored, writeStored } from "./stored.js";

/** Light / dark / system theme, stored per browser. Applied as `data-theme` on <html> (see app.css). */
export type Theme = "light" | "dark" | "system";

const KEY = "rxferrix.dashboard.theme";

function load(): Theme {
  const t = readStored(KEY);
  return t === "light" || t === "dark" ? t : "system";
}

class ThemeState {
  current = $state<Theme>(load());

  apply() {
    const t = this.current;
    if (t === "system") document.documentElement.removeAttribute("data-theme");
    else document.documentElement.setAttribute("data-theme", t);
  }

  cycle() {
    this.current = this.current === "system" ? "dark" : this.current === "dark" ? "light" : "system";
    writeStored(KEY, this.current);
    this.apply();
  }
}

export const theme = new ThemeState();
