import { render } from "solid-js/web";
import { App } from "./App";
import { isLang, lang, setLang } from "./i18n";
import { watchTables } from "./shell/tableLabels";
import "./shell/theme.css";
import "./shell/app.css";
import "./shell/parts.css";
import "./runs/log.css";

// The theme the person chose in the core (the same origin keeps it).
function followTheme(theme: string | null) {
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
  else delete document.documentElement.dataset.theme;
}
try {
  followTheme(localStorage.getItem("starlight-theme"));
} catch {
  // The system's.
}

// Framed in the core's shell (/apps/<id>, the same domain): the shell's bar
// has the way back and the language, so this page's are not shown, and it
// follows the theme and language chosen there while it is open.
if (window.self !== window.top) document.documentElement.dataset.framed = "";
addEventListener("storage", (e) => {
  if (e.key === "starlight-theme") followTheme(e.newValue);
  if (e.key === "orq.lang" && isLang(e.newValue)) setLang(e.newValue);
});
document.documentElement.lang = lang();

render(() => <App />, document.getElementById("root")!);
// On a phone tables show as cards: each cell names its column.
watchTables();
