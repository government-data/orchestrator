import { render } from "solid-js/web";
import { App } from "./App";
import { lang } from "./i18n";
import "./shell/theme.css";
import "./shell/app.css";

// The theme the person chose in the core (the same origin keeps it).
try {
  const theme = localStorage.getItem("starlight-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
} catch {
  // The system's.
}
document.documentElement.lang = lang();

render(() => <App />, document.getElementById("root")!);
