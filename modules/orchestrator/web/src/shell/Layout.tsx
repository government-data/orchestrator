import { A } from "@solidjs/router";
import { For, type ParentComponent } from "solid-js";
import { LANGS, lang, setLang, t } from "../i18n";

/** The screens' menu (the routes in App.tsx). */
const NAV = [
  { path: "/flows", key: "nav.flows" },
  { path: "/runs", key: "nav.runs" },
  { path: "/import", key: "nav.import" },
];

export const Layout: ParentComponent = (props) => (
  <div class="admin">
    <aside class="sidebar">
      <A class="sidebar__brand" href="/flows">
        <img src="/orchestrator/icon.svg" alt="" width="28" height="28" />
        {t("app.name")}
      </A>
      <nav class="sidebar__nav" aria-label={t("nav.label")}>
        <For each={NAV}>
          {(item) => (
            <A class="nav-link" activeClass="nav-link--active" href={item.path}>
              {t(item.key)}
            </A>
          )}
        </For>
      </nav>
      <a class="sidebar__back" href="/">
        {t("nav.back")}
      </a>
    </aside>
    <div class="admin__main">
      <header class="topbar">
        <span class="topbar__spacer" />
        <div class="lang-switch" role="group" aria-label={t("app.language")}>
          <For each={LANGS}>
            {(l) => (
              <button
                type="button"
                class="lang-switch__option"
                classList={{ "lang-switch__option--on": lang() === l }}
                aria-pressed={lang() === l}
                onClick={() => setLang(l)}
              >
                {l.toUpperCase()}
              </button>
            )}
          </For>
        </div>
      </header>
      <main class="content">{props.children}</main>
    </div>
  </div>
);
