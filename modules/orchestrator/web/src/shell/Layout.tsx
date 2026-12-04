import { A } from "@solidjs/router";
import { For, type ParentComponent } from "solid-js";
import { LANGS, lang, setLang, t } from "../i18n";
import { Icon, type IconName } from "./icons";

/** The screens' menu (the routes in App.tsx); a flow's runs are in its
 * page, and every run is still at `/runs`. */
const NAV: { path: string; key: string; icon: IconName }[] = [
  { path: "/flows", key: "nav.flows", icon: "flows" },
  { path: "/import", key: "nav.import", icon: "upload" },
];

export const Layout: ParentComponent = (props) => (
  <div class="admin">
    <aside class="sidebar">
      <A class="sidebar__brand" href="/flows">
        <img class="sidebar__mark" src="/orchestrator/icon.svg" alt="" width="22" height="22" />
        <span>{t("app.name")}</span>
      </A>
      <nav class="sidebar__nav" aria-label={t("nav.label")}>
        <For each={NAV}>
          {(item) => (
            <A class="nav-link" activeClass="nav-link--active" href={item.path}>
              <span class="nav-link__icon">
                <Icon name={item.icon} size={18} stroke={1.5} />
              </span>
              <span>{t(item.key)}</span>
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
