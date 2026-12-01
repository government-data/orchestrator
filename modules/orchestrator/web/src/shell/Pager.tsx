import { Show } from "solid-js";
import { t } from "../i18n";
import type { PageSlice } from "../runs/runs";

/** A table's pager: «51–100 of 140», previous and next. */
export const Pager = (props: { slice: PageSlice; onPage: (page: number) => void }) => (
  <Show when={props.slice.pages > 1}>
    <nav class="pager" aria-label={t("pager.label")}>
      <span class="muted">
        {t("pager.range", { from: props.slice.from, to: props.slice.to, total: props.slice.total })}
      </span>
      <button
        type="button"
        class="btn btn--sm"
        disabled={props.slice.page <= 1}
        onClick={() => props.onPage(props.slice.page - 1)}
      >
        {t("pager.previous")}
      </button>
      <span>{t("pager.page", { page: props.slice.page, pages: props.slice.pages })}</span>
      <button
        type="button"
        class="btn btn--sm"
        disabled={props.slice.page >= props.slice.pages}
        onClick={() => props.onPage(props.slice.page + 1)}
      >
        {t("pager.next")}
      </button>
    </nav>
  </Show>
);
