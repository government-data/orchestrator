import type { RunState } from "../api";
import { t } from "../i18n";
import { stateBadge } from "./runs";

export const StateBadge = (props: { state: RunState }) => (
  <span class={`badge ${stateBadge(props.state)}`}>{t(`runs.states.${props.state}`)}</span>
);
