import type { Component, JSX } from "solid-js";

/** Line icons (24×24, stroke), as the previous orchestrator web's. */
const PATHS = {
  /** The flows: a stem that opens in three ways. */
  flows: () => (
    <>
      <circle cx="12" cy="20.25" r="1.75" />
      <path d="M12 18.5V3M9.5 5.5 12 3l2.5 2.5" />
      <path d="M12 15c0-2.5-2-4-5-4H2.75M5.25 8.5 2.75 11l2.5 2.5" />
      <path d="M12 15c0-2.5 2-4 5-4h4.25M18.75 8.5l2.5 2.5-2.5 2.5" />
    </>
  ),
  list: () => <path d="M9 6h11M9 12h11M9 18h11M4.5 6h.01M4.5 12h.01M4.5 18h.01" />,
  upload: () => <path d="M12 16V4M7 9l5-5 5 5M4 16v4h16v-4" />,
  play: () => <path d="M7 5v14l11-7z" fill="currentColor" stroke="none" />,
  spinner: () => <path d="M12 3a9 9 0 1 0 9 9" />,
  back: () => <path d="M19 12H5M11 18l-6-6 6-6" />,
} satisfies Record<string, () => JSX.Element>;

export type IconName = keyof typeof PATHS;

export const Icon: Component<{ name: IconName; size?: number; stroke?: number }> = (props) => (
  <svg
    width={props.size ?? 16}
    height={props.size ?? 16}
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width={props.stroke ?? 2}
    stroke-linecap="round"
    stroke-linejoin="round"
    aria-hidden="true"
  >
    {PATHS[props.name]()}
  </svg>
);
