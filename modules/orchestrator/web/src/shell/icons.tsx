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
  stop: () => <rect x="6" y="6" width="12" height="12" rx="1.5" fill="currentColor" stroke="none" />,
  pause: () => <path d="M9 6v12M15 6v12" />,
  resume: () => <path d="M8 5v14l11-7z" />,
  log: () => (
    <>
      <path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z" />
      <path d="M14 3v5h5M9 13h6M9 17h6M9 9h2" />
    </>
  ),
  details: () => (
    <>
      <circle cx="12" cy="12" r="9" />
      <path d="M12 11v6M12 7.5v.5" />
    </>
  ),
  refresh: () => <path d="M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7" />,
  copy: () => <path d="M9 9h11v11H9zM5 15H4V4h11v1" />,
  check: () => <path d="M5 12l5 5 9-10" />,
  chart: () => <path d="M3 20h18M6 20v-7M10 20V6M14 20v-9M18 20V9" />,
  clock: () => (
    <>
      <circle cx="12" cy="12" r="9" />
      <path d="M12 7v5l3 2" />
    </>
  ),
  branch: () => (
    <>
      <circle cx="6" cy="5" r="2" />
      <circle cx="6" cy="19" r="2" />
      <circle cx="18" cy="7" r="2" />
      <path d="M6 7v10M18 9c0 5-6 4-11.2 8.5" />
    </>
  ),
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
