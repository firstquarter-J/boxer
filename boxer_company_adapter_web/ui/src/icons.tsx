import type { ReactNode } from "react";

const shapes: Record<string, ReactNode> = {
  fleet: <><rect x="3" y="3" width="7" height="7" rx="1.4"/><rect x="14" y="3" width="7" height="7" rx="1.4"/><rect x="3" y="14" width="7" height="7" rx="1.4"/><rect x="14" y="14" width="7" height="7" rx="1.4"/></>,
  map: <><circle cx="12" cy="12" r="9"/><ellipse cx="12" cy="12" rx="4" ry="9"/><path d="M3 12h18"/></>,
  pin: <><path d="M19 10c0 5-7 10-7 10s-7-5-7-10a7 7 0 1 1 14 0Z"/><circle cx="12" cy="10" r="2.2"/></>,
  minus: <path d="M5 12h14"/>,
  chat: <path d="M4 5.5A2.5 2.5 0 0 1 6.5 3h11A2.5 2.5 0 0 1 20 5.5v9a2.5 2.5 0 0 1-2.5 2.5H10l-6 4z"/>,
  flow: <><rect x="9" y="3" width="6" height="5" rx="1"/><rect x="2.5" y="16" width="6" height="5" rx="1"/><rect x="15.5" y="16" width="6" height="5" rx="1"/><path d="M12 8v4m-6.5 4v-4h13v4"/></>,
  search: <><circle cx="10.8" cy="10.8" r="5.8"/><path d="m15.4 15.4 4 4"/></>,
  refresh: <><path d="M20 10a8 8 0 1 0-2.4 7.9M20 4v6h-6"/></>,
  chevron: <path d="m9 6 6 6-6 6"/>,
  back: <path d="m12 5-7 7 7 7M5 12h14"/>,
  close: <path d="m6 6 12 12M18 6 6 18"/>,
  plus: <path d="M5 12h14M12 5v14"/>,
  send: <path d="M12 19V5m-6 6 6-6 6 6"/>,
  video: <><rect x="3" y="6" width="12" height="12" rx="2"/><path d="m15 10 6-3v10l-6-3"/></>,
  activity: <path d="M3 12h5l2.2-7 3.6 14 2.2-7h5"/>,
  clock: <><circle cx="12" cy="12" r="8.5"/><path d="M12 7v5l3 2"/></>,
  alert: <><path d="m12 4 8.5 15h-17zM12 9v3.5"/><path d="M12 16h.01"/></>,
  check: <path d="m5 12 4 4 10-10"/>,
  logout: <><path d="M10 4H5v16h5m0-8h10m-4-4 4 4-4 4"/></>,
  cube: <path d="m12 2 8 4.5v9L12 20l-8-4.5v-9L12 2zm0 9v9m-8-13.5L12 11l8-4.5M8 4.25l8 4.5"/>,
  file: <><path d="M6 3h8l4 4v14H6zM14 3v5h4M9 12h6m-6 4h6"/></>,
  hospital: <><path d="M4 21V6h16v15M2 21h20m-10-7v-5m-2.5 2.5h5M9 21v-4h6v4"/></>,
};

export function Icon({ name, size = 18 }: {name: string; size?: number}) {
  return <svg aria-hidden="true" width={size} height={size}
    viewBox="0 0 24 24" fill="none" stroke="currentColor"
    strokeWidth="1.65" strokeLinecap="round" strokeLinejoin="round">
    {shapes[name]}
  </svg>;
}
