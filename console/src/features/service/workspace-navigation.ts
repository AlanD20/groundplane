import {
  Layers,
  Terminal,
  History,
  Braces,
  HardDrive,
  Plug,
  Container,
  Network,
  ArchiveRestore,
  Activity,
  GitBranch,
} from "lucide-react";

export const serviceDestinations = [
  { key: "overview", label: "Overview", icon: Layers },
  { key: "monitoring", label: "Monitoring", icon: Activity },
  { key: "logs", label: "Logs", icon: Terminal },
  { key: "releases", label: "Deployments", icon: History },
  { key: "git-delivery", label: "GitHub deployment", icon: GitBranch },
  { key: "entries", label: "Configuration", icon: Braces },
  { key: "storage", label: "Storage", icon: HardDrive },
  { key: "connections", label: "Backing connections", icon: Plug },
  { key: "configuration", label: "Runtime & image", icon: Container },
  { key: "network", label: "Networking", icon: Network },
] as const;

export type ServiceDestination =
  (typeof serviceDestinations)[number]["key"] | "blueprint";

export function serviceDestination(
  search: URLSearchParams,
): ServiceDestination {
  const requested = search.get("serviceTab");
  if (requested === "blueprint") return requested;
  return (
    serviceDestinations.find((item) => item.key === requested)?.key ??
    "overview"
  );
}

export const backingDestinations = [
  { key: "overview", label: "Overview", icon: Layers },
  { key: "monitoring", label: "Monitoring", icon: Activity },
  { key: "logs", label: "Logs", icon: Terminal },
  { key: "connections", label: "Backing connections", icon: Plug },
  { key: "backups", label: "Backups & restore", icon: ArchiveRestore },
  { key: "service", label: "Runtime & image", icon: Container },
  { key: "network", label: "Networking", icon: Network },
] as const;

export type BackingDestination =
  (typeof backingDestinations)[number]["key"] | "blueprint";

export function backingDestination(
  search: URLSearchParams,
): BackingDestination {
  const requested = search.get("tab");
  if (requested === "blueprint") return requested;
  return (
    backingDestinations.find((item) => item.key === requested)?.key ??
    "overview"
  );
}
