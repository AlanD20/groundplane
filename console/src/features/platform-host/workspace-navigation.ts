import { Activity, List, Network, Package, Settings, Tag } from "lucide-react";

export const coreDNSDestinations = [
  { key: "overview", label: "Overview", icon: Network },
  { key: "records", label: "DNS records", icon: List },
  { key: "configuration", label: "Resolver settings", icon: Settings },
];
export const imageDestinations = [
  { key: "overview", label: "Overview", icon: Package },
  { key: "usage", label: "Containers", icon: List },
  { key: "tags", label: "Tags & digests", icon: Tag },
  { key: "history", label: "Fetch history", icon: Activity },
];
