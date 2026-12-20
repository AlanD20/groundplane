import { Link } from "react-router-dom";
import { StatusBadge } from "@/components/common/status-badge";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import type { Route } from "@/lib/types";

export function HostIngressLink() {
  return (
    <Link
      to="/platform/host"
      className="font-medium text-primary underline-offset-4 hover:underline"
    >
      Platform Host public ingress
    </Link>
  );
}

export function RouteExposureField({
  id,
  value,
  onChange,
  disabled,
}: {
  id: string;
  value: Route["exposure"];
  onChange: (value: Route["exposure"]) => void;
  disabled?: boolean;
}) {
  return (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor={id}>Exposure</Label>
      <Select
        id={id}
        value={value}
        disabled={disabled}
        onValueChange={(next) => {
          if (next === "public" || next === "internal") onChange(next);
        }}
        options={[
          { value: "internal", label: "Internal · private network" },
          { value: "public", label: "Public · eligible for publication" },
        ]}
      />
      {value === "public" && (
        <p className="text-xs text-muted-foreground">
          For direct HTTPS, publish the Route separately in <HostIngressLink />.
        </p>
      )}
    </div>
  );
}

const routeStatuses: Record<Route["status"], string> = {
  served: "Served",
  pending: "Pending",
  degraded: "Degraded",
  unserved: "Unserved",
};

export function RouteServingStatus({ status }: { status: Route["status"] }) {
  return (
    <StatusBadge
      status={
        status === "served"
          ? "healthy"
          : status === "unserved"
            ? "absent"
            : status
      }
      label={routeStatuses[status]}
    />
  );
}
