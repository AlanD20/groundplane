import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { Button } from "@/components/ui/button";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import { ArrowLeft, KeyRound } from "lucide-react";
import { Link } from "react-router-dom";
import { ScopedConfiguration } from "./scoped-configuration";

export default function ProjectSecretsPage() {
  const params = useRequiredParams("tenant", "project");
  const store = useStore();
  const tenant = store.getTenant(params.tenant);
  const project = store.getProject(params.tenant, params.project);
  if (!tenant || !project || project.tenantId !== tenant.id) {
    return (
      <ResourceLookupState
        icon={<KeyRound />}
        resource="Project"
        loading={store.tenantsLoading || store.projectsLoading}
        error={store.tenantError ?? store.projectError}
        description={`${params.tenant}/${params.project} does not exist.`}
        action={
          <Link to={`/t/${params.tenant}`}>
            <Button variant="outline">
              <ArrowLeft className="size-4" /> Back to tenant
            </Button>
          </Link>
        }
      />
    );
  }

  return <ScopedConfiguration key={project.id} project={project} />;
}
