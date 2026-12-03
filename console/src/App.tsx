import { lazy, Suspense } from "react";
import { Link, Navigate, Route, Routes, useLocation } from "react-router-dom";
import { EmptyState } from "@/components/common/empty-state";
import { buttonVariants } from "@/components/ui/button";
import { AppFrame } from "@/components/shell/app-frame";
import { operatorChatHash } from "@/features/operator-chat/operator-chat-action";
import { LinkedTask } from "@/features/task/task-access";

const PlatformOverview = lazy(() => import("@/routes/platform/overview/page"));
const BackingServices = lazy(
  () => import("@/routes/platform/backing-services/page"),
);
const BackingService = lazy(
  () => import("@/routes/platform/backing-services/[id]/page"),
);
const PlatformActivity = lazy(() => import("@/routes/platform/activity/page"));
const PlatformSecrets = lazy(() => import("@/routes/platform/secrets/page"));
const PlatformHost = lazy(() => import("@/routes/platform/host/page"));
const PlatformHostMonitoring = lazy(
  () => import("@/routes/platform/host/monitoring/page"),
);
const PlatformImages = lazy(
  () => import("@/features/image-delivery/images-page"),
);
const PlatformComponents = lazy(
  () => import("@/routes/platform/components/page"),
);
const PlatformComponent = lazy(
  () => import("@/routes/platform/components/[component]/page"),
);
const PlatformController = lazy(
  () => import("@/routes/platform/host/controller/page"),
);
const PlatformEtcd = lazy(
  () => import("@/features/platform-etcd/platform-etcd-page"),
);
const PlatformAgents = lazy(() => import("@/routes/platform/agents/page"));
const PlatformAgent = lazy(() => import("@/routes/platform/agents/[id]/page"));
const PlatformSettings = lazy(() => import("@/routes/platform/settings/page"));
const TenantOverview = lazy(() => import("@/routes/t/[tenant]/page"));
const TenantRunners = lazy(() => import("@/routes/t/[tenant]/runners/page"));
const TenantActivity = lazy(() => import("@/routes/t/[tenant]/activity/page"));
const TenantSettings = lazy(() => import("@/routes/t/[tenant]/settings/page"));
const ProjectOverview = lazy(
  () => import("@/routes/t/[tenant]/[project]/page"),
);
const ProjectSecrets = lazy(
  () => import("@/routes/t/[tenant]/[project]/secrets/page"),
);
const ProjectSettings = lazy(
  () => import("@/routes/t/[tenant]/[project]/settings/page"),
);
const Environment = lazy(
  () => import("@/routes/t/[tenant]/[project]/[env]/page"),
);
const ReleaseDetail = lazy(
  () => import("@/routes/t/[tenant]/[project]/[env]/releases/[id]/page"),
);
const ReleaseGroup = lazy(
  () => import("@/routes/t/[tenant]/[project]/[env]/release-groups/[id]/page"),
);

export default function App() {
  const { pathname, search, hash } = useLocation();
  const overview =
    hash === operatorChatHash
      ? { pathname: "/platform/overview", search, hash }
      : "/platform/overview";
  return (
    <AppFrame>
      <Suspense
        fallback={
          <div role="status" className="p-6 text-sm text-muted-foreground">
            Loading view…
          </div>
        }
      >
        <Routes key={pathname}>
          <Route path="/" element={<Navigate to={overview} replace />} />
          <Route
            path="/platform"
            element={<Navigate to={overview} replace />}
          />
          <Route path="/platform/overview" element={<PlatformOverview />} />
          <Route
            path="/platform/backing-services"
            element={<BackingServices />}
          />
          <Route
            path="/platform/backing-services/:id"
            element={<BackingService />}
          />
          <Route path="/platform/activity" element={<PlatformActivity />} />
          <Route path="/platform/secrets" element={<PlatformSecrets />} />
          <Route path="/platform/host" element={<PlatformHost />} />
          <Route
            path="/platform/host/monitoring"
            element={<PlatformHostMonitoring />}
          />
          <Route path="/platform/host/images" element={<PlatformImages />} />
          <Route path="/platform/components" element={<PlatformComponents />} />
          <Route
            path="/platform/components/:component"
            element={<PlatformComponent />}
          />
          <Route
            path="/platform/host/controller"
            element={<PlatformController />}
          />
          <Route path="/platform/host/etcd" element={<PlatformEtcd />} />
          <Route path="/platform/agents" element={<PlatformAgents />} />
          <Route path="/platform/agents/:id" element={<PlatformAgent />} />
          <Route path="/platform/settings" element={<PlatformSettings />} />
          <Route path="/t/:tenant" element={<TenantOverview />} />
          <Route path="/t/:tenant/runners" element={<TenantRunners />} />
          <Route path="/t/:tenant/activity" element={<TenantActivity />} />
          <Route path="/t/:tenant/settings" element={<TenantSettings />} />
          <Route path="/t/:tenant/:project" element={<ProjectOverview />} />
          <Route
            path="/t/:tenant/:project/secrets"
            element={<ProjectSecrets />}
          />
          <Route
            path="/t/:tenant/:project/settings"
            element={<ProjectSettings />}
          />
          <Route path="/t/:tenant/:project/:env" element={<Environment />} />
          <Route
            path="/t/:tenant/:project/:env/releases/:id"
            element={<ReleaseDetail />}
          />
          <Route
            path="/t/:tenant/:project/:env/release-groups/:id"
            element={<ReleaseGroup />}
          />
          <Route
            path="*"
            element={
              <EmptyState
                title="Page not found"
                description="This Console link may be outdated."
                action={
                  <Link
                    to="/platform/overview"
                    className={buttonVariants({ variant: "outline" })}
                  >
                    Platform overview
                  </Link>
                }
              />
            }
          />
        </Routes>
      </Suspense>
      <LinkedTask />
    </AppFrame>
  );
}
