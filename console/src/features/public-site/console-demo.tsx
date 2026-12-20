import { useEffect, useRef, useState } from "react";
import {
  Activity,
  Boxes,
  ChevronLeft,
  ChevronRight,
  Database,
  Layers,
  MousePointer2,
  Network,
  PanelTop,
  Rocket,
  Search,
} from "lucide-react";
import { BrandMark } from "@/components/common/brand-mark";
import "./console-demo.css";

type DemoDeployment = {
  task: string;
  title: string;
  services: string[];
  serving: number;
  status: "Succeeded" | "Failed";
  strategy: string;
  requested: string;
  image: string;
};

const deployments: DemoDeployment[] = [
  {
    task: "task_…R3Y6",
    title: "Deploy 3 Services",
    services: ["api", "web", "worker"],
    serving: 3,
    status: "Succeeded",
    strategy: "rolling",
    requested: "14:32",
    image: "v2.8.0",
  },
  {
    task: "task_…QF42",
    title: "Deploy api",
    services: ["api"],
    serving: 0,
    status: "Failed",
    strategy: "blue-green",
    requested: "13:51",
    image: "v2.8.0-rc.2",
  },
  {
    task: "task_…NZ84",
    title: "Rollback web",
    services: ["web"],
    serving: 0,
    status: "Succeeded",
    strategy: "recreate",
    requested: "12:04",
    image: "v2.7.4",
  },
  {
    task: "task_…M1KP",
    title: "Deploy 2 Services",
    services: ["api", "worker"],
    serving: 0,
    status: "Succeeded",
    strategy: "rolling",
    requested: "10:18",
    image: "v2.7.3",
  },
];

const services = ["api", "web", "worker"];

const workspace = [
  { label: "Overview", Icon: PanelTop },
  { label: "Services", Icon: Boxes },
  { label: "Deployments", Icon: Rocket },
  { label: "Routes", Icon: Network },
  { label: "Backups", Icon: Database },
  { label: "Monitoring", Icon: Activity },
];

function DeploymentBadge({ status }: { status: string }) {
  return (
    <span className="site-demo-badge" data-status={status}>
      {status}
    </span>
  );
}

export function ConsoleDemo() {
  const [query, setQuery] = useState("");
  const [serviceFilter, setServiceFilter] = useState("");
  const [statusFilter, setStatusFilter] = useState("");
  const [selected, setSelected] = useState<DemoDeployment | null>(null);
  const backButton = useRef<HTMLButtonElement>(null);
  const returnToButton = useRef<HTMLButtonElement>(null);

  const terms = query.trim().toLowerCase().split(/\s+/);
  const filtered = deployments.filter((deployment) => {
    const searchable = [
      deployment.title,
      deployment.task,
      deployment.image,
      ...deployment.services,
    ]
      .join(" ")
      .toLowerCase();
    return (
      terms.every((term) => searchable.includes(term)) &&
      (!serviceFilter || deployment.services.includes(serviceFilter)) &&
      (!statusFilter || deployment.status === statusFilter)
    );
  });

  useEffect(() => {
    const destination = selected ? backButton.current : returnToButton.current;
    destination?.focus({ preventScroll: true });
  }, [selected]);

  const failed = selected?.status === "Failed";
  const releaseStatus = failed
    ? "Failed"
    : selected?.serving
      ? "Serving"
      : "Superseded";
  const steps = failed
    ? [
        "Prepare replacement",
        "Health check failed",
        "Keep the previous release serving",
      ]
    : [
        "Prepare Service releases",
        "Verify replacement health",
        "Activate releases",
      ];

  return (
    <figure
      className="site-console-demo"
      aria-label="Interactive Groundplane Console demo"
    >
      <div className="site-demo-window">
        <div className="site-demo-titlebar">
          <div className="site-demo-window-dots" aria-hidden="true">
            <span />
            <span />
            <span />
          </div>
          <span className="site-demo-window-title">
            <BrandMark className="site-demo-mark" />
            Groundplane Console
          </span>
          <span className="site-demo-label">Sample data</span>
        </div>
        <div className="site-demo-shell">
          <aside className="site-demo-rail" aria-label="Demo workspace">
            <div className="site-demo-environment">
              <span className="site-demo-environment-icon">
                <Layers aria-hidden="true" />
              </span>
              <span>
                Storefront
                <small>production</small>
              </span>
            </div>
            <p className="site-demo-rail-label">Environment</p>
            {workspace.map(({ label, Icon }) => (
              <span
                key={label}
                className="site-demo-rail-item"
                aria-current={label === "Deployments" ? "page" : undefined}
              >
                <Icon aria-hidden="true" />
                {label}
              </span>
            ))}
          </aside>
          <div className="site-demo-screen">
            <div className="site-demo-crumbs">
              Projects <ChevronRight aria-hidden="true" />
              Storefront <ChevronRight aria-hidden="true" />
              production <span className="site-demo-agent">Agent online</span>
            </div>
            <div hidden={selected !== null}>
              <div className="site-demo-screen-heading">
                <h3>Deployments</h3>
                <span>Release history</span>
              </div>
              <div className="site-demo-tools">
                <label className="site-demo-search">
                  <Search aria-hidden="true" />
                  <input
                    type="search"
                    aria-label="Search deployments"
                    placeholder="Search deployments"
                    autoComplete="off"
                    value={query}
                    onChange={(event) => setQuery(event.target.value)}
                  />
                </label>
                <select
                  aria-label="Filter by Service"
                  value={serviceFilter}
                  onChange={(event) => setServiceFilter(event.target.value)}
                >
                  <option value="">All Services</option>
                  {services.map((service) => (
                    <option key={service}>{service}</option>
                  ))}
                </select>
                <select
                  aria-label="Filter by status"
                  value={statusFilter}
                  onChange={(event) => setStatusFilter(event.target.value)}
                >
                  <option value="">All statuses</option>
                  <option>Succeeded</option>
                  <option>Failed</option>
                </select>
              </div>
              {filtered.length > 0 ? (
                <table
                  className="site-demo-table"
                  aria-label="Deployment history"
                >
                  <thead>
                    <tr>
                      <th scope="col">Deployment</th>
                      <th scope="col">Services</th>
                      <th scope="col">Status</th>
                      <th scope="col" className="site-demo-strategy">
                        Strategy
                      </th>
                      <th scope="col" className="site-demo-requested">
                        Requested
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {filtered.map((deployment) => (
                      <tr key={deployment.task}>
                        <td>
                          <button
                            type="button"
                            className="site-demo-run-link"
                            onClick={(event) => {
                              returnToButton.current = event.currentTarget;
                              setSelected(deployment);
                            }}
                          >
                            {deployment.title}
                            <ChevronRight aria-hidden="true" />
                          </button>
                          <small>{deployment.task}</small>
                        </td>
                        <td>
                          <span title={deployment.services.join(", ")}>
                            {deployment.services.slice(0, 2).join(", ")}
                            {deployment.services.length > 2
                              ? ` +${deployment.services.length - 2}`
                              : ""}
                          </span>
                          <small>{deployment.serving} serving</small>
                        </td>
                        <td>
                          <DeploymentBadge status={deployment.status} />
                        </td>
                        <td className="site-demo-strategy">
                          {deployment.strategy}
                        </td>
                        <td className="site-demo-requested">
                          {deployment.requested}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              ) : (
                <p className="site-demo-empty">
                  No matching deployments. Try another search or filter.
                </p>
              )}
              <div className="site-demo-table-note">
                <span role="status">
                  {filtered.length}{" "}
                  {filtered.length === 1 ? "deployment" : "deployments"}
                </span>
                <span>Newest first</span>
              </div>
            </div>
            {selected && (
              <div>
                <button
                  type="button"
                  className="site-demo-back"
                  ref={backButton}
                  onClick={() => setSelected(null)}
                >
                  <ChevronLeft aria-hidden="true" />
                  Back to deployments
                </button>
                <div className="site-demo-run-heading">
                  <h3>{selected.title}</h3>
                  <DeploymentBadge status={selected.status} />
                </div>
                <p className="site-demo-run-meta">
                  {selected.task} · {selected.strategy} · {selected.requested}
                </p>
                <ul
                  className="site-demo-run-services"
                  aria-label="Service releases"
                >
                  {selected.services.map((service) => (
                    <li key={service} className="site-demo-run-service">
                      <span>
                        <strong>{service}</strong>
                        <small>
                          storefront/{service}:{selected.image}
                        </small>
                      </span>
                      <DeploymentBadge status={releaseStatus} />
                    </li>
                  ))}
                </ul>
                <p className="site-demo-run-summary">Task progress</p>
                <ol className="site-demo-run-steps">
                  {steps.map((step) => (
                    <li key={step}>{step}</li>
                  ))}
                </ol>
              </div>
            )}
          </div>
        </div>
      </div>
      <figcaption className="site-demo-caption">
        <MousePointer2 aria-hidden="true" />
        Select a deployment to see its Services and Task progress.
      </figcaption>
    </figure>
  );
}
