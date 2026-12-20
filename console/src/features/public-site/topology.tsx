import { useState, type CSSProperties } from "react";
import {
  Box,
  Code2,
  Globe,
  Monitor,
  Network,
  Server,
  Terminal,
} from "lucide-react";
import { BrandMark } from "@/components/common/brand-mark";

const topologyNodes = [
  {
    id: "console",
    title: "Console",
    icon: Monitor,
    x: 105,
    y: 35,
    description:
      "Inspect your environments, configure services and track Tasks in your browser.",
  },
  {
    id: "cli",
    title: "CLI",
    icon: Terminal,
    x: 300,
    y: 35,
    description:
      "Operate the same Controller from your shell. Use slugs for everyday targeting.",
  },
  {
    id: "api",
    title: "API",
    icon: Code2,
    x: 495,
    y: 35,
    description:
      "Automate operations through the same Controller using its HTTP API.",
  },
  {
    id: "controller",
    title: "Controller",
    icon: BrandMark,
    x: 187,
    y: 129,
    width: 25,
    height: 53,
    subtitle: "Decisions",
    description:
      "Owns desired state and decisions. Sends planned operations to the local Agent.",
  },
  {
    id: "agent",
    title: "Local Agent",
    icon: Server,
    x: 413,
    y: 129,
    width: 25,
    height: 53,
    subtitle: "Execution",
    description:
      "Carries out planned workload operations and reports what it observes on the host.",
  },
  {
    id: "ingress",
    title: "HTTP route",
    icon: Network,
    x: 91,
    y: 247,
    width: 21,
    description:
      "Matches incoming application traffic and sends it to the configured target service.",
  },
  {
    id: "web",
    title: "Web app",
    icon: Box,
    x: 266,
    y: 247,
    description:
      "A serving workload in the storefront environment. Its HTTP route directs requests here.",
  },
  {
    id: "backend",
    title: "API service",
    icon: Box,
    x: 372,
    y: 247,
    description:
      "An application workload managed by Groundplane. Give it a route if it needs HTTP ingress.",
  },
  {
    id: "worker",
    title: "Worker",
    icon: Box,
    x: 494,
    y: 247,
    description: "A background workload that can run without an HTTP route.",
  },
  {
    id: "visitor",
    title: "App visitor",
    icon: Globe,
    x: 91,
    y: 313,
    width: 21,
    height: 31,
    description:
      "Sends traffic to the application route. Operator access uses a separate interface.",
  },
] as const;
const controlPaths = [
  "M105 35V61Q105 67 111 67H181Q187 67 187 73V129",
  "M300 35V61Q300 67 294 67H187",
  "M495 35V60Q495 67 488 67H300",
  "M187 129H413",
  "M413 129V188Q413 194 407 194H272Q266 194 266 200V247",
  "M413 194H378Q372 194 372 200V247",
  "M413 194H488Q494 194 494 200V247",
];
const controlSignals = [
  controlPaths[0],
  "M495 35V60Q495 67 488 67H193Q187 67 187 73V129",
  controlPaths[3],
  controlPaths[4],
  "M413 129V194H488Q494 194 494 200V247",
];
const trafficPath = "M91 313V247H266";
type TopologyNode = (typeof topologyNodes)[number];
type Flow = "control" | "traffic";

export function Topology() {
  const [flow, setFlow] = useState<Flow>("control");
  const [node, setNode] = useState<TopologyNode>(topologyNodes[3]);

  function chooseFlow(next: Flow) {
    setFlow(next);
    setNode(next === "control" ? topologyNodes[3] : topologyNodes[5]);
  }

  function chooseNode(next: TopologyNode) {
    if (next.id !== "web") {
      setFlow(
        next.id === "ingress" || next.id === "visitor" ? "traffic" : "control",
      );
    }
    setNode(next);
  }

  return (
    <figure
      className="landing-diagram"
      aria-label="Interactive example of a single-host deployment"
    >
      <div className="landing-diagram-head">
        <span className="landing-diagram-title">
          <Network className="landing-icon" aria-hidden="true" />
          Example topology
        </span>
        <div
          className="landing-segmented"
          role="group"
          aria-label="Path through topology"
        >
          <button
            type="button"
            aria-pressed={flow === "control"}
            onClick={() => chooseFlow("control")}
          >
            Operator path
          </button>
          <button
            type="button"
            aria-pressed={flow === "traffic"}
            onClick={() => chooseFlow("traffic")}
          >
            Request path
          </button>
        </div>
      </div>
      <div className="landing-chart" data-flow={flow}>
        <div className="landing-host-boundary" aria-hidden="true">
          <span>Local Linux host</span>
        </div>
        <svg
          className="landing-paths"
          viewBox="0 0 600 340"
          preserveAspectRatio="none"
          aria-hidden="true"
        >
          <g className="landing-control">
            {controlPaths.map((path) => (
              <path key={path} d={path} />
            ))}
            {controlSignals.map((path, index) => (
              <path
                key={path}
                className="landing-signal"
                d={path}
                pathLength={100}
                style={{ animationDelay: index % 2 ? "-1.2s" : undefined }}
              />
            ))}
          </g>
          <g className="landing-traffic">
            <path d={trafficPath} />
            <path className="landing-signal" d={trafficPath} pathLength={100} />
          </g>
        </svg>
        {topologyNodes.map((item) => {
          const Icon = item.icon;
          const subtitle = "subtitle" in item ? item.subtitle : undefined;
          return (
            <button
              key={item.id}
              type="button"
              className="landing-node"
              aria-pressed={node.id === item.id}
              data-large={subtitle ? "" : undefined}
              style={
                {
                  "--node-x": `${(item.x / 600) * 100}%`,
                  "--node-y": `${(item.y / 340) * 100}%`,
                  "--node-width":
                    "width" in item ? `${item.width}%` : undefined,
                  "--node-height":
                    "height" in item ? `${item.height}px` : undefined,
                } as CSSProperties
              }
              onClick={() => chooseNode(item)}
            >
              <Icon className="landing-icon" aria-hidden="true" />
              <span>
                {item.title}
                {subtitle && <small>{subtitle}</small>}
              </span>
            </button>
          );
        })}
      </div>
      <figcaption className="landing-diagram-detail" aria-live="polite">
        <strong>{node.title}</strong>
        <p>{node.description}</p>
      </figcaption>
    </figure>
  );
}
