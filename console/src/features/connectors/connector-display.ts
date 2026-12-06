"use client";

import type { Connector, ConnectorCredential } from "@/lib/types";

export function normalizedPrefix(prefix: string) {
  const trimmed = prefix.trim().replace(/^\/+/, "");
  return trimmed === "" || trimmed.endsWith("/") ? trimmed : `${trimmed}/`;
}

export function credentialLabel(
  credential: ConnectorCredential,
  entryLabel?: string,
) {
  switch (credential.kind) {
    case "ref":
      return `Configuration reference · ${credential.name}`;
    case "entry":
      return `Environment Configuration · ${entryLabel ?? credential.id}`;
    case "direct":
      return "Direct value · encrypted";
  }
}

export function connectorDocument(
  connector: Connector,
  tenantSlug: string,
  projectSlug: string,
  environmentName: string,
) {
  const credential = (value: ConnectorCredential) => {
    switch (value.kind) {
      case "ref":
        return { secret_ref: value.name };
      case "entry":
        return { entry_id: value.id };
      case "direct":
        return { value: "<redacted>" };
    }
  };
  return {
    kind: "connector",
    schema: 1,
    metadata: {
      name: connector.name,
      tenant: tenantSlug,
      project: projectSlug,
      environment: environmentName,
    },
    connector: {
      kind: connector.kind,
      endpoint: connector.endpoint,
      bucket: connector.bucket,
      prefix: connector.prefix,
      region: connector.region,
      path_style: connector.pathStyle,
      credentials: {
        access_key: credential(connector.credentials.accessKey),
        secret_key: credential(connector.credentials.secretKey),
      },
    },
  };
}
