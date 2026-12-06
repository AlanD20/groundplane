// Connectors use a reusable secret reference, an Environment Entry identity,
// or a direct value stored encrypted by the Controller.
export type ConnectorCredentialInput =
  | { kind: "ref"; name: string }
  | { kind: "entry"; id: string }
  | { kind: "value"; value: string };

export type ConnectorCredential =
  | { kind: "ref"; name: string }
  | { kind: "entry"; id: string }
  | { kind: "direct" };

export type Connector = {
  id: string;
  name: string;
  kind: "s3-compatible";
  scope: "environment";
  scopeRef: string;
  endpoint: string;
  bucket: string;
  prefix: string;
  region: string;
  pathStyle: boolean;
  credentials: {
    accessKey: ConnectorCredential;
    secretKey: ConnectorCredential;
  };
};

export type ConnectorCreateInput = Omit<Connector, "id" | "credentials"> & {
  credentials: {
    accessKey: ConnectorCredentialInput;
    secretKey: ConnectorCredentialInput;
  };
};

export type ConnectorEditInput = Partial<
  Pick<
    Connector,
    "name" | "endpoint" | "bucket" | "prefix" | "region" | "pathStyle"
  >
> & {
  credentials?: {
    accessKey?: ConnectorCredentialInput;
    secretKey?: ConnectorCredentialInput;
  };
};
