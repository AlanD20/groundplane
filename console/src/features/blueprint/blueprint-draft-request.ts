import {
  createBlueprintApplyRequest,
  createBlueprintTextApplyRequest,
  inspectBlueprintBundleFiles,
  validateBlueprintSelection,
} from "@/lib/blueprint-bundle";
import type { BlueprintDraft } from "./blueprint-bundle-configuration";
import type { BlueprintDocumentResponse } from "./api";
import { mergeServiceBlueprint } from "./service-document";

export async function draftApplyRequest(
  saved: BlueprintDocumentResponse,
  draft: BlueprintDraft,
  serviceName?: string,
) {
  if (serviceName) {
    const document = mergeServiceBlueprint(
      saved.document,
      draft.document,
      serviceName,
    );
    return createBlueprintTextApplyRequest(document);
  }
  const files = await inspectBlueprintBundleFiles([
    {
      path: draft.rootPath,
      content: new File([draft.document], draft.rootPath, {
        type: "application/yaml",
      }),
    },
    ...(draft.companions ?? []),
  ]);
  const { rootPath, composeSources, interpolation } = draft;
  const errors = validateBlueprintSelection(
    files,
    rootPath,
    composeSources,
    interpolation,
  );
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return createBlueprintApplyRequest(
    files,
    rootPath,
    composeSources,
    interpolation,
  );
}
