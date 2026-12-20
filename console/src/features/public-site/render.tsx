import { renderToString } from "react-dom/server";
import { Site, type DocumentPage } from "./site";

export const render = (documentPage?: DocumentPage) =>
  renderToString(<Site documentPage={documentPage} />);
