import "@fontsource-variable/ibm-plex-sans";
import "@fontsource/ibm-plex-mono/latin-400.css";
import "./site.css";
import { createRoot, hydrateRoot } from "react-dom/client";
import { Site } from "./site";

const root = document.getElementById("root")!;
const data = document.getElementById("document-page")?.textContent;
const app = <Site documentPage={data ? JSON.parse(data) : undefined} />;
if (root.hasChildNodes()) hydrateRoot(root, app);
else createRoot(root).render(app);
