import { LandingPage } from "./page";
import { Article } from "./article";
import { Handbook, type Guide } from "./handbook";

export type DocumentPage = { page: Guide; pages: Guide[]; markdown?: string };

export function Site({ documentPage }: { documentPage?: DocumentPage }) {
  if (!documentPage) return <LandingPage />;
  const { page, pages, markdown } = documentPage;
  return (
    <Handbook page={page} pages={pages}>
      {markdown && <Article path={page.path} markdown={markdown} />}
    </Handbook>
  );
}
