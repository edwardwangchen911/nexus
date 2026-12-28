import { engineFetch } from "../../../../lib/engine/client";
import { withNexusBff } from "../../../../lib/engine/with-nexus-bff";
import { rejectQuery } from "../../../../lib/paper/bff";

export const GET = withNexusBff(async (request, actor) => {
  rejectQuery(request, "The workbench review query is invalid.");
  const started = performance.now();
  const response = await engineFetch("/internal/v1/workbench/review", {
    method: "GET", actor, signal: request.signal, cache: "no-store",
  });
  response.headers.append("Server-Timing", `bff;dur=${(performance.now() - started).toFixed(1)}`);
  return response;
}, { noStore: true });
