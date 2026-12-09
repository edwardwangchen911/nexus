import { canonicalSecBucketQuery, engineFetch } from "../../../../../lib/engine/client";
import { NexusBffError } from "../../../../../lib/engine/errors";
import { withNexusBff } from "../../../../../lib/engine/with-nexus-bff";
import { routeUuid } from "../../../../../lib/research/bff";

const PATH = /^\/api\/v1\/research-runs\/([^/]+)\/sec-check$/;

export const GET = withNexusBff(async (request, actor) => {
  const runId = routeUuid(request, PATH, "The research run is invalid.");
  const query = canonicalSecBucketQuery(new URL(request.url).search.slice(1));
  if (query === null) {
    throw new NexusBffError(400, "VALIDATION_ERROR", "The SEC bucket is invalid.");
  }
  return engineFetch({
    template: "/internal/v1/research-runs/{run_id}/sec-check",
    path: `/internal/v1/research-runs/${runId}/sec-check`,
    query,
  }, { method: "GET", actor });
});
