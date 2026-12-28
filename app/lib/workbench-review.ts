import { validate as validateUuid, version as uuidVersion } from "uuid";
import type { components } from "./generated/schema";

type ReviewEnvelope = components["schemas"]["WorkbenchReviewEnvelope"];
export type ActivityReview = ReviewEnvelope["data"];
type Scope = ActivityReview["scopes"][number];

const modes = ["research_and_paper", "research_only", "research_and_monitor"] satisfies Scope["mode"][];
const selections = ["active", "historical_unresolved", "today", "historical", "none", "ambiguous", "unavailable"] satisfies Scope["selection"][];
const occupancies = ["unresolved", "released", "not_indicated", "unverified"] satisfies Scope["occupancy"][];

function exact(value: unknown, keys: string[]): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value)
    && Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

// Keep the database's microsecond ordering, including within a single millisecond.
function instant(value: unknown): string | null {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$/.test(value)) return null;
  const date = new Date(value);
  if (!Number.isFinite(date.valueOf()) || date.toISOString().slice(0, 19) !== value.slice(0, 19)) return null;
  return value.slice(0, 19) + value.slice(20, -1).padEnd(6, "0");
}

export function atLeastAsRecent(value: string, previous: string): boolean {
  const current = instant(value);
  const earlier = instant(previous);
  return current !== null && earlier !== null && current >= earlier;
}

function validScope(value: unknown): value is Scope {
  return exact(value, ["mode", "selection", "occupancy"])
    && modes.some(mode => value.mode === mode)
    && selections.some(selection => value.selection === selection)
    && occupancies.some(occupancy => value.occupancy === occupancy);
}

// Both the BFF and the page accept only the small, non-authorizing envelope.
export function validReview(value: unknown): value is ReviewEnvelope {
  if (!exact(value, ["data", "meta"])) return false;
  const { data, meta } = value;
  if (!exact(meta, ["request_id", "as_of", "schema_version"]) || meta.schema_version !== "1"
    || typeof meta.request_id !== "string" || !validateUuid(meta.request_id) || uuidVersion(meta.request_id) !== 7
    || !exact(data, ["portfolio_id", "mode", "observed_at", "originals_verified_at", "historical_originals_rechecked", "execution_locked", "can_start", "scopes"])
    || typeof data.portfolio_id !== "string" || !validateUuid(data.portfolio_id)
    || data.historical_originals_rechecked !== false || data.execution_locked !== true || data.can_start !== false
    || !Array.isArray(data.scopes)) return false;
  const observed = instant(data.observed_at);
  if (!observed || observed !== instant(meta.as_of)) return false;
  if (data.mode === "full_required") return data.originals_verified_at === null && data.scopes.length === 0;
  const verified = instant(data.originals_verified_at);
  return data.mode === "incremental" && verified !== null && verified <= observed
    && data.scopes.length === modes.length && data.scopes.every(validScope)
    && new Set(data.scopes.map(scope => scope.mode)).size === modes.length;
}
