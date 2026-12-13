import { useEffect } from "react";

// Native fragment navigation runs before these read-only sections exist.
export function useSectionAnchor(ready: boolean, selector: string): void {
  useEffect(() => {
    if (!ready) return;
    function navigate(): void {
      const target = document.getElementById(window.location.hash.slice(1));
      if (!target?.matches(selector)) return;
      target.focus({ preventScroll: true });
      target.scrollIntoView?.({ block: "center" });
    }
    navigate();
    window.addEventListener("hashchange", navigate);
    return () => window.removeEventListener("hashchange", navigate);
  }, [ready, selector]);
}
