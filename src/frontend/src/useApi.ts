import { useEffect, useState } from "react";
import { getJson } from "./api";

type State<T> = { data: T | null; error: string | null; loading: boolean };

/** Fetch `path` whenever it changes; refetch every `pollMs` if given. A null path fetches nothing. */
export function useApi<T>(path: string | null, pollMs?: number): State<T> {
  const [state, setState] = useState<State<T>>({ data: null, error: null, loading: false });

  useEffect(() => {
    if (path === null) {
      setState({ data: null, error: null, loading: false });
      return;
    }
    let live = true;
    const load = (initial: boolean) => {
      if (initial) setState((s) => ({ ...s, loading: true, error: null }));
      getJson<T>(path).then(
        (data) => live && setState({ data, error: null, loading: false }),
        (e: Error) => live && setState({ data: null, error: e.message, loading: false }),
      );
    };
    load(true);
    const timer = pollMs ? setInterval(() => load(false), pollMs) : undefined;
    return () => {
      live = false;
      if (timer) clearInterval(timer);
    };
  }, [path, pollMs]);

  return state;
}
