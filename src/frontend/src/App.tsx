import { useEffect, useState } from "react";
import { getJson } from "./api";

type Health = Record<string, string>;

// Placeholder shell: shows backend connectivity until the BR screens are built.
export default function App() {
  const [health, setHealth] = useState<Health | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    getJson<Health>("/health").then(setHealth, (e: Error) => setError(e.message));
  }, []);

  return (
    <main style={{ fontFamily: "system-ui, sans-serif", padding: 24 }}>
      <h1>OULAD Learning Analytics</h1>
      {error && <p>API unreachable: {error}</p>}
      {health && (
        <ul>
          {Object.entries(health).map(([service, state]) => (
            <li key={service}>
              {service}: {state}
            </li>
          ))}
        </ul>
      )}
    </main>
  );
}
