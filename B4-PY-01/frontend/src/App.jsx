import { NavLink, Route, Routes } from "react-router-dom";
import Dags from "./pages/Dags.jsx";
import Runs from "./pages/Runs.jsx";
import RunDetail from "./pages/RunDetail.jsx";
import Metrics from "./pages/Metrics.jsx";

export default function App() {
  return (
    <>
      <header className="topbar">
        <span className="brand">PyFlow Console</span>
        <nav>
          <NavLink to="/" end>
            Workflows
          </NavLink>
          <NavLink to="/runs">Runs</NavLink>
          <NavLink to="/metrics">Metrics</NavLink>
        </nav>
      </header>
      <main>
        <Routes>
          <Route path="/" element={<Dags />} />
          <Route path="/runs" element={<Runs />} />
          <Route path="/runs/:runId" element={<RunDetail />} />
          <Route path="/metrics" element={<Metrics />} />
        </Routes>
      </main>
    </>
  );
}
